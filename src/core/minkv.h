#pragma once

#include <exception>
#include <filesystem>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>

#include "../base/async_logger.h"
#include "../persistence/checkpoint_manager.h"
#include "sharded_cache.h"

namespace minkv {

/**
 * @brief MinKV 存储引擎 - 统一入口
 *
 * 这是整个MinKV系统的统一入口类，
 * 封装了所有复杂性，提供简洁易用的API。
 *
 * 核心特性：
 * - 高性能：250万+QPS，P99延迟2.81μs
 * - 功能完整：缓存+持久化+向量搜索+定期删除
 * - 高可用：分片级故障隔离和自动恢复
 * - 易使用：一个类解决所有KV存储需求
 *
 * 使用示例：
 * ```cpp
 * auto engine = MinKV::create(1000, 16);  // 每分片1000容量，16个分片
 * engine->enablePersistence("/data/minkv");
 * // 定期删除服务通过 startExpirationService() 手动启动，或直接使用
 * ShardedCache 的 RAII 方式
 *
 * engine->put("key1", "value1", 5000);    // 5秒TTL
 * auto value = engine->get("key1");
 *
 * engine->vectorPut("vec1", {1.0f, 2.0f, 3.0f});
 * auto results = engine->vectorSearch({1.1f, 2.1f, 3.1f}, 10);
 * ```
 *
 * @tparam K 键类型，默认std::string
 * @tparam V 值类型，默认std::string
 */
template <typename K = std::string, typename V = std::string>
class MinKV {
public:
  /**
   * @brief 创建MinKV实例
   * @param capacity_per_shard 每个分片的容量
   * @param shard_count 分片数量，建议16/32/64
   * @return MinKV实例的智能指针
   */
  static std::unique_ptr<MinKV> create(size_t capacity_per_shard = 1000,
                                       size_t shard_count = 16) {
    return std::make_unique<MinKV>(capacity_per_shard, shard_count);
  }

  /**
   * @brief 构造函数
   */
  MinKV(size_t capacity_per_shard, size_t shard_count)
      : cache_(
            std::make_unique<db::ShardedCache<K, V>>(capacity_per_shard, shard_count)) {}

  ~MinKV() noexcept {
    try {
      disablePersistence();
    } catch (const std::exception &e) {
      LOG_ERROR << "[MinKV] Ignoring error during destructor shutdown: " << e.what();
    } catch (...) {
    }
  }

  /**
   * @brief 获取数据
   */
  std::optional<V> get(const K &key) { return cache_->get(key); }

  /**
   * @brief 存储数据
   * @param ttl_ms 过期时间（毫秒），0表示永不过期
   */
  void put(const K &key, const V &value, int64_t ttl_ms = 0) {
    cache_->put(key, value, ttl_ms);
  }

  /**
   * @brief 删除数据
   */
  bool remove(const K &key) { return cache_->remove(key); }

  /**
   * @brief 获取存储大小
   */
  size_t size() const { return cache_->size(); }

  /**
   * @brief 清空所有数据
   */
  void clear() { cache_->clear(); }

  /**
   * @brief 启用持久化
   * @param data_dir 数据目录
   * @param fsync_interval_ms 同步间隔
   */
  void enablePersistence(const std::string &data_dir, int64_t fsync_interval_ms = 1000) {
    if (data_dir.empty()) {
      throw std::invalid_argument("[MinKV] data_dir must not be empty");
    }
    if (fsync_interval_ms < 0) {
      throw std::invalid_argument("[MinKV] fsync_interval_ms must be >= 0");
    }

    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    const std::string norm_dir = normalizeDirPath(data_dir);

    if (persistence_active_) {
      if (norm_dir == normalized_data_dir_ && fsync_interval_ms == fsync_interval_ms_) {
        return; // 相同配置重复启用无副作用
      }
      throw std::logic_error(
          "[MinKV] Cannot change persistence configuration while active");
    }

    if (!last_bound_dir_.empty() && norm_dir != last_bound_dir_ && cache_->size() > 0) {
      throw std::logic_error(
          "[MinKV] Cannot switch persistence directory on a non-empty instance");
    }

    // 准备完整的新会话后再发布；任何一步失败均回滚，不留半启用状态。
    cache_->enable_persistence(data_dir, fsync_interval_ms);
    std::unique_ptr<db::SimpleCheckpointManager<K, V>> new_mgr;
    try {
      typename db::SimpleCheckpointManager<K, V>::CheckpointConfig cfg;
      cfg.data_dir = data_dir;
      new_mgr = std::make_unique<db::SimpleCheckpointManager<K, V>>(cache_.get(), cfg);
    } catch (const std::exception &e) {
      try {
        cache_->disable_persistence();
      } catch (...) {
      }
      throw std::runtime_error(
          std::string("[MinKV] Failed to initialize CheckpointManager: ") + e.what());
    } catch (...) {
      try {
        cache_->disable_persistence();
      } catch (...) {
      }
      throw std::runtime_error("[MinKV] Failed to initialize CheckpointManager");
    }

    checkpoint_mgr_ = std::move(new_mgr);
    data_dir_ = data_dir;
    normalized_data_dir_ = norm_dir;
    last_bound_dir_ = norm_dir;
    fsync_interval_ms_ = fsync_interval_ms;
    persistence_active_ = true;
  }

  /**
   * @brief 禁用持久化：先停检查点调度，再排空并 join 写线程，最后释放旧管理器。
   */
  void disablePersistence() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!persistence_active_ && !checkpoint_mgr_) {
      return;
    }

    if (checkpoint_mgr_) {
      checkpoint_mgr_->stop_background_checker();
    }

    std::exception_ptr close_error;
    try {
      cache_->disable_persistence();
    } catch (...) {
      close_error = std::current_exception();
    }

    checkpoint_mgr_.reset();
    persistence_active_ = false;
    data_dir_.clear();
    normalized_data_dir_.clear();

    if (close_error) {
      std::rethrow_exception(close_error);
    }
  }

  bool isPersistenceEnabled() const {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    return persistence_active_;
  }

  /**
   * @brief 从磁盘恢复数据（使用 CheckpointManager 路径：快照 + WAL 增量重放）
   */
  void recoverFromDisk() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!persistence_active_ || !checkpoint_mgr_) {
      throw std::logic_error(
          "[MinKV] recoverFromDisk: persistence is not enabled, call enablePersistence first");
    }
    if (!checkpoint_mgr_->recover_from_disk()) {
      const std::string err = checkpoint_mgr_->last_recovery_error();
      throw std::runtime_error(err.empty() ? "[MinKV] recoverFromDisk failed" : err);
    }
  }

  /**
   * @brief 创建数据快照（通过 CheckpointManager 写入一致快照 + WAL 轮转）
   */
  void createSnapshot() {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!persistence_active_ || !checkpoint_mgr_) {
      throw std::logic_error(
          "[MinKV] createSnapshot: persistence is not enabled, call enablePersistence first");
    }
    if (cache_->recovery_required()) {
      throw std::logic_error(
          "[MinKV] createSnapshot: unrecovered history on disk; call recoverFromDisk first");
    }
    if (!checkpoint_mgr_->checkpoint_now()) {
      throw std::runtime_error("[MinKV] createSnapshot failed");
    }
  }

  /// 最小测试钩子：注入检查点文件操作（用于测试快照失败传播与关闭交错）。
  void setSnapshotFileOpsForTest(
      const typename db::SimpleCheckpointManager<K, V>::SnapshotFileOps &ops) {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    if (!checkpoint_mgr_) {
      throw std::logic_error("[MinKV] persistence is not enabled");
    }
    checkpoint_mgr_->set_snapshot_file_ops_for_test(ops);
  }

  /// 最小测试钩子：令下一次 disablePersistence() 的刷盘报告失败。
  void failNextDisableFlushForTest() { cache_->fail_next_disable_flush_for_test(); }

  /// 最小测试钩子：查询当前是否仍持有 CheckpointManager 实例。
  bool hasCheckpointManagerForTest() const {
    std::lock_guard<std::mutex> lock(lifecycle_mutex_);
    return checkpoint_mgr_ != nullptr;
  }

  /**
   * @brief 启动定期删除服务
   * @param check_interval_ms 检查间隔（毫秒）
   * @param sample_size 每次采样大小
   */
  void startExpirationService(int64_t check_interval_ms = 100, size_t sample_size = 20) {
    cache_->startExpirationService(std::chrono::milliseconds(check_interval_ms),
                                   sample_size);
  }

  /**
   * @brief 停止定期删除服务
   */
  void stopExpirationService() { cache_->stopExpirationService(); }

  /**
   * @brief 存储向量数据
   */
  void vectorPut(const K &key, const std::vector<float> &vec, int64_t ttl_ms = 0) {
    cache_->vectorPut(key, vec, ttl_ms);
  }

  /**
   * @brief 获取向量数据
   */
  std::vector<float> vectorGet(const K &key) { return cache_->vectorGet(key); }

  /**
   * @brief 向量相似度搜索
   * @param query 查询向量
   * @param k 返回最相似的k个结果
   */
  std::vector<K> vectorSearch(const std::vector<float> &query, int k) {
    return cache_->vectorSearch(query, k);
  }

  /**
   * @brief Enable the HNSW index over vectors of one dimension.
   *
   * @return false when dim is 0 or the cache refused to build the index
   */
  bool enableAnnIndex(size_t dim,
                      size_t M = 16,
                      size_t M0 = 32,
                      size_t ef_construction = 200,
                      size_t ef_search = 64,
                      const std::string &key_prefix = "",
                      vector::AnnMetric metric = vector::AnnMetric::L2) {
    typename db::ShardedCache<K, V>::AnnConfig config;
    config.dim = dim;
    config.M = M;
    config.M0 = M0;
    config.ef_construction = ef_construction;
    config.ef_search = ef_search;
    config.key_prefix = key_prefix;
    config.metric = metric;
    return cache_->enable_ann_index(config);
  }

  void disableAnnIndex() { cache_->disable_ann_index(); }

  bool annEnabled() const { return cache_->ann_enabled(); }

  bool annMatchesDimension(size_t dim) const {
    return cache_->ann_matches_dimension(dim);
  }

  /// Nearest neighbours with distances; `exact` forces the brute-force scan.
  std::vector<std::pair<K, float>> vectorSearchScored(const std::vector<float> &query,
                                                      size_t k,
                                                      size_t ef = 0,
                                                      bool exact = false) {
    return cache_->vectorSearchScored(query, k, ef, exact);
  }

  std::vector<K> vectorSearchExact(const std::vector<float> &query,
                                   int k,
                                   const std::string &key_prefix = "") {
    return cache_->vectorSearchExact(query, k, key_prefix);
  }

  /// Query a named secondary ANN index registered by an upper layer (e.g. "graph:vec").
  std::optional<std::vector<std::pair<K, float>>> vectorSearchGraph(
      const std::vector<float> &query, size_t k) {
    return cache_->search_named_ann_index("graph:vec", query, k);
  }

  /**
   * @brief 获取性能统计
   */
  db::CacheStats getStats() const { return cache_->getStats(); }

  /**
   * @brief 获取健康状态
   */
  typename db::ShardedCache<K, V>::HealthStatus getHealthStatus() const {
    return cache_->getHealthStatus();
  }

  /**
   * @brief 执行健康检查
   */
  void performHealthCheck() { cache_->performHealthCheck(); }

  /**
   * @brief 获取定期删除统计
   */
  base::ExpirationManager::Stats getExpirationStats() const {
    return cache_->getExpirationStats();
  }

private:
  static std::string normalizeDirPath(const std::string &dir) {
    std::error_code ec;
    auto canonical = std::filesystem::weakly_canonical(dir, ec);
    if (!ec && !canonical.empty()) {
      return canonical.lexically_normal().string();
    }
    std::filesystem::path p(dir);
    std::string norm = p.lexically_normal().string();
    while (norm.size() > 1 && norm.back() == '/') {
      norm.pop_back();
    }
    return norm;
  }

  mutable std::mutex lifecycle_mutex_;
  std::unique_ptr<db::ShardedCache<K, V>> cache_;
  std::unique_ptr<db::SimpleCheckpointManager<K, V>> checkpoint_mgr_;
  std::string data_dir_;
  std::string normalized_data_dir_;
  std::string last_bound_dir_;
  int64_t fsync_interval_ms_ {1000};
  bool persistence_active_ {false};
};

// 类型别名，方便使用
using StringKV = MinKV<std::string, std::string>;
using IntKV = MinKV<int, std::string>;

} // namespace minkv
