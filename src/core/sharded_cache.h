#pragma once

#include <algorithm>
#include <atomic>
#include <cstring>
#include <functional>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <queue>
#include <random>
#include <shared_mutex>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "../base/async_logger.h"
#include "../base/expiration_manager.h"
#include "../base/serializer.h"
#include "../persistence/group_commit.h"
#include "../persistence/wal.h"
#include "../vector/vector_ann_index.h"
#include "../vector/vector_ops.h"
#include "lru_cache.h"

namespace minkv {
namespace db {

/**
 * @brief 分片缓存系统
 *
 * 集成基础缓存、持久化、向量检索、过期清理与异常处理。
 *
 * @tparam K 键类型（必须支持 std::hash 和 operator==）
 * @tparam V 值类型
 * @tparam EnableCacheAlign 兼容保留的第三模板参数（默认 false）。
 *         弃用计划：当前仓库内仅 src/tests/benchmark_false_sharing_focused.cpp
 *         显式传入该参数；保留兼容入口供现有消费者平滑迁移，后续随该基准迁移或退役后移除。
 */
template <typename K, typename V, bool EnableCacheAlign = false>
class ShardedCache {
public:
  /**
   * @brief 构造函数
   * @param capacity_per_shard 每个分片的容量
   * @param shard_count 分片数量（默认32，通用配置）
   * @param policy 淘汰策略（默认 kLru；可靠图模式可使用 kNoEviction）
   */
  ShardedCache(size_t capacity_per_shard,
               size_t shard_count = 32,
               EvictionPolicy policy = EvictionPolicy::kLru);

  EvictionPolicy eviction_policy() const { return eviction_policy_; }

  /**
   * @brief 析构函数
   */
  ~ShardedCache();

  // 禁止拷贝和赋值
  ShardedCache(const ShardedCache &) = delete;
  ShardedCache &operator=(const ShardedCache &) = delete;

  /**
   * @brief 查询缓存中的值
   * @param key 要查询的键
   * @return 如果命中且未过期，返回对应的值；否则返回 std::nullopt
   * @note 命中时会将该条目移到LRU链表头部（最近使用）
   */
  std::optional<V> get(const K &key);

  /**
   * @brief 写入一个键值对
   * @param key   键
   * @param value 值
   * @param ttl_ms 过期时间（毫秒），0 表示永不过期
   * @note 如果启用了持久化，成功返回**只表示 WAL 记录已进入异步提交队列**，
   *       不表示已经落盘。默认批处理等待间隔为 1 秒（enable_persistence 的参数），
   *       但实际持久化延迟还受 I/O、队列积压和调度影响，所以这里**不承诺**
   *       "最多丢失 1 秒"：异常退出（掉电、进程被杀）可能丢失尚未完成同步的写入。
   *       如果 WAL 序列化或入队失败，不会写内存（调用方可以重试）。
   *       如果 key 已存在，会覆盖旧值并刷新 TTL
   */
  void put(const K &key, const V &value, int64_t ttl_ms = 0);

  /**
   * @brief 删除一个键值对
   * @param key 要删除的键
   * @return true 表示删除成功（key 存在），false 表示 key 不存在
   * @note 如果启用了持久化，成功返回**只表示 DELETE 记录已进入异步提交队列**，
   *       不表示已经落盘；异常退出可能丢失尚未同步的删除，重启后该键可能复活。
   *       如果 WAL 序列化或入队失败，不会删内存（调用方可以重试）。
   */
  bool remove(const K &key);

  /**
   * @brief 返回当前缓存中存活的条目总数
   * @return 所有健康分片的 size() 之和
   * @note 被禁用的分片不计入统计；单个分片出错时跳过，不影响其他分片
   */
  size_t size() const;

  /**
   * @brief 返回缓存的最大容量（所有分片容量之和）
   * @return shard_count * capacity_per_shard
   */
  size_t capacity() const;

  /**
   * @brief 清空所有分片的缓存数据
   * @note 会持有全局一致性写锁，期间所有 put/remove 会阻塞
   * @note 开启持久化时，本方法在返回前会把一条 CLEAR 记录 fsync 到 WAL，
   *       否则重启恢复会把清除前的数据重放回来。WAL 入队失败抛
   *       std::runtime_error（与 put 的失败语义一致）。
   */
  void clear();

  /**
   * @brief 获取聚合后的缓存统计信息
   * @return 所有健康分片的 hits/misses/evictions 等指标之和
   */
  CacheStats getStats() const;

  /**
   * @brief 重置所有分片的统计计数器（归零）
   */
  void resetStats();

  /**
   * @brief 原子 read-modify-write 操作
   *
   * 在分片锁内完成读旧值 → 应用更新函数 → 写新值的 RMW 周期，
   * 确保并发安全，消除写覆盖问题。
   *
   * 与 put() 一样会持 global_consistency_lock_ 的 shared_lock，
   * 保证与 export_all_data 的互斥。
   * 如果启用了持久化，会先把新值对应的 WAL entry 放入异步提交队列，
   * 再更新内存；不保证返回时已经 fsync 到磁盘。
   *
   * @tparam F  回调类型，签名: V(const std::optional<V>& old_val)
   * @param key      要更新的键
   * @param updater  接收旧值（std::nullopt 表示 key 不存在），返回新值
   * @return 更新后的新值
   *
   * @note 回调在分片锁内执行，应尽量轻量。
   */
  template <typename F>
  V update_in_place(const K &key, F &&updater);

  /**
   * @brief 启用 WAL 持久化
   * @param data_dir          WAL 文件存放目录
   * @param fsync_interval_ms GCM 批处理等待间隔（毫秒），默认 1000ms
   * @note 当前业务写入热路径由 GroupCommitManager 执行 sync-each-batch，
   *       该参数控制后台批次等待时间，不是 WriteAheadLog 的后台 fsync 策略。
   *       重复调用无效（已启用时直接返回）。
   */
  void enable_persistence(const std::string &data_dir, int64_t fsync_interval_ms = 1000);

  /**
   * @brief 关闭 WAL 持久化，flush 并释放 WAL 资源
   */
  void disable_persistence();

  bool is_persistence_enabled() const {
    return persistence_enabled_.load(std::memory_order_acquire);
  }

  bool recovery_required() const {
    return recovery_required_.load(std::memory_order_acquire);
  }

  /// 最小测试钩子：令下一次 disable_persistence() 的刷盘报告失败。
  void fail_next_disable_flush_for_test() {
    fail_next_disable_flush_for_test_.store(true, std::memory_order_release);
  }

  /**
   * @brief 逐分片提取满足谓词的未过期条目，并在分片锁外交给 consumer 处理
   *
   * 不持有全局写屏障，仅在各分片锁内复制匹配条目，供上层向量/图检索在锁外评分。
   */
  template <typename Predicate, typename Consumer>
  void for_each_shard_matching(Predicate &&pred, Consumer &&consumer) const {
    for (size_t shard_idx = 0; shard_idx < shards_.size(); ++shard_idx) {
      auto candidates = shards_[shard_idx]->collect_matching(pred);
      if (!candidates.empty()) {
        consumer(candidates);
      }
    }
  }

  /**
   * @brief 在全局一致性写锁下导出所有数据
   * @return 所有健康分片的键值对合并结果（std::map 有序）
   * @note 持锁期间 put/remove 会阻塞，确保导出数据的一致性
   */
  std::map<K, V> export_all_data() const;

  /// 一条快照记录：值 + 绝对过期时间（0 = 永不过期）。
  struct SnapshotRecord {
    V value;
    int64_t expire_at_ms {0};
  };

  struct CheckpointCut {
    /// 扁平记录数组：导出阶段只做搬移，不再构建 std::map。
    std::vector<std::pair<K, SnapshotRecord>> records;
    uint64_t snapshot_lsn {0};
    std::string rotated_wal_path;
  };

  /**
   * @brief 在独占锁下建立 checkpoint cut
   */
  CheckpointCut capture_checkpoint_cut();

  /**
   * @brief 快照成功后清理已被 snapshot_lsn 覆盖的旧 WAL
   */
  void cleanup_wal_up_to(uint64_t snapshot_lsn);

  /**
   * @brief 写入一个向量（自动序列化后存入缓存）
   * @param key    键
   * @param vec    浮点向量数据
   * @param ttl_ms 过期时间（毫秒），0 表示永不过期
   */
  void vectorPut(const K &key, const std::vector<float> &vec, int64_t ttl_ms = 0);

  /**
   * @brief 读取一个向量（自动反序列化）
   * @param key 键
   * @return 对应的浮点向量；key 不存在或反序列化失败时返回空 vector
   */
  std::vector<float> vectorGet(const K &key);

  /**
   * @brief Top-K 近似最近邻搜索（L2 距离）
   * @param query 查询向量
   * @param k     返回最近的 k 个结果
   * @return 按距离从近到远排列的 key 列表（最多 k 个）
   * @note 并行搜索所有分片（std::async），每个分片维护局部 Top-K 堆，
   *       最后合并为全局 Top-K。维度不匹配的条目会被跳过。
   */
  std::vector<K> vectorSearch(const std::vector<float> &query, int k);

  /**
   * @brief HNSW index configuration.
   *
   * One ShardedCache indexes one dimension only. Queries for any other
   * dimension fall back to the exact scan, so a dimension is never silently
   * omitted from results.
   *
   * `M` and `ef_search` are not independent knobs and must be tuned together:
   *
   * - `M` is the graph connectivity - how many neighbours each node keeps. It
   *   decides whether the right candidates are reachable at all.
   * - `ef_search` is the exploration width - how far the search walks on the
   *   graph it was given. Raising it cannot rescue a graph that does not link
   *   the right neighbourhood.
   *
   * Measured in docs/HNSW_DESIGN.md section 6.11 on three text corpora
   * (256-dimensional potion-base-8M embeddings, medians of three runs). On the
   * independent 50K corpus:
   *
   *   M=16   ef=16/32/64   recall@10 0.9550 / 0.9785 / 0.9905   build 14.5 s
   *   M=24   ef=16/32/64   recall@10 0.9710 / 0.9880 / 0.9940   build 23.8 s
   *   M=32   ef=16/32/64   recall@10 0.9735 / 0.9875 / 0.9940   build 38.1 s
   *
   * The lesson is that ef_search is the cheaper lever at scale: at comparable
   * latency, M=16 with a wider ef matches M=32 with a narrow one, and raising
   * M costs 1.6x-2.6x the build time for a few tenths of a recall point once
   * ef is wide. Index memory barely moves (56.7 -> 62.8 MB) because the vector
   * copies dominate, unlike the graph links.
   *
   * A small 3.2K corpus showed the opposite - M=16 saturated at 0.96 no matter
   * how wide ef got - which is why a parameter choice must be measured on the
   * target corpus rather than inferred from one dataset.
   *
   * The defaults below are cost-optimised starting points: M=16 with
   * ef_search 32..64 covers the corpora measured here. Raise M only when an ef
   * sweep on your own data has already plateaued below the recall target.
   */
  struct AnnConfig {
    size_t dim = 0;               ///< indexed dimension, must be > 0
    size_t M = 16;                ///< neighbours per upper level
    size_t M0 = 32;               ///< neighbours at level 0
    size_t ef_construction = 200; ///< build candidate width
    size_t ef_search = 64;        ///< query candidate width
    double compact_ratio = 0.3;   ///< tombstone ratio that triggers a rebuild
    /// Optional key prefix owned by the upper layer (e.g. "emb:" or graph "vec:").
    ///
    /// Setting a prefix defines an explicit namespace contract: only keys under
    /// that prefix are rebuilt or indexed via plain put, while same-length
    /// strings outside the prefix are excluded. Empty keeps legacy raw-byte
    /// compatibility (vectorPut indexes live writes; startup/recovery scans by length).
    std::string key_prefix;
    vector::AnnMetric metric = vector::AnnMetric::L2;
  };

  /**
   * @brief Enable the primary approximate vector index over matching vectors.
   *
   * Performs one per-shard scan to build the graph; afterwards put / vectorPut /
   * remove / TTL expiry / capacity eviction keep the index in sync.
   *
   * @return false when dim is 0, K/V are not std::string, or concurrent writes occurred
   */
  bool enable_ann_index(const AnnConfig &config);

  /// Disable the primary approximate search index; vectorSearch goes back to exact scan.
  void disable_ann_index();

  bool ann_enabled() const { return ann_enabled_.load(std::memory_order_acquire); }

  /**
   * @brief Register/replace a named secondary ANN index configured by an upper layer.
   *
   * ShardedCache remains agnostic to upper-layer key prefixes. Upper layers
   * choose their own index name, key_prefix, and metric.
   */
  bool enable_named_ann_index(const std::string &name, const AnnConfig &config);

  /// Remove a named secondary ANN index registered by an upper layer.
  void disable_named_ann_index(const std::string &name);

  bool named_ann_enabled(const std::string &name) const;

  /**
   * @brief Query a named secondary ANN index registered by an upper layer.
   *
   * Returns nullopt when the named index is absent or query dimension differs.
   * Returned scores are metric distances (L2 squared or 1 - cosine_similarity),
   * recomputed against live cached bytes outside the index lock.
   */
  std::optional<std::vector<std::pair<K, float>>> search_named_ann_index(
      const std::string &name,
      const std::vector<float> &query,
      size_t k,
      size_t ef = 0);

  /**
   * @brief 持久化是否已降级
   *
   * 目前只会由"容量淘汰的 DELETE 没能入队"触发：此时内存已经修改（条目已被
   * 淘汰），无法回滚，缓存继续服务，但**不能再承诺重启后状态一致**——那个键
   * 可能在恢复后复活。调用方可用它决定是否告警或触发一次 checkpoint。
   */
  bool persistence_degraded() const {
    return persistence_degraded_.load(std::memory_order_acquire);
  }

  /// 触发降级的次数（便于告警/上报）。
  uint64_t persistence_degraded_events() const {
    return persistence_degraded_events_.load(std::memory_order_relaxed);
  }

  /// Statistics of the L2 index and, when present, the cosine index.
  std::vector<vector::AnnStats> ann_stats() const;

  /**
   * @brief Nearest neighbours with distances (smaller is closer).
   *
   * Uses the ANN path when enabled and the query dimension matches; the
   * candidates are then re-checked against the cache outside the index lock
   * so an evicted key is never returned.
   *
   * Guarantee, precisely: every returned key was present when the search
   * returned, and `score` is the distance to the vector the index used. That
   * vector can be one generation behind a concurrent rewrite (the index is
   * updated after the KV write), and the entry can be evicted or replaced
   * right after the re-check. Callers that need the score and the value to
   * agree must re-read the value and recompute, or retry until stable -- do
   * not use the returned score as a bound for a value read separately.
   *
   * @param ef search width, 0 means config.ef_search
   */
  std::vector<std::pair<K, float>> vectorSearchScored(const std::vector<float> &query,
                                                      size_t k,
                                                      size_t ef = 0,
                                                      bool exact = false);

  /// Exact nearest neighbours (brute force): per-shard candidate extraction,
  /// lock-free SIMD scoring. Optional key_prefix restricts candidates to a namespace.
  std::vector<K> vectorSearchExact(const std::vector<float> &query,
                                   int k,
                                   const std::string &key_prefix = "");

  /// Whether the primary enabled index covers this dimension.
  bool ann_matches_dimension(size_t dim) const {
    std::shared_lock<std::shared_mutex> lock(ann_mu_);
    const auto *slot = find_ann_slot_locked("");
    return slot != nullptr && slot->config.dim == dim;
  }

  /**
   * @brief 启动定期删除服务
   * @param check_interval 检查间隔，默认100ms
   * @param sample_size 每次采样大小，默认20
   */
  void startExpirationService(
      std::chrono::milliseconds check_interval = std::chrono::milliseconds(100),
      size_t sample_size = 20);

  /**
   * @brief 停止定期删除服务
   */
  void stopExpirationService();

  /**
   * @brief 获取定期删除统计信息
   */
  base::ExpirationManager::Stats getExpirationStats() const;

  /**
   * @brief 手动触发过期清理
   */
  size_t manualExpiration(int shard_id = -1);

  /**
   * @brief 获取系统健康状态
   */
  struct HealthStatus {
    bool overall_healthy;                                    ///< 整体健康状态
    size_t healthy_shards;                                   ///< 健康分片数量
    size_t total_shards;                                     ///< 总分片数量
    std::vector<size_t> disabled_shards;                     ///< 被禁用的分片列表
    std::unordered_map<size_t, int> error_counts;            ///< 各分片错误计数
    double error_rate;                                       ///< 整体错误率
    std::chrono::steady_clock::time_point last_health_check; ///< 上次健康检查时间
  };

  HealthStatus getHealthStatus() const;

  /**
   * @brief 手动触发健康检查
   */
  void performHealthCheck();

  /**
   * @brief 获取下一个LSN（原子递增）
   * @return 新的LSN值
   *
   * global_lsn_ 存储的是下一个要分配的 LSN，
   * fetch_add 返回旧值（即当前要分配的 LSN）。
   */
  uint64_t next_lsn() { return global_lsn_.fetch_add(1, std::memory_order_relaxed); }

  /**
   * @brief 获取当前LSN（不递增）
   * @return 当前LSN值（最后分配的LSN）
   *
   * global_lsn_ 存储的是下一个要分配的 LSN，
   * 当前已分配的 LSN = global_lsn_ - 1。
   */
  uint64_t current_lsn() const {
    uint64_t next = global_lsn_.load(std::memory_order_relaxed);
    return (next > 0) ? (next - 1) : 0;
  }

  /**
   * @brief 重置 LSN 计数器（仅供 recover_from_disk 调用）
   *
   * 恢复完成后将 global_lsn_ 设置为 max_lsn+1，
   * 确保后续写入不与已恢复的 LSN 冲突。
   * 调用时必须保证无并发写入。
   */
  void reset_lsn(uint64_t lsn) { global_lsn_.store(lsn, std::memory_order_relaxed); }

  /**
   * @brief 获取当前 WAL 文件大小（字节）
   *
   * 供 CheckpointManager::should_checkpoint 使用，
   * 替代原来的 size() * 100 粗估。
   */
  size_t get_wal_size() const {
    std::lock_guard<std::mutex> lock(persistence_mutex_);
    return wal_ ? wal_->get_log_size() : 0;
  }

  /**
   * @brief 读取 lsn > snapshot_lsn 的 WAL 条目（供 recover_from_disk 使用）
   */
  std::vector<db::LogEntry> read_wal_after_lsn(uint64_t snapshot_lsn) const {
    std::lock_guard<std::mutex> lock(persistence_mutex_);
    if (!wal_)
      return {};
    return wal_->read_after_snapshot(snapshot_lsn);
  }

  /**
   * @brief 严格读取 lsn > snapshot_lsn 的 WAL 条目，并在恢复阶段修复活动文件尾部残片。
   */
  bool read_wal_after_lsn_strict(uint64_t snapshot_lsn,
                                 std::vector<db::LogEntry> &out_entries,
                                 std::string *error_out = nullptr) {
    std::lock_guard<std::mutex> lock(persistence_mutex_);
    if (!wal_) {
      out_entries.clear();
      return true;
    }
    return wal_->read_after_snapshot_strict(snapshot_lsn, out_entries, error_out);
  }

  /// 最小测试钩子：替换当前 WAL 的尾部修复 fsync。
  void set_wal_tail_repair_fsync_for_test(std::function<int(int)> fsync_fn) {
    std::lock_guard<std::mutex> lock(persistence_mutex_);
    if (wal_) {
      wal_->set_tail_repair_fsync_for_test(std::move(fsync_fn));
    }
  }

  void set_gcm_test_hooks_for_test(base::GroupCommitManager::TestHooks hooks) {
    std::lock_guard<std::mutex> lock(persistence_mutex_);
    if (gcm_) {
      gcm_->setTestHooksForTest(std::move(hooks));
    }
  }

  /// 仅供测试：在检查点屏障 1 释放后、分片导出前触发钩子（可用于暂停导出并注入并发写）。
  void set_checkpoint_before_export_hook_for_test(std::function<void()> hook) {
    std::lock_guard<std::mutex> lock(persistence_mutex_);
    checkpoint_before_export_hook_for_test_ = std::move(hook);
  }

  /// 仅供测试：使下一次检查点在屏障 1 内投递轮转标记时失败。
  void fail_next_rotation_enqueue_for_test() {
    fail_next_rotation_enqueue_for_test_.store(true, std::memory_order_release);
  }

  /**
   * @brief 原子发布恢复状态（由 SimpleCheckpointManager::recover_from_disk 调用）
   *
   * 先校验每个分片的容量上限；若任一分片超容，报告分片号与所需容量并原样保留
   * 当前缓存状态，不修改任何分片或 LSN。校验通过后在临时结构中装填所有分片
   * 并统一替换，不触发业务回调、普通淘汰或 WAL 追加。
   */
  bool publish_recovered_state(
      const std::vector<std::pair<K, SnapshotRecord>> &records,
      uint64_t next_lsn,
      std::string *error_out = nullptr);

  /// 仅供测试：使下一次持久化写路径的 WAL 入队返回失败。
  void fail_next_wal_enqueue_for_test() {
    fail_next_wal_enqueue_for_test_.store(true, std::memory_order_release);
  }

  /**
   * @brief 恢复专用写入：直接写分片，不触发 WAL
   *
   * 仅供 recover_from_disk 调用，此时无并发写入。
   *
   * @param expire_at_ms 绝对过期时间（0 = 永不过期）。停机期间已经过期的条目
   *                     直接丢弃，否则它们会以永久条目的身份复活。
   */
  void put_for_recovery(const K &key, const V &value, int64_t expire_at_ms = 0) {
    note_mutation();
    const ttl::ClockSample sample = ttl::sample_clocks();
    const auto expiry = ttl::recover_expiry(expire_at_ms, sample);
    if (!expiry.has_value()) {
      return; // 停机期间过期：恢复出来也不该存活
    }
    size_t shard_idx = get_shard_index(key);
    shards_[shard_idx]->with_lock([&]() {
      auto probe = shards_[shard_idx]->probe_for_write_locked(key, sample.steady);
      auto prepared =
          shards_[shard_idx]->prepare_write_locked(key, value, *expiry, probe);
      shards_[shard_idx]->commit_write_locked(std::move(prepared));
    });
  }

  /**
   * @brief 恢复专用清空：只清内存与索引，不产生任何 WAL 条目
   *
   * 由 recover_from_disk() 重放到 CLEAR 记录时调用。此时若走 clear()，
   * 会再写一条 CLEAR，让重放变成自我追加。
   */
  void clear_for_recovery() {
    note_mutation();
    clear_memory_and_index_locked();
  }

  /**
   * @brief 恢复专用删除：直接删分片，不触发 WAL
   */
  void remove_for_recovery(const K &key) {
    note_mutation();
    size_t shard_idx = get_shard_index(key);
    shards_[shard_idx]->remove(key);
  }

private:
  /**
   * @brief 增强的LRU缓存分片
   */
  class EnhancedLruShard {
  public:
    EnhancedLruShard(size_t capacity, EvictionPolicy policy = EvictionPolicy::kLru);

    // 基础接口
    std::optional<V> get(const K &key);
    void put(const K &key, const V &value, int64_t ttl_ms = 0);
    bool remove(const K &key);
    /** @brief 返回该分片当前存活的条目数（加锁读取） */
    size_t size() const;
    /** @brief 返回该分片的最大容量（无锁，构造后不变） */
    size_t capacity() const;
    CacheStats getStats() const;
    void resetStats();
    void clear();

    /** @brief 返回该分片所有键值对的快照（加锁，用于导出/快照） */
    /// Register the removal callback (forwarded to LruCache).
    void set_on_erase(std::function<void(const K &, EraseReason)> callback) {
      cache_->set_on_erase(std::move(callback));
    }

    /// Whether the key exists and has not expired (does not promote it).
    bool contains(const K &key) const {
      std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
      return cache_->contains(key);
    }

    /**
     * @brief Run `fn` while holding the shard lock.
     *
     * The write path uses this to keep "take the WAL sequence number + append
     * the record + apply the mutation" in one critical section. That is what
     * makes LSN order equal the order the cache was actually modified in, which
     * recovery relies on (it replays by LSN).
     */
    template <typename F>
    void with_lock(F &&fn) {
      std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
      fn();
    }

    /// 调用方必须已持锁（通过 with_lock）。
    void put_locked(const K &key, const V &value, int64_t ttl_ms) {
      cache_->put(key, value, ttl_ms);
    }

    using WriteProbe = typename LruCache<K, V, false>::WriteProbe;
    using PreparedWrite = typename LruCache<K, V, false>::PreparedWrite;

    /// 调用方必须已持锁（通过 with_lock）。
    WriteProbe probe_for_write_locked(const K &key, ttl::SteadyTimePoint now) const {
      return cache_->probe_for_write(key, now);
    }

    /// 调用方必须已持锁（通过 with_lock）。
    PreparedWrite prepare_write_locked(const K &key,
                                       const V &value,
                                       ttl::ExpiryInfo expiry,
                                       const WriteProbe &probe) {
      return cache_->prepare_write(key, value, expiry, probe);
    }

    /// 调用方必须已持锁（通过 with_lock）。
    void commit_write_locked(PreparedWrite &&prepared) {
      cache_->commit_write(std::move(prepared));
    }

    std::unique_ptr<LruCache<K, V, false>> build_recovery_cache(
        const std::vector<std::pair<K, std::pair<V, ttl::ExpiryInfo>>> &records,
        std::function<void(const K &, EraseReason)> on_erase) const {
      auto fresh = std::make_unique<LruCache<K, V, false>>(cache_->capacity(),
                                                           cache_->eviction_policy());
      fresh->load_for_recovery(records);
      fresh->set_on_erase(std::move(on_erase));
      return fresh;
    }

    void swap_cache(std::unique_ptr<LruCache<K, V, false>> fresh) noexcept {
      std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
      cache_ = std::move(fresh);
    }

    /// 调用方必须已持锁（通过 with_lock）。
    bool remove_locked(const K &key) { return cache_->remove(key); }

    /// Byte size of the cached value (no promotion, no copy).
    std::optional<size_t> value_size(const K &key) const {
      std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
      return cache_->value_size(key);
    }

    /**
     * @brief Run `fn(bool still_mine)` under the shard lock, where `still_mine`
     *        says the cached value is still exactly `expected`.
     *
     * Lets the caller keep "did a later write replace my value?" and "retire the
     * index entry" in one critical section: a concurrent writer has to take this
     * same shard lock before it can publish, so it cannot slip in between. The
     * lock order is shard -> ann_mu_ -> index, the one ann_on_erase already uses,
     * so the callback may take the index locks -- but it must stay short.
     */
    template <typename F>
    void with_value_equality(const K &key, const V &expected, F &&fn) const {
      std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
      fn(cache_->equals(key, expected));
    }

    std::map<K, V> get_all() const;

    template <typename Predicate>
    std::vector<std::pair<K, V>> collect_matching(Predicate &&pred) const {
      std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
      return cache_->collect_matching(std::forward<Predicate>(pred));
    }

    /// 快照导出：扁平数组（值 + 绝对过期时间），持锁时间最短。
    std::vector<std::pair<K, SnapshotRecord>> get_snapshot_records() const;

    // 定期删除接口
    /** @brief 非阻塞尝试加锁，成功返回 true（供 ExpirationManager 使用） */
    bool try_lock();
    /** @brief 释放锁 */
    void unlock();
    /**
     * @brief 从分片中做有界渐进采样
     * @param sample_size 期望采样数量
     * @return 打乱后的 key 列表（实际数量 ≤ sample_size）
     * @note 调用前必须已持有该分片的锁
     */
    std::vector<K> randomSample(size_t sample_size);
    /**
     * @brief 仅删除采样列表里已过期的 key
     * @param keys 采样列表
     * @return 本次清理的过期条目数
     * @note 调用前必须已持有该分片的锁
     */
    size_t expireKeys(const std::vector<K> &keys);
    /**
     * @brief 对整个分片做一次全量过期清理
     * @return 本次清理的过期条目数
     */
    size_t cleanupExpiredKeysFullScan();

    /**
     * @brief 原子 read-modify-write
     *
     * 调用者必须已持有 global_consistency_lock_ 的 shared_lock，
     * 本方法只负责分片锁内的 RMW 操作。
     *
     * @param key      要更新的键
     * @param updater  回调函数，接收旧值的 optional，返回新值
     * @return 更新后的新值
     */
    template <typename F>
    V update_in_place(const K &key, F &&updater) {
      return update_in_place_with_precommit(
          key, std::forward<F>(updater), [](const V &) {});
    }

    template <typename F, typename Precommit>
    V update_in_place_with_precommit(const K &key, F &&updater, Precommit &&precommit) {
      std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
      auto old_val = cache_->get(key);
      auto new_val = updater(old_val);
      precommit(new_val);
      cache_->put(key, new_val, 0);
      return new_val;
    }

  private:
    // 轻量级 64 位均匀随机数生成器（SplitMix64，满足 C++17 UniformRandomBitGenerator）。
    // 替代 5000 字节的 std::mt19937，仅占 8 字节，用于后台过期小样本洗牌。
    struct FastUrbg {
      using result_type = uint64_t;
      static constexpr result_type min() noexcept { return 0; }
      static constexpr result_type max() noexcept { return UINT64_MAX; }

      explicit FastUrbg(uint64_t seed) noexcept
          : state(seed == 0 ? 0x9e3779b97f4a7c15ull : seed) {}

      result_type operator()() noexcept {
        uint64_t z = (state += 0x9e3779b97f4a7c15ull);
        z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ull;
        z = (z ^ (z >> 27)) * 0x94d049bb133111ebull;
        return z ^ (z >> 31);
      }

      uint64_t state;
    };

    // 条件对齐的互斥锁包装：严格遵守 C++17，不使用零长数组；
    // EnableCacheAlign=true 时 alignas(64) 自动将 sizeof 补齐为 64 的倍数。
    struct alignas(EnableCacheAlign ? 64 : alignof(std::mutex)) AlignedMutex {
      mutable std::mutex mutex;
    } mutex_wrapper_;

    static_assert(!EnableCacheAlign || sizeof(AlignedMutex) % 64 == 0,
                  "AlignedMutex must fill cache-line multiples when aligned");

    std::unique_ptr<LruCache<K, V, false>>
        cache_; // ThreadSafe=false：锁由 mutex_wrapper_ 统一管理，消除双重加锁
    mutable FastUrbg rng_;
  };

  std::vector<std::unique_ptr<EnhancedLruShard>> shards_;
  EvictionPolicy eviction_policy_ {EvictionPolicy::kLru};

  // ---- Generic HNSW approximate indexes ----
  // Primary index uses slot name ""; upper layers register named secondary
  // indexes with their own key_prefix and metric.
  struct AnnIndexSlot {
    std::string name;
    AnnConfig config;
    std::unique_ptr<vector::VectorAnnIndex> index;
  };

  mutable std::shared_mutex ann_mu_; ///< guards ann_slots_ vector and pointers
  std::vector<AnnIndexSlot> ann_slots_;
  std::atomic<bool> ann_enabled_ {false};     ///< primary ("") slot enabled
  std::atomic<bool> ann_any_enabled_ {false}; ///< any slot (primary or named) enabled

  const AnnIndexSlot *find_ann_slot_locked(const std::string &name) const {
    for (const auto &slot : ann_slots_) {
      if (slot.name == name) {
        return &slot;
      }
    }
    return nullptr;
  }

  AnnIndexSlot *find_ann_slot_locked(const std::string &name) {
    for (auto &slot : ann_slots_) {
      if (slot.name == name) {
        return &slot;
      }
    }
    return nullptr;
  }

  bool enable_ann_slot(const std::string &name, const AnnConfig &config);
  void disable_ann_slot(const std::string &name);
  std::optional<std::vector<std::pair<K, float>>> search_ann_slot(
      const std::string &name,
      const std::vector<float> &query,
      size_t k,
      size_t ef);
  /// Bumped by every mutation. enable_ann_index snapshots this around the
  /// rebuild: if it moved, writes landed in the window the build cannot see,
  /// and publishing would leave a silently incomplete index.
  std::atomic<uint64_t> write_epoch_ {0};
  /// 淘汰记录写失败时置位；见 persistence_degraded()。
  std::atomic<bool> persistence_degraded_ {false};
  std::atomic<uint64_t> persistence_degraded_events_ {0};
  std::atomic<bool> fail_next_wal_enqueue_for_test_ {false};

  template <typename MakeValue>
  std::optional<V> write_with_prepare(const K &key,
                                      MakeValue &&make_value,
                                      bool preserve_existing_ttl,
                                      int64_t explicit_ttl_ms,
                                      const char *wal_error_prefix);

  void note_mutation() { write_epoch_.fetch_add(1, std::memory_order_acq_rel); }

  void ann_on_put(const K &key, const V &value, bool typed);
  void ann_on_erase(const K &key);
  /// 为容量淘汰补一条 DELETE，使重启不会复活它。调用时持有该分片的锁。
  void log_eviction(const K &key);
  void ann_on_clear();
  /// 清空全部分片与向量索引；调用方需持 global_consistency_lock_，或处于恢复期。
  void clear_memory_and_index_locked();
  std::vector<std::pair<K, float>> vector_search_exact_scored(
      const std::vector<float> &query,
      size_t k,
      const std::string &key_prefix = "",
      vector::AnnMetric metric = vector::AnnMetric::L2);

  std::unique_ptr<WriteAheadLog> wal_;
  std::shared_ptr<base::GroupCommitManager> gcm_;
  std::atomic<bool> persistence_enabled_ {false};
  std::atomic<bool> recovery_required_ {false};
  std::atomic<bool> fail_next_disable_flush_for_test_ {false};
  std::atomic<bool> fail_next_rotation_enqueue_for_test_ {false};
  std::function<void()> checkpoint_before_export_hook_for_test_;
  std::string persistence_data_dir_;
  std::string last_persistence_dir_;
  int64_t persistence_fsync_interval_ms_ {1000};
  mutable std::shared_mutex global_consistency_lock_;
  mutable std::mutex persistence_mutex_;

  static std::string normalize_persistence_dir(const std::string &dir) {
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

  static bool has_persistence_history(const std::string &data_dir) {
    std::error_code ec;
    if (!std::filesystem::exists(data_dir, ec) ||
        !std::filesystem::is_directory(data_dir, ec)) {
      return false;
    }
    for (const auto &entry : std::filesystem::directory_iterator(data_dir, ec)) {
      if (ec) {
        break;
      }
      if (!entry.is_regular_file(ec)) {
        continue;
      }
      const std::string name = entry.path().filename().string();
      if (name.size() >= 9 && name.rfind("wal_", 0) == 0 &&
          name.substr(name.size() - 4) == ".log") {
        if (entry.file_size(ec) > 0 && !ec) {
          return true;
        }
      }
    }
    const std::filesystem::path snapshots_dir =
        std::filesystem::path(data_dir) / "snapshots";
    if (std::filesystem::exists(snapshots_dir, ec) &&
        std::filesystem::is_directory(snapshots_dir, ec)) {
      for (const auto &entry : std::filesystem::directory_iterator(snapshots_dir, ec)) {
        if (ec) {
          break;
        }
        if (!entry.is_regular_file(ec)) {
          continue;
        }
        const std::string name = entry.path().filename().string();
        if (name.size() > 13 && name.rfind("snapshot_", 0) == 0 &&
            name.substr(name.size() - 4) == ".bin") {
          return true;
        }
      }
    }
    return false;
  }

  std::atomic<uint64_t> global_lsn_ {1}; ///< 全局LSN计数器，从1开始，严格单调递增

  std::unique_ptr<base::ExpirationManager> expiration_manager_;

  mutable std::mutex health_mutex_;
  std::unordered_map<size_t, int> shard_error_counts_;
  std::chrono::steady_clock::time_point last_health_check_;

  static constexpr auto HEALTH_CHECK_INTERVAL = std::chrono::minutes(1);

  size_t get_shard_index(const K &key) const;
  size_t expirationCallback(size_t shard_id, size_t sample_size);
  void recordShardError(size_t shard_id);
  void recordShardSuccess(size_t shard_id);
};

template <typename K, typename V, bool EnableCacheAlign>
ShardedCache<K, V, EnableCacheAlign>::ShardedCache(size_t capacity_per_shard,
                                                   size_t shard_count,
                                                   EvictionPolicy policy)
    : eviction_policy_(policy), last_health_check_(std::chrono::steady_clock::now()) {
  if (shard_count == 0) {
    throw std::invalid_argument("ShardedCache: shard_count must be > 0");
  }

  // 创建分片
  for (size_t i = 0; i < shard_count; ++i) {
    auto shard = std::make_unique<EnhancedLruShard>(capacity_per_shard, policy);
    // remove, TTL expiry and capacity eviction all reach LruCache::erase_node,
    // so a single hook keeps the vector index free of ghost keys.
    // 容量淘汰的 DELETE 记录已在 write_with_prepare 中与 PUT 拼成单次提交，
    // 这里不再重复写 WAL。
    shard->set_on_erase([this](const K &key, EraseReason) {
      this->ann_on_erase(key);
    });
    shards_.push_back(std::move(shard));
  }
}

template <typename K, typename V, bool EnableCacheAlign>
ShardedCache<K, V, EnableCacheAlign>::~ShardedCache() {
  // expiration_manager_ 析构时自动 join 后台线程，无需手动调用
  // stopExpirationService()
  expiration_manager_.reset();
  try {
    disable_persistence();
  } catch (const std::exception &e) {
    LOG_ERROR << "[Persistence] Ignoring error during ShardedCache destructor: "
              << e.what();
  } catch (...) {
  }
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::get_shard_index(const K &key) const {
  std::hash<K> hasher;
  return hasher(key) % shards_.size();
}

template <typename K, typename V, bool EnableCacheAlign>
std::optional<V> ShardedCache<K, V, EnableCacheAlign>::get(const K &key) {
  size_t shard_idx = get_shard_index(key);

  // EnhancedLruShard::get() 是 noexcept 操作，无需健康检查
  return shards_[shard_idx]->get(key);
}

template <typename K, typename V, bool EnableCacheAlign>
template <typename MakeValue>
std::optional<V> ShardedCache<K, V, EnableCacheAlign>::write_with_prepare(
    const K &key,
    MakeValue &&make_value,
    bool preserve_existing_ttl,
    int64_t explicit_ttl_ms,
    const char *wal_error_prefix) {
  if (!preserve_existing_ttl) {
    ttl::validate_ttl_ms(explicit_ttl_ms);
  }

  const bool persistence_active = persistence_enabled_.load(std::memory_order_acquire);

  std::shared_lock<std::shared_mutex> consistency_lock(global_consistency_lock_,
                                                       std::defer_lock);
  if (persistence_active) [[unlikely]] {
    consistency_lock.lock();
    if (persistence_enabled_.load(std::memory_order_acquire) &&
        recovery_required_.load(std::memory_order_acquire)) {
      throw std::logic_error(
          "[Persistence] Unrecovered history on disk; call recoverFromDisk() before writing");
    }
  }

  size_t shard_idx = get_shard_index(key);
  const bool write_wal =
      persistence_active && persistence_enabled_.load(std::memory_order_acquire) && gcm_;

  std::optional<V> committed_value;
  bool mutated = false;
  bool wal_failed = false;
  std::string wal_error_detail;

  shards_[shard_idx]->with_lock([&]() {
    // 在分片锁内一次采样单调钟与墙钟，锁等待不计入 TTL。
    const ttl::ClockSample sample = ttl::sample_clocks();
    ttl::ExpiryInfo explicit_expiry {};
    if (!preserve_existing_ttl) {
      explicit_expiry = ttl::make_expiry(explicit_ttl_ms, sample);
    }

    // 1. 只读探测：不清理过期键、不更新统计、不提升 LRU。
    auto probe = shards_[shard_idx]->probe_for_write_locked(key, sample.steady);

    // 2. 执行回调并生成待写入值；回调异常原样传播且不触碰分片状态。
    V new_val = make_value(probe);

    const ttl::ExpiryInfo expiry =
        preserve_existing_ttl
            ? (probe.is_live ? probe.existing_expiry : ttl::ExpiryInfo {})
            : explicit_expiry;

    // 3. 预备节点、哈希表节点与容量：分配/拷贝失败时自动回滚。
    auto prepared =
        shards_[shard_idx]->prepare_write_locked(key, new_val, expiry, probe);
    if (prepared.no_op) {
      committed_value.emplace(std::move(new_val));
      return;
    }

    // 4. 持久化路径：按 DELETE(victim) -> PUT(new) 分配 LSN，拼成单次 commitAsync。
    if (write_wal) [[unlikely]] {
      try {
        const int64_t now_wall_ms = ttl::wall_time_ms(sample.wall);
        std::string payload;
        if (prepared.eviction_victim.has_value()) {
          LogEntry del_entry;
          del_entry.op = LogEntry::DELETE;
          del_entry.key = Serializer<K>::serialize(*prepared.eviction_victim);
          del_entry.timestamp_ms = now_wall_ms;
          del_entry.lsn = next_lsn();
          payload += WriteAheadLog::serialize_entry(del_entry);
        }

        LogEntry put_entry;
        put_entry.op = LogEntry::PUT;
        put_entry.key = Serializer<K>::serialize(key);
        put_entry.value = Serializer<V>::serialize(prepared.value_ref());
        put_entry.timestamp_ms = now_wall_ms;
        put_entry.expire_at_ms = expiry.wall_expiry_ms;
        put_entry.lsn = next_lsn();
        payload += WriteAheadLog::serialize_entry(put_entry);

        const bool injected_fail =
            fail_next_wal_enqueue_for_test_.exchange(false, std::memory_order_acq_rel);
        if (injected_fail || !gcm_->commitAsync(std::move(payload))) {
          wal_failed = true;
          wal_error_detail = "enqueue failed";
          return;
        }
      } catch (const std::exception &e) {
        wal_failed = true;
        wal_error_detail = e.what();
        return;
      } catch (...) {
        wal_failed = true;
        wal_error_detail = "unknown error";
        return;
      }
    }

    // 5. 入队成功后提交内存变更（不抛异常）。
    shards_[shard_idx]->commit_write_locked(std::move(prepared));
    committed_value.emplace(std::move(new_val));
    mutated = true;
  });

  if (wal_failed) {
    throw std::runtime_error(std::string(wal_error_prefix) + ": " + wal_error_detail);
  }
  if (!mutated) {
    return committed_value;
  }

  // Bumped *after* the memory write: enable_ann_index samples this counter
  // around its snapshot, so it must only count mutations the snapshot can
  // already see.
  note_mutation();
  ann_on_put(key, *committed_value, false); // shard lock already released
  return committed_value;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::put(const K &key,
                                               const V &value,
                                               int64_t ttl_ms) {
  (void)write_with_prepare(
      key,
      [&value](const typename EnhancedLruShard::WriteProbe &) -> V { return value; },
      false,
      ttl_ms,
      "[WAL] put enqueue failed");
}

template <typename K, typename V, bool EnableCacheAlign>
template <typename F>
V ShardedCache<K, V, EnableCacheAlign>::update_in_place(const K &key, F &&updater) {
  auto result = write_with_prepare(
      key,
      [&updater](const typename EnhancedLruShard::WriteProbe &probe) -> V {
        std::optional<V> old_val;
        if (probe.is_live && probe.live_value != nullptr) {
          old_val.emplace(*probe.live_value);
        }
        return updater(old_val);
      },
      true,
      0,
      "[WAL] update_in_place precommit failed");
  return std::move(*result);
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::remove(const K &key) {
  const bool persistence_active = persistence_enabled_.load(std::memory_order_acquire);

  std::shared_lock<std::shared_mutex> consistency_lock(global_consistency_lock_,
                                                       std::defer_lock);
  if (persistence_active) [[unlikely]] {
    consistency_lock.lock();
    if (persistence_enabled_.load(std::memory_order_acquire) &&
        recovery_required_.load(std::memory_order_acquire)) {
      throw std::logic_error(
          "[Persistence] Unrecovered history on disk; call recoverFromDisk() before writing");
    }
  }

  size_t shard_idx = get_shard_index(key);

  const bool write_wal =
      persistence_active && persistence_enabled_.load(std::memory_order_acquire) && gcm_;

  LogEntry entry;
  if (write_wal) [[unlikely]] {
    entry.op = LogEntry::DELETE;
    entry.key = Serializer<K>::serialize(key);
    entry.timestamp_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::high_resolution_clock::now().time_since_epoch())
                             .count();
  }

  bool removed = false;
  bool wal_failed = false;
  try {
    shards_[shard_idx]->with_lock([&]() {
      if (write_wal) {
        entry.lsn = next_lsn(); // 与内存删除同一临界区，见 put()
        try {
          if (!gcm_->commitAsync(WriteAheadLog::serialize_entry(entry))) {
            wal_failed = true;
            return;
          }
        } catch (...) {
          wal_failed = true;
          return;
        }
      }
      removed = shards_[shard_idx]->remove_locked(key);
    });
  } catch (const std::exception &e) {
    recordShardError(shard_idx);
    return false;
  }

  if (wal_failed) {
    throw std::runtime_error("[WAL] remove enqueue failed");
  }
  note_mutation(); // after the mutation is visible, see put()
  return removed;
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::size() const {
  size_t total = 0;
  for (size_t i = 0; i < shards_.size(); ++i) {
    total += shards_[i]->size();
  }
  return total;
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::capacity() const {
  return shards_.size() * (shards_.empty() ? 0 : shards_[0]->capacity());
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::clear() {
  std::shared_ptr<base::GroupCommitManager> gcm_to_sync;
  base::GroupCommitManager::QueueSequence clear_seq = 0;

  {
    std::unique_lock<std::shared_mutex> consistency_lock(global_consistency_lock_);

    note_mutation();

    // 先把「逻辑清空」写成一条 WAL 记录并入队，再清内存，随后释放缓存锁等待落盘。
    //
    // 顺序保证：put/remove 在 global_consistency_lock_ 的 shared 段内就把 WAL
    // 条目入队，clear() 持独占段，因此 CLEAR 的 lsn 一定大于所有逻辑上先于它
    // 的写入，重放顺序与真实顺序一致；清完内存后即可释放锁再等待刷盘，避免
    // 等待 fsync 期间阻塞并发缓存读写。
    if (persistence_enabled_.load(std::memory_order_acquire)) {
      if (recovery_required_.load(std::memory_order_acquire)) {
        throw std::logic_error(
            "[Persistence] Unrecovered history on disk; call recoverFromDisk() before "
            "clear");
      }
      if (!gcm_) {
        throw std::runtime_error(
            "[WAL] clear(): persistence is enabled but group-commit manager is gone");
      }
      LogEntry entry;
      entry.op = LogEntry::CLEAR;
      entry.timestamp_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::high_resolution_clock::now().time_since_epoch())
              .count();
      entry.lsn = next_lsn();
      if (!gcm_->commitAsync(WriteAheadLog::serialize_entry(entry))) {
        throw std::runtime_error("[WAL] clear enqueue failed");
      }
      clear_seq = gcm_->captureSequence();
      gcm_to_sync = gcm_;
    }

    clear_memory_and_index_locked();
  }

  // clear 是破坏性操作，不等组提交的定时窗口：在释放缓存锁后同步等待落盘。
  if (gcm_to_sync) {
    gcm_to_sync->waitUntilDurable(clear_seq);
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::clear_memory_and_index_locked() {
  ann_on_clear();

  for (size_t i = 0; i < shards_.size(); ++i) {
    shards_[i]->clear();
    recordShardSuccess(i);
  }
}

template <typename K, typename V, bool EnableCacheAlign>
CacheStats ShardedCache<K, V, EnableCacheAlign>::getStats() const {
  CacheStats total_stats;

  for (size_t i = 0; i < shards_.size(); ++i) {
    auto shard_stats = shards_[i]->getStats();
    total_stats.hits += shard_stats.hits;
    total_stats.misses += shard_stats.misses;
    total_stats.expired += shard_stats.expired;
    total_stats.evictions += shard_stats.evictions;
    total_stats.puts += shard_stats.puts;
    total_stats.removes += shard_stats.removes;
    total_stats.current_size += shard_stats.current_size;
    total_stats.capacity += shard_stats.capacity;
  }

  return total_stats;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::resetStats() {
  for (size_t i = 0; i < shards_.size(); ++i) {
    shards_[i]->resetStats();
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::enable_persistence(const std::string &data_dir,
                                                              int64_t fsync_interval_ms) {
  if (data_dir.empty()) {
    throw std::invalid_argument("[Persistence] data_dir must not be empty");
  }
  if (fsync_interval_ms < 0) {
    throw std::invalid_argument("[Persistence] fsync_interval_ms must be >= 0");
  }

  std::lock_guard<std::mutex> lock(persistence_mutex_);

  const std::string norm_dir = normalize_persistence_dir(data_dir);

  if (persistence_enabled_.load(std::memory_order_acquire)) {
    if (norm_dir == normalize_persistence_dir(persistence_data_dir_) &&
        fsync_interval_ms == persistence_fsync_interval_ms_) {
      return; // 相同配置重复启用无副作用
    }
    throw std::logic_error(
        "[Persistence] Cannot change configuration while persistence is active");
  }

  if (!last_persistence_dir_.empty() && norm_dir != last_persistence_dir_ && size() > 0) {
    throw std::logic_error(
        "[Persistence] Cannot switch persistence directory on a non-empty instance");
  }

  // 在创建空 wal_1.log 前检查目录是否已有历史记录
  const bool history_present = has_persistence_history(data_dir);

  std::unique_ptr<WriteAheadLog> new_wal;
  std::shared_ptr<base::GroupCommitManager> new_gcm;

  try {
    // 缓存会话下由 GroupCommitManager 独占追加文件，WriteAheadLog 仅负责格式、扫描与编号。
    new_wal = std::make_unique<WriteAheadLog>(
        data_dir, 1024 * 1024, fsync_interval_ms, /*manage_append_file=*/false);
    new_gcm = std::make_shared<base::GroupCommitManager>(
        new_wal->current_wal_path(), 4096, std::chrono::milliseconds(fsync_interval_ms));
    new_gcm->start();

    std::unique_lock<std::shared_mutex> consistency_lock(global_consistency_lock_);
    wal_ = std::move(new_wal);
    gcm_ = std::move(new_gcm);
    persistence_data_dir_ = data_dir;
    last_persistence_dir_ = norm_dir;
    persistence_fsync_interval_ms_ = fsync_interval_ms;
    recovery_required_.store(history_present, std::memory_order_release);
    persistence_enabled_.store(true, std::memory_order_release);
  } catch (const std::exception &e) {
    LOG_ERROR << "[Persistence] Failed to enable: " << e.what();
    auto stop_quietly = [](std::shared_ptr<base::GroupCommitManager> &manager) {
      if (!manager) {
        return;
      }
      try {
        manager->stop();
      } catch (...) {
      }
      manager.reset();
    };
    stop_quietly(new_gcm);
    stop_quietly(gcm_);
    new_wal.reset();
    wal_.reset();
    persistence_data_dir_.clear();
    recovery_required_.store(false, std::memory_order_release);
    persistence_enabled_.store(false, std::memory_order_release);
    throw std::runtime_error(std::string("[Persistence] Failed to enable: ") + e.what());
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::disable_persistence() {
  std::shared_ptr<base::GroupCommitManager> old_gcm;
  std::unique_ptr<WriteAheadLog> old_wal;

  std::lock_guard<std::mutex> lock(persistence_mutex_);

  if (!persistence_enabled_.load(std::memory_order_acquire)) {
    return;
  }

  {
    std::unique_lock<std::shared_mutex> consistency_lock(global_consistency_lock_);
    if (!persistence_enabled_.load(std::memory_order_acquire)) {
      return;
    }

    persistence_enabled_.store(false, std::memory_order_release);
    recovery_required_.store(false, std::memory_order_release);
    old_gcm = std::move(gcm_);
    old_wal = std::move(wal_);
    persistence_data_dir_.clear();
  }

  std::exception_ptr close_error;

  // 全局锁已释放；继续持有 persistence_mutex_，避免并发 enable 复用同一路径。
  if (old_gcm) {
    try {
      old_gcm->flush();
    } catch (...) {
      close_error = std::current_exception();
    }
    try {
      old_gcm->stop();
    } catch (...) {
      if (!close_error) {
        close_error = std::current_exception();
      }
    }
  }

  if (old_wal) {
    try {
      if (!old_wal->flush() && !close_error) {
        close_error = std::make_exception_ptr(
            std::runtime_error("[Persistence] WAL flush failed during disable"));
      }
    } catch (...) {
      if (!close_error) {
        close_error = std::current_exception();
      }
    }
  }

  if (fail_next_disable_flush_for_test_.exchange(false, std::memory_order_acq_rel) &&
      !close_error) {
    close_error = std::make_exception_ptr(
        std::runtime_error("[Persistence] Injected flush failure during disable"));
  }

  if (close_error) {
    std::rethrow_exception(close_error);
  }
}

template <typename K, typename V, bool EnableCacheAlign>
std::map<K, V> ShardedCache<K, V, EnableCacheAlign>::export_all_data() const {
  std::unique_lock<std::shared_mutex> consistency_lock(global_consistency_lock_);

  std::map<K, V> all_data;

  for (size_t i = 0; i < shards_.size(); ++i) {
    auto shard_data = shards_[i]->get_all();
    all_data.insert(shard_data.begin(), shard_data.end());
  }

  return all_data;
}

template <typename K, typename V, bool EnableCacheAlign>
typename ShardedCache<K, V, EnableCacheAlign>::CheckpointCut
ShardedCache<K, V, EnableCacheAlign>::capture_checkpoint_cut() {
  CheckpointCut cut;

  std::shared_ptr<base::GroupCommitManager> gcm_ref;
  std::future<void> rotation_future;
  std::string prev_wal_path;
  std::string next_wal_path;
  std::function<void()> before_export_hook;

  // ---- 屏障 1：读取切点 L 并在同一短屏障内向 FIFO 队列投递 ROTATE 标记 ----
  // 屏障内不等待任何文件 I/O 或轮转结果；标记入队失败则立即中止。
  {
    std::lock_guard<std::mutex> persistence_lock(persistence_mutex_);
    before_export_hook = checkpoint_before_export_hook_for_test_;
    std::unique_lock<std::shared_mutex> barrier1(global_consistency_lock_);
    if (persistence_enabled_.load(std::memory_order_acquire) &&
        recovery_required_.load(std::memory_order_acquire)) {
      throw std::logic_error(
          "[Persistence] Unrecovered history on disk; call recoverFromDisk() before checkpoint");
    }
    cut.snapshot_lsn = current_lsn(); // L

    if (persistence_enabled_.load(std::memory_order_acquire) && wal_ && gcm_) {
      prev_wal_path = wal_->current_wal_path();
      next_wal_path = wal_->nextWalPath();
      gcm_ref = gcm_;
      if (fail_next_rotation_enqueue_for_test_.exchange(false, std::memory_order_acq_rel)) {
        throw std::runtime_error("[Checkpoint] Injected rotation marker enqueue failure");
      }
      rotation_future = gcm_ref->enqueueRotation(next_wal_path);
    }
  }

  auto sync_wal_path_if_rotated = [&]() {
    if (!gcm_ref || !rotation_future.valid()) {
      return;
    }
    try {
      rotation_future.get();
      std::lock_guard<std::mutex> persistence_lock(persistence_mutex_);
      if (wal_ && wal_->current_wal_path() == prev_wal_path) {
        wal_->commit_rotation(next_wal_path);
      }
    } catch (...) {
    }
  };

  try {
    // 测试钩子（锁外执行）
    if (before_export_hook) {
      before_export_hook();
    }

    // ---- 阶段 2：锁外逐分片导出 ----
    // 写线程此时在后台同步旧文件并切换到 next_wal_path；新写进入新文件，旧文件仅含 <= L。
    for (size_t i = 0; i < shards_.size(); ++i) {
      auto records = shards_[i]->get_snapshot_records();
      cut.records.insert(cut.records.end(),
                         std::make_move_iterator(records.begin()),
                         std::make_move_iterator(records.end()));
    }
  } catch (...) {
    sync_wal_path_if_rotated();
    throw;
  }

  // ---- 屏障 2：导出结束后捕获队列序号 H ----
  // H 是队列序号（不可与 LSN 比较），用于确保导出窗口内可能被看见的变更全部落盘后再发布快照。
  base::GroupCommitManager::QueueSequence high_seq = 0;
  if (gcm_ref) {
    std::unique_lock<std::shared_mutex> barrier2(global_consistency_lock_);
    high_seq = gcm_ref->captureSequence();
  }

  // ---- 阶段 3：锁外等待轮转成功与连续同步进度覆盖 H ----
  if (gcm_ref) {
    rotation_future.get();
    {
      std::lock_guard<std::mutex> persistence_lock(persistence_mutex_);
      if (wal_ && wal_->current_wal_path() == prev_wal_path) {
        wal_->commit_rotation(next_wal_path);
      }
    }
    cut.rotated_wal_path = prev_wal_path;
    gcm_ref->waitUntilDurable(high_seq);
  }

  return cut;
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::publish_recovered_state(
    const std::vector<std::pair<K, SnapshotRecord>> &records,
    uint64_t next_lsn,
    std::string *error_out) {
  std::unique_lock<std::shared_mutex> consistency_lock(global_consistency_lock_);

  const size_t shard_count = shards_.size();
  const ttl::ClockSample sample = ttl::sample_clocks();
  std::vector<std::vector<std::pair<K, std::pair<V, ttl::ExpiryInfo>>>> per_shard(
      shard_count);

  for (const auto &[key, rec] : records) {
    const auto expiry = ttl::recover_expiry(rec.expire_at_ms, sample);
    if (!expiry.has_value()) {
      continue;
    }
    const size_t shard_idx = get_shard_index(key);
    per_shard[shard_idx].emplace_back(key, std::make_pair(rec.value, *expiry));
  }

  // 普通 LRU 模式先检查所有分片容量，任何分片超容都拒绝发布并原样保留现有状态；
  // kNoEviction（可靠图模式）允许分片增长，恢复时不套用普通 LRU 容量上限。
  if (eviction_policy_ == EvictionPolicy::kLru) {
    for (size_t i = 0; i < shard_count; ++i) {
      const size_t cap = shards_[i]->capacity();
      if (per_shard[i].size() > cap) {
        std::string msg = "[Recovery] Shard " + std::to_string(i) +
                          " capacity exceeded: required=" +
                          std::to_string(per_shard[i].size()) +
                          ", capacity=" + std::to_string(cap);
        if (error_out) {
          *error_out = msg;
        }
        LOG_ERROR << msg;
        return false;
      }
    }
  }

  // 在临时对象中构建所有分片的缓存，构建期间不触发回调、淘汰或 WAL。
  std::vector<std::unique_ptr<LruCache<K, V, false>>> staged_caches;
  staged_caches.reserve(shard_count);
  for (size_t i = 0; i < shard_count; ++i) {
    staged_caches.push_back(shards_[i]->build_recovery_cache(
        per_shard[i], [this](const K &key, EraseReason) { this->ann_on_erase(key); }));
  }

  // 若此前启用了任意 ANN 索引（主索引或上层命名索引），为恢复后未过期的条目重建索引；
  // 任一索引构建失败时将其标记失效并回退精确查询，不破坏 KV 恢复。
  struct RebuiltAnnSlot {
    std::string name;
    AnnConfig config;
    std::unique_ptr<vector::VectorAnnIndex> index;
  };
  std::vector<RebuiltAnnSlot> rebuilt_ann_slots;
  bool had_ann_slots = false;
  if constexpr (std::is_same_v<K, std::string> && std::is_same_v<V, std::string>) {
    std::vector<std::pair<std::string, AnnConfig>> slot_specs;
    if (ann_any_enabled_.load(std::memory_order_acquire)) {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      for (const auto &slot : ann_slots_) {
        if (slot.index && slot.config.dim > 0) {
          slot_specs.emplace_back(slot.name, slot.config);
        }
      }
    }
    had_ann_slots = !slot_specs.empty();
    if (had_ann_slots) {
      const size_t threads = std::max<size_t>(1, std::thread::hardware_concurrency());
      for (const auto &[slot_name, cfg] : slot_specs) {
        try {
          vector::HnswConfig hnsw_cfg;
          hnsw_cfg.dim = cfg.dim;
          hnsw_cfg.M = cfg.M;
          hnsw_cfg.M0 = cfg.M0;
          hnsw_cfg.ef_construction = cfg.ef_construction;
          hnsw_cfg.metric = cfg.metric;

          auto rebuilt =
              std::make_unique<vector::VectorAnnIndex>(hnsw_cfg, cfg.compact_ratio);
          std::vector<std::string> keys;
          std::vector<float> vectors;
          const size_t expected_bytes = cfg.dim * sizeof(float);

          // 仅索引已通过过期检查且即将发布的条目，防止停机期间过期的键进入索引。
          for (const auto &shard_records : per_shard) {
            for (const auto &[key, val_and_exp] : shard_records) {
              const std::string &value = val_and_exp.first;
              if (value.size() != expected_bytes) {
                continue;
              }
              if (!cfg.key_prefix.empty() && key.rfind(cfg.key_prefix, 0) != 0) {
                continue;
              }
              const float *raw = reinterpret_cast<const float *>(value.data());
              keys.push_back(key);
              vectors.insert(vectors.end(), raw, raw + cfg.dim);
            }
          }

          if (!keys.empty()) {
            rebuilt->build(keys, vectors.data(), keys.size(), threads);
          }
          rebuilt_ann_slots.push_back({slot_name, cfg, std::move(rebuilt)});
        } catch (const std::exception &) {
          // 跳过失败的派生索引槽，回退精确查询。
        }
      }
    }
  }

  // 全部准备就绪后统一发布（仅指针交换与原子写）。
  for (size_t i = 0; i < shard_count; ++i) {
    shards_[i]->swap_cache(std::move(staged_caches[i]));
  }
  if constexpr (std::is_same_v<K, std::string> && std::is_same_v<V, std::string>) {
    if (had_ann_slots) {
      std::unique_lock<std::shared_mutex> lock(ann_mu_);
      ann_slots_.clear();
      bool primary_active = false;
      for (auto &rebuilt : rebuilt_ann_slots) {
        if (rebuilt.name.empty()) {
          primary_active = true;
        }
        ann_slots_.push_back(
            {std::move(rebuilt.name), std::move(rebuilt.config), std::move(rebuilt.index)});
      }
      ann_enabled_.store(primary_active, std::memory_order_release);
      ann_any_enabled_.store(!ann_slots_.empty(), std::memory_order_release);
    }
  }
  reset_lsn(next_lsn);
  recovery_required_.store(false, std::memory_order_release);
  note_mutation();
  return true;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::cleanup_wal_up_to(uint64_t snapshot_lsn) {
  std::lock_guard<std::mutex> lock(persistence_mutex_);
  if (wal_) {
    wal_->cleanup_logs_up_to(snapshot_lsn);
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::vectorPut(const K &key,
                                                     const std::vector<float> &vec,
                                                     int64_t ttl_ms) {
  ttl::validate_ttl_ms(ttl_ms);

  // 将向量序列化为字符串
  std::string serialized_vec = VectorOps::Serialize(vec);

  // 使用基础 put 接口存储
  put(key, serialized_vec, ttl_ms);

  // 显式声明这是向量：普通 put 不再按长度猜（见 ann_on_put 的说明）
  ann_on_put(key, serialized_vec, true);
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<float> ShardedCache<K, V, EnableCacheAlign>::vectorGet(const K &key) {
  auto result = get(key);
  if (!result.has_value()) {
    return {};
  }

  // 反序列化向量数据
  return VectorOps::DeserializeCopy(*result);
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<std::pair<K, float>>
ShardedCache<K, V, EnableCacheAlign>::vector_search_exact_scored(
    const std::vector<float> &query,
    size_t k,
    const std::string &key_prefix,
    vector::AnnMetric metric) {
  std::vector<std::pair<K, float>> results;
  if (query.empty() || k == 0) {
    return results;
  }

  const size_t expected_bytes = query.size() * sizeof(float);
  // Max-heap: the top is the worst kept hit, so eviction is O(log k).
  using Entry = std::pair<float, K>;
  std::priority_queue<Entry> heap;

  // 逐分片提取匹配候选（分片锁内仅按前缀与字节长度过滤），锁外执行 SIMD 评分。
  auto predicate = [&](const K &key, const V &raw_data) -> bool {
    if constexpr (std::is_same_v<V, std::string>) {
      if (raw_data.size() != expected_bytes) {
        return false;
      }
      if constexpr (std::is_same_v<K, std::string>) {
        if (!key_prefix.empty() && key.rfind(key_prefix, 0) != 0) {
          return false;
        }
      }
      return true;
    } else {
      (void)key;
      (void)raw_data;
      return false;
    }
  };

  for (size_t shard_idx = 0; shard_idx < shards_.size(); ++shard_idx) {
    try {
      const auto candidates = shards_[shard_idx]->collect_matching(predicate);
      for (const auto &[key, raw_data] : candidates) {
        const float *vec = reinterpret_cast<const float *>(raw_data.data());
        const float distance =
            (metric == vector::AnnMetric::COSINE)
                ? (1.0f - VectorOps::CosineSimilarity_AVX2(query.data(), vec, query.size()))
                : VectorOps::L2DistanceSquare(query.data(), vec, query.size());
        if (heap.size() < k) {
          heap.push({distance, key});
        } else if (distance < heap.top().first) {
          heap.pop();
          heap.push({distance, key});
        }
      }
    } catch (const std::exception &e) {
      LOG_ERROR << "[VectorSearch] Shard " << shard_idx << " error: " << e.what();
    }
  }

  results.reserve(heap.size());
  while (!heap.empty()) {
    results.emplace_back(heap.top().second, heap.top().first);
    heap.pop();
  }
  std::reverse(results.begin(), results.end()); // ascending distance
  return results;
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<K> ShardedCache<K, V, EnableCacheAlign>::vectorSearch(
    const std::vector<float> &query, int k) {
  std::vector<K> keys;
  if (k <= 0) {
    return keys;
  }
  for (auto &hit : vectorSearchScored(query, static_cast<size_t>(k), 0)) {
    keys.push_back(std::move(hit.first));
  }
  return keys;
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<K> ShardedCache<K, V, EnableCacheAlign>::vectorSearchExact(
    const std::vector<float> &query, int k, const std::string &key_prefix) {
  std::vector<K> keys;
  if (k <= 0) {
    return keys;
  }
  for (auto &hit :
       vector_search_exact_scored(query, static_cast<size_t>(k), key_prefix)) {
    keys.push_back(std::move(hit.first));
  }
  return keys;
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<std::pair<K, float>> ShardedCache<K, V, EnableCacheAlign>::vectorSearchScored(
    const std::vector<float> &query, size_t k, size_t ef, bool exact) {
  if (query.empty() || k == 0) {
    return {};
  }
  if constexpr (!std::is_same_v<K, std::string> || !std::is_same_v<V, std::string>) {
    return vector_search_exact_scored(query, k);
  } else {
    if (!exact && ann_enabled_.load(std::memory_order_acquire)) {
      if (auto hits = search_ann_slot("", query, k, ef)) {
        return *hits;
      }
    }

    // 精确扫描回退：若主索引配置了 key_prefix 或 metric，保持一致的命名空间与度量。
    std::string prefix;
    vector::AnnMetric metric = vector::AnnMetric::L2;
    if (ann_enabled_.load(std::memory_order_acquire)) {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      if (const auto *slot = find_ann_slot_locked("")) {
        prefix = slot->config.key_prefix;
        metric = slot->config.metric;
      }
    }
    return vector_search_exact_scored(query, k, prefix, metric);
  }
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::enable_ann_slot(const std::string &name,
                                                           const AnnConfig &config) {
  if (config.dim == 0) {
    return false;
  }
  if constexpr (!std::is_same_v<K, std::string> || !std::is_same_v<V, std::string>) {
    return false;
  } else {
    vector::HnswConfig hnsw_config;
    hnsw_config.dim = config.dim;
    hnsw_config.M = config.M;
    hnsw_config.M0 = config.M0;
    hnsw_config.ef_construction = config.ef_construction;
    hnsw_config.metric = config.metric;

    auto index =
        std::make_unique<vector::VectorAnnIndex>(hnsw_config, config.compact_ratio);

    std::vector<std::string> keys;
    std::vector<float> vectors;

    // Sampled *before* scanning shards: any write landing during scan or build
    // bumps write_epoch_ and aborts atomic publish instead of installing a partial index.
    const uint64_t epoch_before_snapshot = write_epoch_.load(std::memory_order_acquire);
    const size_t expected_bytes = config.dim * sizeof(float);

    auto predicate = [&](const std::string &key, const std::string &value) -> bool {
      if (value.size() != expected_bytes) {
        return false;
      }
      if (!config.key_prefix.empty() && key.rfind(config.key_prefix, 0) != 0) {
        return false;
      }
      return true;
    };

    for_each_shard_matching(predicate, [&](const std::vector<std::pair<K, V>> &batch) {
      for (const auto &[key, value] : batch) {
        const float *raw = reinterpret_cast<const float *>(value.data());
        keys.push_back(key);
        vectors.insert(vectors.end(), raw, raw + config.dim);
      }
    });

    const size_t threads = std::max<size_t>(1, std::thread::hardware_concurrency());
    if (!keys.empty()) {
      index->build(keys, vectors.data(), keys.size(), threads);
    }

    if (write_epoch_.load(std::memory_order_acquire) != epoch_before_snapshot) {
      LOG_WARN << "[ANN] enable_ann_index aborted: the cache was mutated while the index "
                  "was being built, so the result would be silently incomplete. Enable at "
                  "startup, or quiesce writes first.";
      return false;
    }

    {
      std::unique_lock<std::shared_mutex> lock(ann_mu_);
      if (write_epoch_.load(std::memory_order_acquire) != epoch_before_snapshot) {
        LOG_WARN << "[ANN] enable_ann_index aborted: a write landed between the build and "
                    "the publish; refusing to install an incomplete index.";
        return false;
      }
      if (auto *existing = find_ann_slot_locked(name)) {
        existing->config = config;
        existing->index = std::move(index);
      } else {
        ann_slots_.push_back({name, config, std::move(index)});
      }
      if (name.empty()) {
        ann_enabled_.store(true, std::memory_order_release);
      }
      ann_any_enabled_.store(true, std::memory_order_release);
    }
    return true;
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::disable_ann_slot(const std::string &name) {
  if (name.empty()) {
    ann_enabled_.store(false, std::memory_order_release);
  }
  std::unique_lock<std::shared_mutex> lock(ann_mu_);
  ann_slots_.erase(
      std::remove_if(ann_slots_.begin(),
                     ann_slots_.end(),
                     [&](const AnnIndexSlot &slot) { return slot.name == name; }),
      ann_slots_.end());
  ann_any_enabled_.store(!ann_slots_.empty(), std::memory_order_release);
}

template <typename K, typename V, bool EnableCacheAlign>
std::optional<std::vector<std::pair<K, float>>>
ShardedCache<K, V, EnableCacheAlign>::search_ann_slot(const std::string &name,
                                                      const std::vector<float> &query,
                                                      size_t k,
                                                      size_t ef) {
  if constexpr (!std::is_same_v<K, std::string> || !std::is_same_v<V, std::string>) {
    (void)name;
    (void)query;
    (void)k;
    (void)ef;
    return std::nullopt;
  } else {
    if (query.empty() || k == 0) {
      return std::nullopt;
    }

    std::vector<vector::AnnMatch> approximate;
    size_t indexed_dim = 0;
    vector::AnnMetric metric = vector::AnnMetric::L2;
    std::string prefix;
    {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      const auto *slot = find_ann_slot_locked(name);
      if (!slot || !slot->index || query.size() != slot->config.dim) {
        return std::nullopt;
      }
      const size_t width = (ef == 0) ? slot->config.ef_search : ef;
      indexed_dim = slot->config.dim;
      metric = slot->config.metric;
      prefix = slot->config.key_prefix;
      approximate = slot->index->search(query, k, width);
    }

    // Index lock released; re-read live value from cache and recompute exact distance
    // so evicted, expired, deleted, or overwritten keys are never returned with stale scores.
    std::vector<std::pair<K, float>> results;
    results.reserve(approximate.size());
    const size_t expected_bytes = indexed_dim * sizeof(float);
    for (const auto &match : approximate) {
      const K &key = match.key;
      if (!prefix.empty() && key.rfind(prefix, 0) != 0) {
        continue;
      }
      const auto raw = get(key);
      if (!raw.has_value() || raw->size() != expected_bytes) {
        continue;
      }
      const float *vec = reinterpret_cast<const float *>(raw->data());
      const float dist =
          (metric == vector::AnnMetric::COSINE)
              ? (1.0f - VectorOps::CosineSimilarity_AVX2(query.data(), vec, indexed_dim))
              : VectorOps::L2DistanceSquare(query.data(), vec, indexed_dim);
      results.emplace_back(key, dist);
    }
    std::sort(results.begin(),
              results.end(),
              [](const std::pair<K, float> &lhs, const std::pair<K, float> &rhs) {
                return lhs.second < rhs.second;
              });
    if (results.size() > k) {
      results.resize(k);
    }
    return results;
  }
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::enable_ann_index(const AnnConfig &config) {
  return enable_ann_slot("", config);
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::disable_ann_index() {
  disable_ann_slot("");
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::enable_named_ann_index(
    const std::string &name, const AnnConfig &config) {
  if (name.empty()) {
    return false;
  }
  return enable_ann_slot(name, config);
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::disable_named_ann_index(
    const std::string &name) {
  if (name.empty()) {
    return;
  }
  disable_ann_slot(name);
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::named_ann_enabled(
    const std::string &name) const {
  if (!ann_any_enabled_.load(std::memory_order_acquire)) {
    return false;
  }
  std::shared_lock<std::shared_mutex> lock(ann_mu_);
  return find_ann_slot_locked(name) != nullptr;
}

template <typename K, typename V, bool EnableCacheAlign>
std::optional<std::vector<std::pair<K, float>>>
ShardedCache<K, V, EnableCacheAlign>::search_named_ann_index(
    const std::string &name, const std::vector<float> &query, size_t k, size_t ef) {
  if (name.empty() || !ann_any_enabled_.load(std::memory_order_acquire)) {
    return std::nullopt;
  }
  return search_ann_slot(name, query, k, ef);
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<vector::AnnStats> ShardedCache<K, V, EnableCacheAlign>::ann_stats() const {
  std::vector<vector::AnnStats> stats;
  std::shared_lock<std::shared_mutex> lock(ann_mu_);
  for (const auto &slot : ann_slots_) {
    if (slot.index) {
      stats.push_back(slot.index->stats());
    }
  }
  return stats;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::ann_on_put(const K &key,
                                                      const V &value,
                                                      bool typed) {
  if (!ann_any_enabled_.load(std::memory_order_acquire)) {
    return;
  }
  if constexpr (std::is_same_v<K, std::string> && std::is_same_v<V, std::string>) {
    // Snapshot slot configs under ann_mu_ once, then release ann_mu_ before any
    // shard lock acquisition (maintaining shard -> ann_mu_ lock ordering).
    struct SlotSnapshot {
      std::string name;
      size_t dim;
      std::string prefix;
      bool qualifies;
    };
    std::vector<SlotSnapshot> snapshots;
    bool any_retire = false;
    bool any_publish = false;
    {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      if (ann_slots_.empty()) {
        return;
      }
      snapshots.reserve(ann_slots_.size());
      for (const auto &slot : ann_slots_) {
        if (!slot.index) {
          continue;
        }
        const size_t dim_bytes = slot.config.dim * sizeof(float);
        const bool has_prefix = !slot.config.key_prefix.empty();
        const bool matches_prefix =
            has_prefix && key.rfind(slot.config.key_prefix, 0) == 0;
        // Admission policy (no hardcoded domain prefixes):
        // - If the index has an explicit key_prefix, keys under that prefix of
        //   matching byte length enter on either put or vectorPut.
        // - If key_prefix is empty, only explicit vectorPut (typed=true) enters;
        //   same-length plain put retires any stale entry instead.
        const bool qualifies =
            (value.size() == dim_bytes) && (has_prefix ? matches_prefix : typed);
        any_retire = any_retire || !qualifies;
        any_publish = any_publish || qualifies;
        snapshots.push_back({slot.name, slot.config.dim, slot.config.key_prefix, qualifies});
      }
    }

    if (any_retire) {
      shards_[get_shard_index(key)]->with_value_equality(
          key, value, [&](bool still_mine) {
            if (!still_mine) {
              return;
            }
            std::shared_lock<std::shared_mutex> lock(ann_mu_);
            for (const auto &snap : snapshots) {
              if (snap.qualifies) {
                continue;
              }
              auto *slot = find_ann_slot_locked(snap.name);
              if (slot && slot->index && slot->index->contains(key)) {
                slot->index->erase_without_compaction(key);
              }
            }
          });
    }

    if (!any_publish) {
      return;
    }

    std::vector<float> published_vec;
    size_t published_dim = 0;
    std::vector<std::string> published_slots;
    std::vector<std::string> failed_slots;
    {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      for (const auto &snap : snapshots) {
        if (!snap.qualifies) {
          continue;
        }
        auto *slot = find_ann_slot_locked(snap.name);
        if (!slot || !slot->index || slot->config.dim != snap.dim ||
            slot->config.key_prefix != snap.prefix) {
          continue;
        }
        if (published_dim != snap.dim) {
          published_vec.resize(snap.dim);
          std::memcpy(published_vec.data(), value.data(), snap.dim * sizeof(float));
          published_dim = snap.dim;
        }
        try {
          slot->index->upsert(key, published_vec);
          published_slots.push_back(snap.name);
        } catch (const std::exception &) {
          failed_slots.push_back(snap.name);
        }
      }
    }

    for (const auto &failed_name : failed_slots) {
      disable_ann_slot(failed_name);
    }

    // 发布之后回查：防止 put/remove 交错在索引中遗留幽灵节点（锁序保持在 ann_mu_ 之外）。
    if (!published_slots.empty()) {
      const auto current = shards_[get_shard_index(key)]->value_size(key);
      if (!current.has_value() || *current != value.size()) {
        std::shared_lock<std::shared_mutex> lock(ann_mu_);
        for (const auto &slot_name : published_slots) {
          auto *slot = find_ann_slot_locked(slot_name);
          if (slot && slot->index && slot->config.dim == published_vec.size()) {
            slot->index->erase_if_value(key, published_vec);
          }
        }
      }
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::log_eviction(const K &key) {
  if (!persistence_enabled_.load(std::memory_order_acquire) || !gcm_) {
    return;
  }
  if constexpr (std::is_same_v<K, std::string> && std::is_same_v<V, std::string>) {
    try {
      LogEntry entry;
      entry.op = LogEntry::DELETE;
      entry.key = Serializer<K>::serialize(key);
      entry.timestamp_ms =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              std::chrono::high_resolution_clock::now().time_since_epoch())
              .count();
      // 取号发生在持有分片锁期间，与该 key 的其它写互斥：之后写同一 key 的
      // PUT 一定拿到更大的 LSN，恢复按 LSN 排序即可保证顺序。
      entry.lsn = next_lsn();
      if (!gcm_->commitAsync(WriteAheadLog::serialize_entry(entry))) {
        // 条目已经从内存里删掉了，回滚不了。明确降级：继续服务，但不再承诺
        // "重启后状态一致"。
        persistence_degraded_.store(true, std::memory_order_release);
        persistence_degraded_events_.fetch_add(1, std::memory_order_relaxed);
        LOG_ERROR << "[WAL] eviction delete enqueue failed; persistence is now "
                     "degraded (a restart may resurrect the evicted key)";
      }
    } catch (const std::exception &e) {
      persistence_degraded_.store(true, std::memory_order_release);
      persistence_degraded_events_.fetch_add(1, std::memory_order_relaxed);
      LOG_ERROR << "[WAL] eviction delete failed; persistence is now degraded: "
                << e.what();
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::ann_on_erase(const K &key) {
  if (!ann_any_enabled_.load(std::memory_order_acquire)) {
    return;
  }
  if constexpr (std::is_same_v<K, std::string>) {
    // Called under the shard lock: only O(1) erasure here. Never compact -
    // a rebuild costs a whole graph and would stall the shard.
    std::shared_lock<std::shared_mutex> lock(ann_mu_);
    for (auto &slot : ann_slots_) {
      if (slot.index) {
        slot.index->erase_without_compaction(key);
      }
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::ann_on_clear() {
  if (!ann_any_enabled_.load(std::memory_order_acquire)) {
    return;
  }
  std::unique_lock<std::shared_mutex> lock(ann_mu_);
  for (auto &slot : ann_slots_) {
    if (slot.index) {
      slot.index->clear();
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::startExpirationService(
    std::chrono::milliseconds check_interval, size_t sample_size) {
  if (expiration_manager_) {
    return; // 已启动
  }

  // 构造函数自动启动线程
  expiration_manager_ = std::make_unique<base::ExpirationManager>(
      [this](size_t shard_id, size_t sample_size) {
        return this->expirationCallback(shard_id, sample_size);
      },
      shards_.size(),
      check_interval,
      sample_size);
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::stopExpirationService() {
  // 析构函数自动停止线程，只需重置指针
  expiration_manager_.reset();
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::expirationCallback(size_t shard_id,
                                                                size_t sample_size) {
  if (shard_id >= shards_.size()) {
    return 0;
  }

  auto &shard = shards_[shard_id];

  // 非阻塞锁：避免与业务线程竞争
  if (!shard->try_lock()) {
    // 锁竞争不算错误，返回 SIZE_MAX 作为哨兵值
    return SIZE_MAX;
  }

  size_t expired_count = 0;
  bool succeeded = false;
  {
    struct LockGuard {
      EnhancedLruShard *shard_;

      ~LockGuard() { shard_->unlock(); }
    } guard {shard.get()};

    try {
      // 随机采样并删除过期key
      auto keys = shard->randomSample(sample_size);
      expired_count = shard->expireKeys(keys);
      succeeded = true;
    } catch (const std::exception &) {
      succeeded = false;
    }
  }

  // 在释放分片锁后再更新诊断统计，避免与 health_mutex_ 形成嵌套锁序。
  if (succeeded) {
    recordShardSuccess(shard_id);
    return expired_count;
  }
  recordShardError(shard_id);
  return 0;
}

template <typename K, typename V, bool EnableCacheAlign>
base::ExpirationManager::Stats ShardedCache<K, V, EnableCacheAlign>::getExpirationStats()
    const {
  if (expiration_manager_) {
    return expiration_manager_->getStats();
  }
  return {};
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::manualExpiration(int shard_id) {
  size_t total_expired = 0;

  if (shard_id == -1) {
    for (auto &shard : shards_) {
      total_expired += shard->cleanupExpiredKeysFullScan();
    }
  } else if (shard_id >= 0 && shard_id < static_cast<int>(shards_.size())) {
    total_expired = shards_[static_cast<size_t>(shard_id)]->cleanupExpiredKeysFullScan();
  }

  return total_expired;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::recordShardError(size_t shard_id) {
  std::lock_guard<std::mutex> lock(health_mutex_);
  shard_error_counts_[shard_id]++;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::recordShardSuccess(size_t shard_id) {
  std::lock_guard<std::mutex> lock(health_mutex_);
  shard_error_counts_[shard_id] = 0; // 重置错误计数
}

template <typename K, typename V, bool EnableCacheAlign>
typename ShardedCache<K, V, EnableCacheAlign>::HealthStatus
ShardedCache<K, V, EnableCacheAlign>::getHealthStatus() const {
  std::lock_guard<std::mutex> lock(health_mutex_);

  HealthStatus status;
  status.total_shards = shards_.size();
  status.healthy_shards = status.total_shards;
  status.overall_healthy = (status.total_shards > 0);
  status.disabled_shards.clear();
  status.error_counts = shard_error_counts_;
  status.last_health_check = last_health_check_;

  // 诊断统计仅用于可观测性，不控制任何分片的数据可见性。
  int total_errors = 0;
  for (const auto &[shard_id, count] : shard_error_counts_) {
    total_errors += count;
  }
  status.error_rate = status.total_shards > 0
                        ? static_cast<double>(total_errors) / status.total_shards
                        : 0.0;

  return status;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::performHealthCheck() {
  // 仅更新诊断时间戳；绝不持 health_mutex_ 调用分片接口，避免反向锁序。
  std::lock_guard<std::mutex> lock(health_mutex_);
  last_health_check_ = std::chrono::steady_clock::now();
}

template <typename K, typename V, bool EnableCacheAlign>
ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::EnhancedLruShard(
    size_t capacity, EvictionPolicy policy)
    : cache_(std::make_unique<LruCache<K, V, false>>(capacity, policy)),
      rng_((static_cast<uint64_t>(std::random_device {}()) << 32) ^
           static_cast<uint64_t>(std::random_device {}()) ^
           reinterpret_cast<uintptr_t>(this)) {}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::try_lock() {
  return mutex_wrapper_.mutex.try_lock();
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::unlock() {
  mutex_wrapper_.mutex.unlock();
}

template <typename K, typename V, bool EnableCacheAlign>
std::optional<V> ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::get(
    const K &key) {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  return cache_->get(key);
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::put(const K &key,
                                                                 const V &value,
                                                                 int64_t ttl_ms) {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  cache_->put(key, value, ttl_ms);
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::remove(const K &key) {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  return cache_->remove(key);
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::size() const {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  return cache_->size();
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::capacity() const {
  return cache_->capacity();
}

template <typename K, typename V, bool EnableCacheAlign>
CacheStats ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::getStats() const {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  return cache_->getStats();
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::resetStats() {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  cache_->resetStats();
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::clear() {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  cache_->clear();
}

template <typename K, typename V, bool EnableCacheAlign>
std::map<K, V> ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::get_all() const {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  return cache_->get_all();
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<std::pair<K, typename ShardedCache<K, V, EnableCacheAlign>::SnapshotRecord>>
ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::get_snapshot_records() const {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  auto flat = cache_->snapshot_records();
  std::vector<std::pair<K, SnapshotRecord>> records;
  records.reserve(flat.size());
  for (auto &entry : flat) {
    // 搬移，不拷贝：key 可能是 std::string。
    records.emplace_back(
        std::move(entry.first),
        SnapshotRecord {std::move(entry.second.first), entry.second.second});
  }
  return records;
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<K> ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::randomSample(
    size_t sample_size) {
  // 调用前必须已获取锁
  return cache_->sample_keys(sample_size, rng_);
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::expireKeys(
    const std::vector<K> &keys) {
  // 调用前必须已获取 EnhancedLruShard 的锁
  // LruCache<K,V,false> 内部使用 NullMutex，锁由外层 mutex_wrapper_ 统一管理
  return cache_->expire_keys(keys);
}

template <typename K, typename V, bool EnableCacheAlign>
size_t
ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::cleanupExpiredKeysFullScan() {
  std::lock_guard<std::mutex> lock(mutex_wrapper_.mutex);
  return cache_->cleanup_expired_keys();
}

#if defined(MINKV_EXTERN_SHARDED_CACHE) && \
    !defined(MINKV_SHARDED_CACHE_EXPLICIT_INSTANTIATION_TU)
extern template class ShardedCache<std::string, std::string>;
#endif

} // namespace db
} // namespace minkv
