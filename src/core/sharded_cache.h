#pragma once

#include <algorithm>
#include <atomic>
#include <cstring>
#include <iterator>
#include <functional>
#include <future>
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
 * @tparam EnableCacheAlign 是否启用缓存行对齐（默认false）
 */
template <typename K, typename V, bool EnableCacheAlign = false>
class ShardedCache {
public:
  /**
   * @brief 构造函数
   * @param capacity_per_shard 每个分片的容量
   * @param shard_count 分片数量（默认32，通用配置）
   */
  ShardedCache(size_t capacity_per_shard, size_t shard_count = 32);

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
    /// Optional key prefix.
    ///
    /// The startup scan can only judge a value by its length, so without this
    /// a plain blob of the right size is indexed once and then eroded on its
    /// first overwrite. Setting a prefix makes the rebuild rule coherent:
    /// only keys under that namespace are rebuilt, and a plain put may only
    /// add keys under it. Empty keeps the legacy length-only behaviour.
    std::string key_prefix;
  };

  /**
   * @brief Enable approximate search over the vectors already stored.
   *
   * Performs one full scan to build the graph; afterwards put / remove / TTL
   * expiry / capacity eviction keep the index in sync. Keys with the "vec:"
   * prefix also enter the cosine index used by graph retrieval.
   *
   * @return false when dim is 0 or K/V are not std::string
   */
  bool enable_ann_index(const AnnConfig &config);

  /// Disable approximate search; vectorSearch goes back to the exact scan.
  void disable_ann_index();

  bool ann_enabled() const { return ann_enabled_.load(std::memory_order_acquire); }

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

  /// Exact nearest neighbours (brute force): ground truth, tests, fallback.
  std::vector<K> vectorSearchExact(const std::vector<float> &query, int k);

  /**
   * @brief Query the cosine index, which holds only the "vec:" keys.
   *
   * Returns nullopt when the index is disabled or the query dimension differs,
   * so the graph layer can fall back to its exact scan.
   */
  std::optional<std::vector<std::pair<K, float>>> vectorSearchGraph(
      const std::vector<float> &query, size_t k);

  /// Whether an enabled index covers this dimension.
  bool ann_matches_dimension(size_t dim) const {
    std::shared_lock<std::shared_mutex> lock(ann_mu_);
    return ann_enabled_.load(std::memory_order_acquire) && ann_config_.dim == dim;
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
   * @brief 恢复专用写入：直接写分片，不触发 WAL
   *
   * 仅供 recover_from_disk 调用，此时无并发写入。
   *
   * @param expire_at_ms 绝对过期时间（0 = 永不过期）。停机期间已经过期的条目
   *                     直接丢弃，否则它们会以永久条目的身份复活。
   */
  void put_for_recovery(const K &key, const V &value, int64_t expire_at_ms = 0) {
    note_mutation();
    const int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::high_resolution_clock::now()
                                   .time_since_epoch())
                               .count();
    if (expire_at_ms != 0 && expire_at_ms <= now_ms) {
      return; // 停机期间过期：恢复出来也不该存活
    }
    const int64_t ttl_ms = expire_at_ms == 0 ? 0 : (expire_at_ms - now_ms);
    size_t shard_idx = get_shard_index(key);
    shards_[shard_idx]->put(key, value, ttl_ms);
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
    EnhancedLruShard(size_t capacity);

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
    // 条件对齐的互斥锁包装
    struct alignas(EnableCacheAlign ? 64 : 1) AlignedMutex {
      mutable std::mutex mutex;
      // 填充至 64 字节（仅在对齐时生效）
      static constexpr size_t padding_size =
          EnableCacheAlign ? (64 - sizeof(std::mutex)) : 0;
      char padding[padding_size];
    } mutex_wrapper_;

    std::unique_ptr<LruCache<K, V, false>>
        cache_; // ThreadSafe=false：锁由 mutex_wrapper_ 统一管理，消除双重加锁
    mutable std::mt19937 rng_;
  };

  std::vector<std::unique_ptr<EnhancedLruShard>> shards_;

  // ---- HNSW approximate search ----
  // A value is indexed only when its byte size equals dim * sizeof(float).
  // Every other dimension takes the exact path: slower rather than silently
  // returning incomplete results.
  mutable std::shared_mutex ann_mu_; ///< guards swapping the two index pointers
  std::unique_ptr<vector::VectorAnnIndex> ann_l2_;
  std::unique_ptr<vector::VectorAnnIndex> ann_cosine_;
  AnnConfig ann_config_;
  std::atomic<bool> ann_enabled_ {false};
  /// Bumped by every mutation. enable_ann_index snapshots this around the
  /// rebuild: if it moved, writes landed in the window the build cannot see,
  /// and publishing would leave a silently incomplete index.
  std::atomic<uint64_t> write_epoch_ {0};
  /// 淘汰记录写失败时置位；见 persistence_degraded()。
  std::atomic<bool> persistence_degraded_ {false};
  std::atomic<uint64_t> persistence_degraded_events_ {0};

  void note_mutation() { write_epoch_.fetch_add(1, std::memory_order_acq_rel); }

  void ann_on_put(const K &key, const V &value, bool typed);
  void ann_on_erase(const K &key);
  /// 为容量淘汰补一条 DELETE，使重启不会复活它。调用时持有该分片的锁。
  void log_eviction(const K &key);
  void ann_on_clear();
  /// 清空全部分片与向量索引；调用方需持 global_consistency_lock_，或处于恢复期。
  void clear_memory_and_index_locked();
  std::vector<std::pair<K, float>> vector_search_exact_scored(
      const std::vector<float> &query, size_t k);

  std::unique_ptr<WriteAheadLog> wal_;
  std::unique_ptr<base::GroupCommitManager> gcm_;
  std::atomic<bool> persistence_enabled_ {false};
  std::string persistence_data_dir_;
  int64_t persistence_fsync_interval_ms_ {1000};
  mutable std::shared_mutex global_consistency_lock_;
  mutable std::mutex persistence_mutex_;

  std::atomic<uint64_t> global_lsn_ {1}; ///< 全局LSN计数器，从1开始，严格单调递增

  std::unique_ptr<base::ExpirationManager> expiration_manager_;

  mutable std::mutex health_mutex_;
  std::unordered_map<size_t, int> shard_error_counts_;
  std::unordered_set<size_t> disabled_shards_;
  std::chrono::steady_clock::time_point last_health_check_;

  static constexpr int MAX_CONSECUTIVE_ERRORS = 5;
  static constexpr auto HEALTH_CHECK_INTERVAL = std::chrono::minutes(1);

  size_t get_shard_index(const K &key) const;
  size_t expirationCallback(size_t shard_id, size_t sample_size);
  void recordShardError(size_t shard_id);
  void recordShardSuccess(size_t shard_id);
  bool isShardDisabled(size_t shard_id) const;
};

template <typename K, typename V, bool EnableCacheAlign>
ShardedCache<K, V, EnableCacheAlign>::ShardedCache(size_t capacity_per_shard,
                                                   size_t shard_count)
    : last_health_check_(std::chrono::steady_clock::now()) {
  if (shard_count == 0) {
    throw std::invalid_argument("ShardedCache: shard_count must be > 0");
  }

  // 创建分片
  for (size_t i = 0; i < shard_count; ++i) {
    auto shard = std::make_unique<EnhancedLruShard>(capacity_per_shard);
    // remove, TTL expiry and capacity eviction all reach LruCache::erase_node,
    // so a single hook keeps the vector index free of ghost keys.
    shard->set_on_erase([this](const K &key, EraseReason reason) {
      this->ann_on_erase(key);
      // 只有容量淘汰需要补一条 DELETE：显式删除自己会写，TTL 已随值持久化。
      if (reason == EraseReason::kEvicted) {
        this->log_eviction(key);
      }
    });
    shards_.push_back(std::move(shard));
  }
}

template <typename K, typename V, bool EnableCacheAlign>
ShardedCache<K, V, EnableCacheAlign>::~ShardedCache() {
  // expiration_manager_ 析构时自动 join 后台线程，无需手动调用
  // stopExpirationService()
  expiration_manager_.reset();
  disable_persistence();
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
void ShardedCache<K, V, EnableCacheAlign>::put(const K &key,
                                               const V &value,
                                               int64_t ttl_ms) {
  const bool persistence_active = persistence_enabled_.load(std::memory_order_acquire);

  std::shared_lock<std::shared_mutex> consistency_lock(global_consistency_lock_,
                                                       std::defer_lock);
  if (persistence_active) [[unlikely]] {
    consistency_lock.lock();
  }

  size_t shard_idx = get_shard_index(key);

  const bool write_wal =
      persistence_active && persistence_enabled_.load(std::memory_order_acquire) && gcm_;

  // 记录内容可以先准备好（这一步与顺序无关），但 **LSN 必须在分片临界区内
  // 分配**，并且入队要发生在内存修改之前：
  //
  //  - LSN 顺序必须等于"实际修改顺序"。淘汰回调、put、remove 都在同一把分片锁
  //    内取号，三者因此可比；否则会出现"PUT 先取号、remove 后取号"，恢复按 LSN
  //    重放时把 DELETE 排在 PUT 之后，新值被抹掉。
  //  - 入队失败时不修改内存，调用方可以安全重试（与既有契约一致）。
  LogEntry entry;
  if (write_wal) [[unlikely]] {
    entry.op = LogEntry::PUT;
    entry.key = Serializer<K>::serialize(key);
    entry.value = Serializer<V>::serialize(value);
    const int64_t now_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch())
            .count();
    entry.timestamp_ms = now_ms;
    // TTL 必须随记录一起持久化：只写 PUT 不写过期时间，重启后这些键会变成
    // 永久键，既复活了本该淘汰的数据，又让缓存只涨不落。
    entry.expire_at_ms = ttl_ms > 0 ? now_ms + ttl_ms : 0;
  }

  bool mutated = false;
  bool wal_failed = false;
  try {
    shards_[shard_idx]->with_lock([&]() {
      if (write_wal) {
        entry.lsn = next_lsn();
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
      shards_[shard_idx]->put_locked(key, value, ttl_ms);
      mutated = true;
    });
  } catch (const std::exception &e) {
    // Shard put 是 noexcept 操作，仅捕获极端异常
    recordShardError(shard_idx);
  }

  if (wal_failed) {
    // 内存没有被修改，调用方可以重试。
    throw std::runtime_error("[WAL] put enqueue failed");
  }
  if (!mutated) {
    return;
  }

  // Bumped *after* the memory write: enable_ann_index samples this counter
  // around its snapshot, so it must only count mutations the snapshot can
  // already see. A write still in flight keeps the counter still and aborts
  // the publish instead of slipping in unindexed.
  note_mutation();
  ann_on_put(key, value, false); // shard lock already released
}

template <typename K, typename V, bool EnableCacheAlign>
template <typename F>
V ShardedCache<K, V, EnableCacheAlign>::update_in_place(const K &key, F &&updater) {
  const bool persistence_active = persistence_enabled_.load(std::memory_order_acquire);

  std::shared_lock<std::shared_mutex> consistency_lock(global_consistency_lock_,
                                                       std::defer_lock);
  if (persistence_active) [[unlikely]] {
    consistency_lock.lock();
  }

  size_t shard_idx = get_shard_index(key);

  const bool write_wal =
      persistence_active && persistence_enabled_.load(std::memory_order_acquire) && gcm_;

  bool wal_precommit_failed = false;
  std::optional<V> updated_value;
  try {
    updated_value = shards_[shard_idx]->update_in_place_with_precommit(
        key, std::forward<F>(updater), [&](const V &new_val) {
          if (!write_wal) [[likely]] {
            return;
          }

          try {
            LogEntry entry;
            entry.op = LogEntry::PUT;
            entry.key = Serializer<K>::serialize(key);
            entry.value = Serializer<V>::serialize(new_val);
            entry.timestamp_ms =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::high_resolution_clock::now().time_since_epoch())
                    .count();
            entry.lsn = next_lsn();
            std::string serialized = WriteAheadLog::serialize_entry(entry);
            if (!gcm_->commitAsync(std::move(serialized))) {
              throw std::runtime_error("enqueue failed");
            }
          } catch (const std::exception &e) {
            wal_precommit_failed = true;
            throw std::runtime_error("[WAL] update_in_place precommit failed: " +
                                     std::string(e.what()));
          }
        });
  } catch (const std::exception &e) {
    if (!wal_precommit_failed) {
      recordShardError(shard_idx);
    }
    throw;
  }

  note_mutation(); // after the mutation is visible, see put()
  ann_on_put(key, *updated_value, false);
  return *updated_value;
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::remove(const K &key) {
  const bool persistence_active = persistence_enabled_.load(std::memory_order_acquire);

  std::shared_lock<std::shared_mutex> consistency_lock(global_consistency_lock_,
                                                       std::defer_lock);
  if (persistence_active) [[unlikely]] {
    consistency_lock.lock();
  }

  size_t shard_idx = get_shard_index(key);

  const bool write_wal =
      persistence_active && persistence_enabled_.load(std::memory_order_acquire) && gcm_;

  LogEntry entry;
  if (write_wal) [[unlikely]] {
    entry.op = LogEntry::DELETE;
    entry.key = Serializer<K>::serialize(key);
    entry.timestamp_ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(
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
  // 遍历所有分片，跳过被禁用的分片，累加各分片的存活条目数
  for (size_t i = 0; i < shards_.size(); ++i) {
    if (!isShardDisabled(i)) {
      try {
        total += shards_[i]->size();
      } catch (...) {
        // 忽略单个分片的错误，不影响其他分片的统计
      }
    }
  }
  return total;
}

template <typename K, typename V, bool EnableCacheAlign>
size_t ShardedCache<K, V, EnableCacheAlign>::capacity() const {
  return shards_.size() * (shards_.empty() ? 0 : shards_[0]->capacity());
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::clear() {
  std::unique_lock<std::shared_mutex> consistency_lock(global_consistency_lock_);

  note_mutation();

  // 先把「逻辑清空」写成一条 WAL 记录并落盘，再清内存。
  //
  // 只清内存是不够的：恢复 = 载入最新快照 + 重放 lsn 之后的 WAL。如果 clear()
  // 不留痕迹，下一次启动会把清除前的 PUT 全部重放回来；若此前跑过
  // checkpoint，快照里也仍然留着这批数据 —— 调用方看到的就是「删了又活了」。
  //
  // 为什么用一条 CLEAR 记录，而不是截断 WAL / 删快照：
  //   - 破坏性的文件操作一旦中途失败，会留下「内存已清、盘上还有」的窗口；
  //   - 一条 O(1) 记录没有这个窗口，重放时它会先丢弃旧快照的全部内容；
  //   - 旧 WAL 文件由下一次 checkpoint 自然淘汰 —— 那次快照拍到的已经是空
  //     状态，所以丢掉 CLEAR 之前的历史是安全的。
  //
  // 顺序保证：put/remove 在 global_consistency_lock_ 的 shared 段内就把 WAL
  // 条目入队，clear() 持独占段，因此 CLEAR 的 lsn 一定大于所有逻辑上先于它
  // 的写入，重放顺序与真实顺序一致。
  if (persistence_enabled_.load(std::memory_order_acquire)) {
    if (!gcm_) {
      std::cerr << "[WAL] clear(): persistence is enabled but the group-commit "
                   "manager is gone; the CLEAR record cannot be logged, so a "
                   "restart may resurrect the cleared data."
                << std::endl;
    } else {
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
      // clear 是破坏性操作，不等组提交的 1 秒窗口：返回前刷盘。
      gcm_->flush();
    }
  }

  clear_memory_and_index_locked();
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::clear_memory_and_index_locked() {
  ann_on_clear();

  for (size_t i = 0; i < shards_.size(); ++i) {
    if (!isShardDisabled(i)) {
      try {
        shards_[i]->clear();
        recordShardSuccess(i);
      } catch (const std::exception &e) {
        recordShardError(i);
      }
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
CacheStats ShardedCache<K, V, EnableCacheAlign>::getStats() const {
  CacheStats total_stats;

  for (size_t i = 0; i < shards_.size(); ++i) {
    if (!isShardDisabled(i)) {
      try {
        auto shard_stats = shards_[i]->getStats();
        total_stats.hits += shard_stats.hits;
        total_stats.misses += shard_stats.misses;
        total_stats.expired += shard_stats.expired;
        total_stats.evictions += shard_stats.evictions;
        total_stats.puts += shard_stats.puts;
        total_stats.removes += shard_stats.removes;
        total_stats.current_size += shard_stats.current_size;
        total_stats.capacity += shard_stats.capacity;
      } catch (...) {
        // 忽略单个分片的错误
      }
    }
  }

  return total_stats;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::resetStats() {
  for (size_t i = 0; i < shards_.size(); ++i) {
    if (!isShardDisabled(i)) {
      try {
        shards_[i]->resetStats();
      } catch (...) {
        // 忽略单个分片的错误
      }
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::enable_persistence(const std::string &data_dir,
                                                              int64_t fsync_interval_ms) {
  std::lock_guard<std::mutex> lock(persistence_mutex_);

  if (persistence_enabled_.load(std::memory_order_acquire)) {
    return; // 已启用
  }

  std::unique_ptr<WriteAheadLog> new_wal;
  std::unique_ptr<base::GroupCommitManager> new_gcm;

  try {
    new_wal = std::make_unique<WriteAheadLog>(data_dir, 1024 * 1024, fsync_interval_ms);
    new_gcm = std::make_unique<base::GroupCommitManager>(
        new_wal->current_wal_path(), 4096, std::chrono::milliseconds(fsync_interval_ms));
    new_gcm->start();

    std::unique_lock<std::shared_mutex> consistency_lock(global_consistency_lock_);
    wal_ = std::move(new_wal);
    gcm_ = std::move(new_gcm);
    persistence_data_dir_ = data_dir;
    persistence_fsync_interval_ms_ = fsync_interval_ms;
    persistence_enabled_.store(true, std::memory_order_release);
  } catch (const std::exception &e) {
    std::cerr << "[Persistence] Failed to enable: " << e.what() << std::endl;
    // Unwind completely. A failure after gcm_ and wal_ were published leaves
    // the locals moved-from, so the live objects are the members: leaving them
    // running while persistence_enabled_ is false would strand a commit thread
    // on a WAL that the write path no longer feeds.
    auto stop_quietly = [](std::unique_ptr<base::GroupCommitManager> &manager) {
      if (!manager) {
        return;
      }
      try {
        manager->stop();
      } catch (...) {
        // Nothing useful to do while unwinding.
      }
      manager.reset();
    };
    stop_quietly(new_gcm);
    stop_quietly(gcm_);
    new_wal.reset();
    wal_.reset();
    persistence_data_dir_.clear();
    persistence_enabled_.store(false, std::memory_order_release);
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::disable_persistence() {
  std::unique_ptr<base::GroupCommitManager> old_gcm;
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
    old_gcm = std::move(gcm_);
    old_wal = std::move(wal_);
    persistence_data_dir_.clear();
  }

  // 全局锁已释放；继续持有 persistence_mutex_，避免并发 enable 复用同一路径。
  if (old_gcm) {
    old_gcm->flush();
    old_gcm->stop();
  }

  if (old_wal) {
    old_wal->flush();
  }
}

template <typename K, typename V, bool EnableCacheAlign>
std::map<K, V> ShardedCache<K, V, EnableCacheAlign>::export_all_data() const {
  std::unique_lock<std::shared_mutex> consistency_lock(global_consistency_lock_);

  std::map<K, V> all_data;

  for (size_t i = 0; i < shards_.size(); ++i) {
    if (!isShardDisabled(i)) {
      try {
        auto shard_data = shards_[i]->get_all();
        all_data.insert(shard_data.begin(), shard_data.end());
      } catch (const std::exception &e) {
        std::cerr << "[Export] Shard " << i << " error: " << e.what() << std::endl;
      }
    }
  }

  return all_data;
}

template <typename K, typename V, bool EnableCacheAlign>
typename ShardedCache<K, V, EnableCacheAlign>::CheckpointCut
ShardedCache<K, V, EnableCacheAlign>::capture_checkpoint_cut() {
  CheckpointCut cut;

  // ---- 阶段 A：只固定 LSN ---------------------------------------------------
  // 屏障内只做一次锁获取 + 一次原子读，不附带任何 I/O。此刻没有在途写，所以
  // lsn <= snapshot_lsn 的写都已经落到分片里。
  {
    std::unique_lock<std::shared_mutex> barrier(global_consistency_lock_);
    cut.snapshot_lsn = current_lsn();
  }

  // ---- 阶段 B：锁外导出 -----------------------------------------------------
  // 不持全局写锁，也不建 std::map：每个分片在自己的锁内一次读出扁平数组，
  // 锁外只做搬移。
  //
  // 正确性：阶段 A 的屏障保证了所有 lsn <= snapshot_lsn 的写都已可见，所以导出
  // 至少覆盖到该 LSN；导出期间发生的写 lsn > snapshot_lsn，一定在 WAL 里，恢复
  // 时按 LSN 重放覆盖。快照因此可能包含"比 snapshot_lsn 更新"的状态，这对 PUT /
  // DELETE 是可收敛的（后写覆盖先写）。
  for (size_t i = 0; i < shards_.size(); ++i) {
    if (isShardDisabled(i)) {
      continue;
    }
    try {
      auto records = shards_[i]->get_snapshot_records();
      cut.records.insert(cut.records.end(),
                         std::make_move_iterator(records.begin()),
                         std::make_move_iterator(records.end()));
    } catch (const std::exception &e) {
      std::cerr << "[Checkpoint] Shard " << i << " export error: " << e.what()
                << std::endl;
    }
  }

  // ---- 阶段 C：把 WAL 刷盘（不持屏障，写继续跑） -----------------------------
  // fsync 是这条路径上最贵的一步，而它只是把队列写完，不需要与写互斥。
  {
    std::lock_guard<std::mutex> persistence_lock(persistence_mutex_);
    if (gcm_) {
      gcm_->flush();
    }
  }

  // ---- 阶段 D：短屏障，停旧组提交 + 轮转 + 重建 -------------------------------
  // 为什么还得有屏障：刚停掉的组提交会让并发 put 的 commitAsync 返回 false，
  // 而 put 路径尚未处理"组提交突然消失"。这里只剩"导出期间新到的那点数据"要
  // 刷，所以屏障是毫秒级而不是几十毫秒。
  {
    std::lock_guard<std::mutex> persistence_lock(persistence_mutex_);
    std::unique_lock<std::shared_mutex> barrier(global_consistency_lock_);

    if (gcm_) {
      gcm_->stop();
      gcm_.reset();
    }
    if (wal_) {
      wal_->flush();
      cut.rotated_wal_path = wal_->rotate();
    }
    if (wal_ && !persistence_data_dir_.empty()) {
      gcm_ = std::make_unique<base::GroupCommitManager>(
          wal_->current_wal_path(),
          4096,
          std::chrono::milliseconds(persistence_fsync_interval_ms_));
      gcm_->start();
    }
  }

  return cut;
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
    const std::vector<float> &query, size_t k) {
  std::vector<std::pair<K, float>> results;
  if (query.empty() || k == 0) {
    return results;
  }

  // Max-heap: the top is the worst kept hit, so eviction is O(log k).
  using Entry = std::pair<float, K>;
  std::priority_queue<Entry> heap;

  for (size_t shard_idx = 0; shard_idx < shards_.size(); ++shard_idx) {
    if (isShardDisabled(shard_idx)) {
      continue;
    }
    try {
      const auto all_data = shards_[shard_idx]->get_all();
      for (const auto &[key, raw_data] : all_data) {
        if (raw_data.size() != query.size() * sizeof(float)) {
          continue; // dimension mismatch
        }
        const float *vec = reinterpret_cast<const float *>(raw_data.data());
        const float distance =
            VectorOps::L2DistanceSquare(query.data(), vec, query.size());
        if (heap.size() < k) {
          heap.push({distance, key});
        } else if (distance < heap.top().first) {
          heap.pop();
          heap.push({distance, key});
        }
      }
    } catch (const std::exception &e) {
      std::cerr << "[VectorSearch] Shard " << shard_idx << " error: " << e.what()
                << std::endl;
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
    const std::vector<float> &query, int k) {
  std::vector<K> keys;
  if (k <= 0) {
    return keys;
  }
  for (auto &hit : vector_search_exact_scored(query, static_cast<size_t>(k))) {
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
    std::vector<vector::AnnMatch> approximate;
    size_t indexed_dim = 0;
    {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      if (exact || !ann_enabled_.load(std::memory_order_acquire) || !ann_l2_ ||
          query.size() != ann_config_.dim) {
        lock.unlock();
        // Disabled, or a dimension this cache does not index: exact scan.
        return vector_search_exact_scored(query, k);
      }
      const size_t width = ef == 0 ? ann_config_.ef_search : ef;
      indexed_dim = ann_config_.dim;
      approximate = ann_l2_->search(query, k, width);
    }

    // Index lock released; re-check existence in the cache. Eviction and index
    // maintenance leave a very short window where the graph still holds a key
    // the cache has already dropped.
    //
    // Existence alone is not enough. The same key can be rewritten between the
    // graph walk and this loop: the index then reports the distance of the
    // vector it captured, while the cache holds a different one, and the pair
    // (key, stale score) misleads whatever ranks on that score. Re-read the
    // current value and recompute the distance, so key and score always
    // describe the same bytes. It costs one distance per candidate (k of them),
    // which is noise next to the graph walk.
    std::vector<std::pair<K, float>> results;
    results.reserve(approximate.size());
    for (const auto &match : approximate) {
      const K key = match.key;
      // vectorGet decodes the stored representation: the cache holds a
      // serialised vector, not raw floats.
      const std::vector<float> current = vectorGet(key);
      if (current.size() != indexed_dim) {
        continue; // evicted, or no longer a vector of the indexed dimension
      }
      results.emplace_back(
          key, VectorOps::L2DistanceSquare(query.data(), current.data(), indexed_dim));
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
  if (config.dim == 0) {
    return false;
  }
  if constexpr (!std::is_same_v<K, std::string> || !std::is_same_v<V, std::string>) {
    return false;
  } else {
    vector::HnswConfig l2_config;
    l2_config.dim = config.dim;
    l2_config.M = config.M;
    l2_config.M0 = config.M0;
    l2_config.ef_construction = config.ef_construction;
    l2_config.metric = vector::AnnMetric::L2;

    vector::HnswConfig cosine_config = l2_config;
    cosine_config.metric = vector::AnnMetric::COSINE;

    auto l2_index =
        std::make_unique<vector::VectorAnnIndex>(l2_config, config.compact_ratio);
    auto cosine_index =
        std::make_unique<vector::VectorAnnIndex>(cosine_config, config.compact_ratio);

    // One full scan of what is already stored. "vec:" keys also go into the
    // cosine index used by graph retrieval.
    std::vector<std::string> keys;
    std::vector<float> vectors;
    std::vector<std::string> graph_keys;
    std::vector<float> graph_vectors;

    // Sampled *before* the snapshot: a write landing between the two would
    // otherwise be counted as covered while its data is not in `all_data`.
    const uint64_t epoch_before_snapshot = write_epoch_.load(std::memory_order_acquire);
    const auto all_data = export_all_data();
    const size_t expected_bytes = config.dim * sizeof(float);
    for (const auto &[key, value] : all_data) {
      if (value.size() != expected_bytes) {
        continue;
      }
      if (!config.key_prefix.empty() && key.rfind(config.key_prefix, 0) != 0) {
        continue;
      }
      const float *raw = reinterpret_cast<const float *>(value.data());
      keys.push_back(key);
      vectors.insert(vectors.end(), raw, raw + config.dim);
      if (key.rfind("vec:", 0) == 0) {
        graph_keys.push_back(key);
        graph_vectors.insert(graph_vectors.end(), raw, raw + config.dim);
      }
    }

    const size_t threads = std::max<size_t>(1, std::thread::hardware_concurrency());
    if (!keys.empty()) {
      l2_index->build(keys, vectors.data(), keys.size(), threads);
    }
    if (!graph_keys.empty()) {
      cosine_index->build(graph_keys, graph_vectors.data(), graph_keys.size(), threads);
    }

    if (write_epoch_.load(std::memory_order_acquire) != epoch_before_snapshot) {
      std::fprintf(
          stderr,
          "[ANN] enable_ann_index aborted: the cache was mutated while the index "
          "was being built, so the result would be silently incomplete. Enable at "
          "startup, or quiesce writes first.\n");
      return false;
    }

    {
      // Publish and enable in one critical section. ann_mu_ exclusive also
      // excludes ann_on_put, so every write that arrives after this block
      // indexes itself; and a write that committed before we took the lock has
      // already bumped the epoch, which the re-check turns into an abort.
      // Checking outside the lock and then storing the flag separately left a
      // window where a write landed in the cache but never in the index.
      std::unique_lock<std::shared_mutex> lock(ann_mu_);
      if (write_epoch_.load(std::memory_order_acquire) != epoch_before_snapshot) {
        std::fprintf(
            stderr,
            "[ANN] enable_ann_index aborted: a write landed between the build and "
            "the publish; refusing to install an incomplete index.\n");
        return false;
      }
      ann_l2_ = std::move(l2_index);
      ann_cosine_ = std::move(cosine_index);
      ann_config_ = config;
      ann_enabled_.store(true, std::memory_order_release);
    }
    return true;
  }
}

template <typename K, typename V, bool EnableCacheAlign>
std::optional<std::vector<std::pair<K, float>>>
ShardedCache<K, V, EnableCacheAlign>::vectorSearchGraph(const std::vector<float> &query,
                                                        size_t k) {
  if constexpr (!std::is_same_v<K, std::string> || !std::is_same_v<V, std::string>) {
    return std::nullopt;
  } else {
    if (query.empty() || k == 0) {
      return std::nullopt;
    }
    std::vector<vector::AnnMatch> matches;
    {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      if (!ann_enabled_.load(std::memory_order_acquire) || !ann_cosine_ ||
          query.size() != ann_config_.dim) {
        return std::nullopt;
      }
      matches = ann_cosine_->search(query, k, ann_config_.ef_search);
    }

    // Index lock released; drop candidates the cache no longer holds.
    std::vector<std::pair<K, float>> results;
    results.reserve(matches.size());
    for (const auto &match : matches) {
      const K key = match.key;
      if (shards_[get_shard_index(key)]->contains(key)) {
        results.emplace_back(key, match.score);
      }
    }
    return results;
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::disable_ann_index() {
  ann_enabled_.store(false, std::memory_order_release);
  std::unique_lock<std::shared_mutex> lock(ann_mu_);
  ann_l2_.reset();
  ann_cosine_.reset();
}

template <typename K, typename V, bool EnableCacheAlign>
std::vector<vector::AnnStats> ShardedCache<K, V, EnableCacheAlign>::ann_stats() const {
  std::vector<vector::AnnStats> stats;
  std::shared_lock<std::shared_mutex> lock(ann_mu_);
  if (ann_l2_) {
    stats.push_back(ann_l2_->stats());
  }
  if (ann_cosine_) {
    stats.push_back(ann_cosine_->stats());
  }
  return stats;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::ann_on_put(const K &key,
                                                      const V &value,
                                                      bool typed) {
  if (!ann_enabled_.load(std::memory_order_acquire)) {
    return;
  }
  if constexpr (std::is_same_v<K, std::string> && std::is_same_v<V, std::string>) {
    // Read the configuration under the index lock once, then decide outside it:
    // the retire path below takes the shard lock *before* ann_mu_ (the order
    // ann_on_erase uses), so it cannot run while ann_mu_ is already held.
    size_t dim_bytes = 0;
    std::string prefix;
    {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      if (!ann_l2_) {
        return;
      }
      dim_bytes = ann_config_.dim * sizeof(float);
      prefix = ann_config_.key_prefix;
    }

    const bool is_graph_key = key.rfind("vec:", 0) == 0;
    // A value enters the graph only when the caller declared it a vector
    // (vectorPut) or it lives in the "vec:" namespace owned by the graph layer.
    // Length alone is not evidence: a plain 512-byte blob used to be inserted as
    // a 128d vector, which benchmark_kv_overhead measured at ~23000x the cost of
    // a normal put. A configured prefix is an explicit ownership contract: keys
    // under it may enter through a plain put as well, which is what makes a
    // restart rebuild meaningful.
    const bool matches_prefix = !prefix.empty() && key.rfind(prefix, 0) == 0;

    if (value.size() != dim_bytes || (!typed && !is_graph_key && !matches_prefix)) {
      // Retire an earlier version so a key that stopped being a vector stops
      // being returned. The check and the erase are one step: the shard lock is
      // held across both, and a concurrent vectorPut must write this shard
      // before it can publish, so it cannot land a fresh vector between them
      // (that used to erase the winner and leave the cache with a vector the
      // index no longer had).
      shards_[get_shard_index(key)]->with_value_equality(
          key, value, [&](bool still_mine) {
            if (!still_mine) {
              // A later write replaced this value; it owns the entry now (and
              // will retire or re-publish it itself).
              return;
            }
            std::shared_lock<std::shared_mutex> lock(ann_mu_);
            if (ann_l2_ && ann_l2_->contains(key)) {
              ann_l2_->erase_without_compaction(key);
            }
            if (ann_cosine_ && ann_cosine_->contains(key)) {
              ann_cosine_->erase_without_compaction(key);
            }
          });
      return;
    }

    std::vector<float> published_vec;
    bool published = false;
    try {
      std::shared_lock<std::shared_mutex> lock(ann_mu_);
      if (!ann_l2_) {
        return;
      }
      published_vec.resize(ann_config_.dim);
      std::memcpy(published_vec.data(), value.data(), dim_bytes);
      ann_l2_->upsert(key, published_vec);
      if (ann_cosine_ && is_graph_key) {
        ann_cosine_->upsert(key, published_vec);
      }
      published = true;
    } catch (const std::exception &) {
      // An index failure must never fail the KV write itself.
    }

    // 发布之后回查：索引在分片锁之外维护，所以 put 与 remove 交错时，
    // on_erase 回调可能在我们插入之前就跑完了 —— 这个条目不会再有任何删除
    // 路径来撤它，会一直占着图节点和向量副本（压缩也清不掉，因为它没有墓碑）。
    //
    // 回查放在 ann_mu_ 之外：ann_on_erase 的锁序是「分片锁 -> ann_mu_」，
    // 若持 ann_mu_ 再取分片锁就会形成 ABBA 死锁。
    if (published) {
      const auto current = shards_[get_shard_index(key)]->value_size(key);
      if (!current.has_value() || *current != value.size()) {
        // erase_if_value 按内容匹配：期间若有更新的写入换了向量，这里什么都不
        // 做，不会误删新版本；compact 重新编号也不影响匹配。
        std::shared_lock<std::shared_mutex> lock(ann_mu_);
        if (ann_l2_) {
          ann_l2_->erase_if_value(key, published_vec);
        }
        if (ann_cosine_ && is_graph_key) {
          ann_cosine_->erase_if_value(key, published_vec);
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
        std::cerr << "[WAL] eviction delete enqueue failed; persistence is now "
                     "degraded (a restart may resurrect the evicted key)"
                  << std::endl;
      }
    } catch (const std::exception &e) {
      persistence_degraded_.store(true, std::memory_order_release);
      persistence_degraded_events_.fetch_add(1, std::memory_order_relaxed);
      std::cerr << "[WAL] eviction delete failed; persistence is now degraded: "
                << e.what() << std::endl;
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::ann_on_erase(const K &key) {
  if (!ann_enabled_.load(std::memory_order_acquire)) {
    return;
  }
  if constexpr (std::is_same_v<K, std::string>) {
    // Called under the shard lock: only O(1) erasure here. Never compact -
    // a rebuild costs a whole graph and would stall the shard.
    std::shared_lock<std::shared_mutex> lock(ann_mu_);
    if (ann_l2_) {
      ann_l2_->erase_without_compaction(key);
    }
    if (ann_cosine_) {
      ann_cosine_->erase_without_compaction(key);
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::ann_on_clear() {
  if (!ann_enabled_.load(std::memory_order_acquire)) {
    return;
  }
  std::unique_lock<std::shared_mutex> lock(ann_mu_);
  if (ann_l2_) {
    ann_l2_->clear();
  }
  if (ann_cosine_) {
    ann_cosine_->clear();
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
  if (shard_id >= shards_.size() || isShardDisabled(shard_id)) {
    return 0;
  }

  auto &shard = shards_[shard_id];

  // 非阻塞锁：避免与业务线程竞争
  if (!shard->try_lock()) {
    // 锁竞争不算错误，返回 SIZE_MAX 作为哨兵值
    return SIZE_MAX;
  }

  // RAII锁管理
  struct LockGuard {
    EnhancedLruShard *shard_;

    ~LockGuard() { shard_->unlock(); }
  } guard {shard.get()};

  try {
    // 随机采样并删除过期key
    auto keys = shard->randomSample(sample_size);
    size_t expired_count = shard->expireKeys(keys);

    // 成功处理，重置错误计数
    recordShardSuccess(shard_id);

    return expired_count;

  } catch (const std::exception &e) {
    // 真正的异常才记录错误
    recordShardError(shard_id);
    return 0;
  }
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

  if (shard_error_counts_[shard_id] >= MAX_CONSECUTIVE_ERRORS) {
    disabled_shards_.insert(shard_id);
  }
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::recordShardSuccess(size_t shard_id) {
  std::lock_guard<std::mutex> lock(health_mutex_);
  shard_error_counts_[shard_id] = 0; // 重置错误计数
}

template <typename K, typename V, bool EnableCacheAlign>
bool ShardedCache<K, V, EnableCacheAlign>::isShardDisabled(size_t shard_id) const {
  std::lock_guard<std::mutex> lock(health_mutex_);
  return disabled_shards_.count(shard_id) > 0;
}

template <typename K, typename V, bool EnableCacheAlign>
typename ShardedCache<K, V, EnableCacheAlign>::HealthStatus
ShardedCache<K, V, EnableCacheAlign>::getHealthStatus() const {
  std::lock_guard<std::mutex> lock(health_mutex_);

  HealthStatus status;
  status.total_shards = shards_.size();
  status.healthy_shards = status.total_shards - disabled_shards_.size();
  status.overall_healthy =
      (status.healthy_shards > status.total_shards / 2); // 超过一半健康
  status.disabled_shards.assign(disabled_shards_.begin(), disabled_shards_.end());
  status.error_counts = shard_error_counts_;
  status.last_health_check = last_health_check_;

  // 计算错误率
  int total_errors = 0;
  for (const auto &[shard_id, count] : shard_error_counts_) {
    total_errors += count;
  }
  status.error_rate =
      static_cast<double>(total_errors) / (status.total_shards * MAX_CONSECUTIVE_ERRORS);

  return status;
}

template <typename K, typename V, bool EnableCacheAlign>
void ShardedCache<K, V, EnableCacheAlign>::performHealthCheck() {
  std::lock_guard<std::mutex> lock(health_mutex_);

  last_health_check_ = std::chrono::steady_clock::now();

  // 尝试重新启用被禁用的分片
  for (auto it = disabled_shards_.begin(); it != disabled_shards_.end();) {
    size_t shard_id = *it;

    try {
      // 测试分片健康状态
      auto test_key = K {};
      shards_[shard_id]->get(test_key);

      // 重新启用
      shard_error_counts_[shard_id] = 0;
      it = disabled_shards_.erase(it);
    } catch (...) {
      // 保持禁用
      ++it;
    }
  }
}

template <typename K, typename V, bool EnableCacheAlign>
ShardedCache<K, V, EnableCacheAlign>::EnhancedLruShard::EnhancedLruShard(size_t capacity)
    : cache_(std::make_unique<LruCache<K, V, false>>(capacity)),
      rng_(std::random_device {}()) {}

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

} // namespace db
} // namespace minkv
