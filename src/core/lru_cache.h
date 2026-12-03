#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iostream>
#include <list>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <shared_mutex>
#include <thread>
#include <unordered_map>
#include <vector>

namespace minkv {
namespace db {

/**
 * @brief 为什么移除一个条目
 *
 * 三条删除路径在持久化层语义不同，回调必须能区分：
 *  - kExplicit：调用方显式 remove()，WAL 里已经有一条 DELETE；
 *  - kExpired：TTL 到期，PUT 记录里已带绝对过期时间，恢复时会被丢弃；
 *  - kEvicted：容量淘汰，除此之外没有任何持久化痕迹 —— 只有它需要补 DELETE。
 */
enum class EraseReason : uint8_t { kExplicit, kExpired, kEvicted };

/**
 * @brief 缓存统计信息结构体
 *
 * 记录缓存的命中、未命中、过期、淘汰等统计数据。
 * 用于监控缓存效果和调优缓存策略。
 */
struct CacheStats {
  uint64_t hits = 0;       // 命中次数（get 成功返回数据）
  uint64_t misses = 0;     // 未命中次数（get 返回 nullopt）
  uint64_t expired = 0;    // 过期次数（因 TTL 过期而删除）
  uint64_t evictions = 0;  // 淘汰次数（因容量满而删除）
  uint64_t puts = 0;       // 插入次数（put 调用次数）
  uint64_t removes = 0;    // 删除次数（remove 成功次数）
  size_t current_size = 0; // 当前缓存大小
  size_t capacity = 0;     // 缓存容量

  uint64_t start_time_ms = 0;       // 缓存启动时间（毫秒时间戳）
  uint64_t last_access_time_ms = 0; // 最后访问时间（毫秒时间戳）
  uint64_t last_hit_time_ms = 0;    // 最后命中时间（毫秒时间戳）
  uint64_t last_miss_time_ms = 0;   // 最后未命中时间（毫秒时间戳）

  size_t peak_size = 0;  // 历史峰值大小
  uint64_t peak_qps = 0; // 历史峰值 QPS（每秒查询数）

  // 总查询次数
  uint64_t total_gets() const { return hits + misses; }

  // 总写入次数
  uint64_t total_puts() const { return puts; }

  // 总删除次数
  uint64_t total_removes() const { return removes; }

  // 计算命中率
  double hit_rate() const {
    uint64_t total = hits + misses;
    return total > 0 ? static_cast<double>(hits) / total : 0.0;
  }

  // 计算未命中率
  double miss_rate() const {
    uint64_t total = hits + misses;
    return total > 0 ? static_cast<double>(misses) / total : 0.0;
  }

  // 计算过期率（过期次数 / 未命中次数）
  double expiry_rate() const {
    return misses > 0 ? static_cast<double>(expired) / misses : 0.0;
  }

  // 计算容量使用率
  double usage_rate() const {
    return capacity > 0 ? static_cast<double>(current_size) / capacity : 0.0;
  }

  // 计算运行时长（秒）
  double uptime_seconds() const {
    if (start_time_ms == 0 || last_access_time_ms == 0)
      return 0.0;
    return static_cast<double>(last_access_time_ms - start_time_ms) / 1000.0;
  }

  // 计算平均 QPS
  double avg_qps() const {
    double uptime = uptime_seconds();
    return uptime > 0 ? static_cast<double>(hits + misses) / uptime : 0.0;
  }
};

/**
 * @brief 模板化的 LRU 缓存实现（支持 TTL）
 *
 * 使用 std::list 维护访问顺序，std::unordered_map 实现 O(1) 查找。
 * ThreadSafe=true 时内部加锁；ThreadSafe=false 时不加锁，
 * 由外层（EnhancedLruShard）统一管理锁，消除双重加锁开销。
 *
 * @tparam K 键类型（必须支持 std::hash 和 operator==）
 * @tparam V 值类型
 * @tparam ThreadSafe 是否启用内部锁，默认 true；被 ShardedCache 包装时设为 false
 */
template <typename K, typename V, bool ThreadSafe = true>
class LruCache {
public:
  // 构造函数，指定缓存容量
  explicit LruCache(size_t capacity);
  ~LruCache();

  // 禁止拷贝和赋值
  LruCache(const LruCache &) = delete;
  LruCache &operator=(const LruCache &) = delete;

  /**
   * @brief 获取数据
   * 如果 key 存在且未过期，将该节点移动到链表头部（标记为最近使用），并返回
   * value。 如果 key 过期，自动删除并返回 nullopt。
   * @return 如果存在且未过期返回 value，否则返回 std::nullopt
   */
  std::optional<V> get(const K &key);

  /**
   * @brief 插入或更新数据
   * 1. 如果 key 存在：更新 value，移动到头部。
   * 2. 如果 key 不存在：
   *    - 如果缓存满了：删除链表尾部（最久未使用）的数据，新数据插入头部。
   *    - 如果未满：直接插入头部。
   *
   * @param key 键
   * @param value 值
   * @param ttl_ms 过期时间（毫秒）。0 表示永不过期。
   */
  void put(const K &key, const V &value, int64_t ttl_ms = 0);

  /**
   * @brief 删除数据
   */
  bool remove(const K &key);

  /**
   * @brief Register a callback fired whenever a node is removed.
   *
   * Explicit remove, TTL expiry and capacity eviction all funnel through
   * erase_node, so one hook here covers all three. The vector index relies on
   * it to avoid returning keys that are no longer cached. The callback runs
   * under the shard lock, so it must stay cheap.
   */
  void set_on_erase(std::function<void(const K &, EraseReason)> callback) {
    on_erase_ = std::move(callback);
  }

  /**
   * @brief Whether the key exists and has not expired (does not promote it).
   */
  bool contains(const K &key) const;

  /**
   * @brief Byte size of the cached value, without promoting it or copying it.
   *
   * Index maintenance uses it to notice that the key was removed or overwritten
   * with something that is not a vector. Expired entries count as absent.
   */
  std::optional<size_t> value_size(const K &key) const;

  /**
   * @brief Whether the cached value is still exactly `expected`.
   *
   * Lets a writer tell "nobody has overwritten my value yet" from "a later
   * write won", which decides whether it still owns the index entry.
   */
  bool equals(const K &key, const V &expected) const;

  /**
   * @brief 快照导出：扁平数组（值 + 绝对过期时间，0 = 永不过期）
   *
   * 与 get_all_with_expiry 的区别：不建 std::map（每条一个节点分配），并且
   * 对整个分片只读一次时钟 —— 旧的 is_expired() 是逐条 clock_gettime，全部
   * 发生在分片锁内。快照导出是持锁路径，这两个开销直接决定读停顿。
   */
  std::vector<std::pair<K, std::pair<V, int64_t>>> snapshot_records() const;

  // 获取当前缓存大小
  size_t size() const;

  // 获取缓存容量
  size_t capacity() const { return capacity_; }

  /**
   * @brief 获取缓存统计信息
   *
   * 返回当前缓存的统计数据，包括命中率、未命中率、过期率等。
   */
  CacheStats getStats() const;

  /**
   * @brief 重置统计信息
   *
   * 清除所有统计计数器，但不影响缓存数据。
   */
  void resetStats();

  /**
   * @brief 清空所有缓存数据
   */
  void clear();

  /**
   * @brief 启动后台过期键清理线程
   *
   * 定期扫描缓存中的过期键并删除，防止内存泄漏。
   * 重复调用安全，清理线程已运行时直接返回。
   *
   * @param cleanup_interval_ms 清理间隔（毫秒），默认 1000ms
   */
  void start_cleanup_thread(int64_t cleanup_interval_ms = 1000);

  /**
   * @brief 停止后台清理线程
   *
   * 调用此方法会等待清理线程优雅退出；重复调用安全。
   */
  void stop_cleanup_thread();

  /**
   * @brief 手动触发一次过期键清理
   *
   * 扫描所有键，删除已过期的键。
   * 返回本次清理删除的键数量。
   */
  size_t cleanup_expired_keys();

  /**
   * @brief 基于渐进游标做有界采样
   *
   * 每次最多只遍历有限个节点，避免后台过期线程退化成全量扫描。
   *
   * @param sample_size 期望采样数量
   * @param rng 调用方提供的随机数生成器，用于打乱小样本顺序
   * @return 采样得到的 key 列表（实际数量 <= sample_size）
   */
  std::vector<K> sample_keys(size_t sample_size, std::mt19937 &rng);

  /**
   * @brief 仅检查并删除指定 key 中已过期的条目
   * @param keys 待检查的 key 列表
   * @return 实际删除的过期条目数
   */
  size_t expire_keys(const std::vector<K> &keys);

  /**
   * @brief 获取所有有效的键值对（用于向量搜索等场景）
   *
   * 返回所有未过期的键值对。
   *
   * @return 包含所有有效键值对的 map
   */
  std::map<K, V> get_all() const;

private:
  size_t capacity_; // 最大容量

  // 双向链表：存储实际的 Key-Value 对
  struct Node {
    K key;                  // 键
    V value;                // 值
    int64_t expiry_time_ms; // 过期时间戳（毫秒），0 表示永不过期
    // Per-Key 节流：每个节点独立记录上次提升时间戳
    // 避免全局节流导致高并发下 LRU 退化为 FIFO/随机淘汰
    std::atomic<uint64_t> last_promote_ms {0};

    // std::atomic 不可拷贝/移动，需要自定义构造函数
    Node(const K &k, const V &v, int64_t expiry)
        : key(k), value(v), expiry_time_ms(expiry), last_promote_ms(0) {}

    Node(K &&k, V &&v, int64_t expiry)
        : key(std::move(k)),
          value(std::move(v)),
          expiry_time_ms(expiry),
          last_promote_ms(0) {}

    Node(const Node &other)
        : key(other.key),
          value(other.value),
          expiry_time_ms(other.expiry_time_ms),
          last_promote_ms(other.last_promote_ms.load(std::memory_order_relaxed)) {}

    Node(Node &&other) noexcept
        : key(std::move(other.key)),
          value(std::move(other.value)),
          expiry_time_ms(other.expiry_time_ms),
          last_promote_ms(other.last_promote_ms.load(std::memory_order_relaxed)) {}

    Node &operator=(const Node &other) {
      if (this != &other) {
        key = other.key;
        value = other.value;
        expiry_time_ms = other.expiry_time_ms;
        last_promote_ms.store(other.last_promote_ms.load(std::memory_order_relaxed),
                              std::memory_order_relaxed);
      }
      return *this;
    }

    Node &operator=(Node &&other) noexcept {
      if (this != &other) {
        key = std::move(other.key);
        value = std::move(other.value);
        expiry_time_ms = other.expiry_time_ms;
        last_promote_ms.store(other.last_promote_ms.load(std::memory_order_relaxed),
                              std::memory_order_relaxed);
      }
      return *this;
    }
  };

  std::list<Node> cache_list_; // 真正存数据的地方

  // 哈希表：Key -> 链表迭代器
  using ListIterator = typename std::list<Node>::iterator;
  std::unordered_map<K, ListIterator> map_; // 导航 (索引)

  // 互斥锁（ThreadSafe=false 时为空结构体，零开销）
  struct NullMutex {
    void lock() {}

    void unlock() {}

    bool try_lock() { return true; }
  };

  using MutexType = std::conditional_t<ThreadSafe, std::shared_mutex, NullMutex>;
  mutable MutexType mutex_;

  mutable std::atomic<uint64_t> stats_hits_ {0};
  mutable std::atomic<uint64_t> stats_misses_ {0};
  mutable std::atomic<uint64_t> stats_expired_ {0};
  mutable std::atomic<uint64_t> stats_evictions_ {0};
  mutable std::atomic<uint64_t> stats_puts_ {0};
  mutable std::atomic<uint64_t> stats_removes_ {0};

  uint64_t start_time_ms_ {0};                            // 缓存启动时间
  mutable std::atomic<uint64_t> last_access_time_ms_ {0}; // 最后访问时间
  mutable std::atomic<uint64_t> last_hit_time_ms_ {0};    // 最后命中时间
  mutable std::atomic<uint64_t> last_miss_time_ms_ {0};   // 最后未命中时间

  mutable std::atomic<size_t> peak_size_ {0}; // 历史峰值大小

  std::thread cleanup_thread_; // 后台清理线程
  std::mutex cleanup_control_mutex_;
  std::condition_variable cleanup_cv_;
  bool cleanup_running_ {false};       // 由 cleanup_control_mutex_ 保护
  bool cleanup_stopping_ {false};      // 防止 stop/join 与 restart 并发交错
  int64_t cleanup_interval_ms_ {1000}; // 清理间隔（毫秒）

  // 辅助函数：检查节点是否过期
  bool is_expired(const Node &node) const;

  // 辅助函数：获取当前时间戳（毫秒）
  static int64_t current_time_ms();

  // 辅助函数：更新峰值大小
  void update_peak_size() const;

  // 辅助函数：后台清理线程的主函数
  void cleanup_thread_main();

  // 辅助函数：删除指定节点并维护游标
  ListIterator erase_node(ListIterator it, EraseReason reason);

  /// Removal notification: erase_node calls it before unlinking the node.
  std::function<void(const K &, EraseReason)> on_erase_;

  // 渐进式过期清理游标，避免每轮都从头全量扫描
  ListIterator expiration_cursor_;
};

template <typename K, typename V, bool ThreadSafe>
int64_t LruCache<K, V, ThreadSafe>::current_time_ms() {
  auto now = std::chrono::high_resolution_clock::now();
  auto duration = now.time_since_epoch();
  return std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
}

template <typename K, typename V, bool ThreadSafe>
bool LruCache<K, V, ThreadSafe>::is_expired(const Node &node) const {
  if (node.expiry_time_ms == 0) {
    return false;
  }
  return current_time_ms() > node.expiry_time_ms;
}

template <typename K, typename V, bool ThreadSafe>
LruCache<K, V, ThreadSafe>::LruCache(size_t capacity)
    : capacity_(capacity),
      start_time_ms_(static_cast<uint64_t>(current_time_ms())),
      expiration_cursor_(cache_list_.end()) {}

template <typename K, typename V, bool ThreadSafe>
LruCache<K, V, ThreadSafe>::~LruCache() {
  stop_cleanup_thread();
}

template <typename K, typename V, bool ThreadSafe>
std::optional<V> LruCache<K, V, ThreadSafe>::get(const K &key) {
  uint64_t now = static_cast<uint64_t>(current_time_ms());
  last_access_time_ms_.store(now, std::memory_order_relaxed);

  // ThreadSafe=true 时走双路径（读锁快路径 + 写锁慢路径）
  // ThreadSafe=false 时外层 Shard 已持锁，直接走单路径
  if constexpr (ThreadSafe) {
    // 1. 快速路径 (Fast Path)：只加读锁
    {
      std::shared_lock<std::shared_mutex> lock(mutex_);
      auto it = map_.find(key);
      if (it == map_.end()) {
        ++stats_misses_;
        last_miss_time_ms_.store(now, std::memory_order_relaxed);
        return std::nullopt;
      }
      if (!is_expired(*it->second)) {
        uint64_t last = it->second->last_promote_ms.load(std::memory_order_relaxed);
        if (now >= last && (now - last) <= 1000) {
          ++stats_hits_;
          last_hit_time_ms_.store(now, std::memory_order_relaxed);
          return it->second->value;
        }
      }
    }
    // 2. 慢速路径 (Slow Path)：加写锁
    std::lock_guard<std::shared_mutex> lock(mutex_);
    auto it = map_.find(key);
    if (it == map_.end()) {
      ++stats_misses_;
      return std::nullopt;
    }
    if (is_expired(*it->second)) {
      erase_node(it->second, EraseReason::kExpired);
      ++stats_expired_;
      ++stats_misses_;
      return std::nullopt;
    }
    uint64_t last = it->second->last_promote_ms.load(std::memory_order_relaxed);
    if (now >= last && (now - last) > 1000) {
      cache_list_.splice(cache_list_.begin(), cache_list_, it->second);
      it->second->last_promote_ms.store(now, std::memory_order_relaxed);
    }
    ++stats_hits_;
    last_hit_time_ms_.store(now, std::memory_order_relaxed);
    return it->second->value;
  } else {
    // ThreadSafe=false：无锁单路径，外层 Shard 已持锁
    auto it = map_.find(key);
    if (it == map_.end()) {
      ++stats_misses_;
      last_miss_time_ms_.store(now, std::memory_order_relaxed);
      return std::nullopt;
    }
    if (is_expired(*it->second)) {
      erase_node(it->second, EraseReason::kExpired);
      ++stats_expired_;
      ++stats_misses_;
      return std::nullopt;
    }
    uint64_t last = it->second->last_promote_ms.load(std::memory_order_relaxed);
    if (now >= last && (now - last) > 1000) {
      cache_list_.splice(cache_list_.begin(), cache_list_, it->second);
      it->second->last_promote_ms.store(now, std::memory_order_relaxed);
    }
    ++stats_hits_;
    last_hit_time_ms_.store(now, std::memory_order_relaxed);
    return it->second->value;
  }
}

template <typename K, typename V, bool ThreadSafe>
void LruCache<K, V, ThreadSafe>::put(const K &key, const V &value, int64_t ttl_ms) {
  std::lock_guard<MutexType> lock(mutex_);

  if (capacity_ == 0) {
    return;
  }

  int64_t expiry_time = 0;
  if (ttl_ms > 0) {
    expiry_time = current_time_ms() + ttl_ms;
  }

  auto it = map_.find(key);
  if (it != map_.end()) {
    it->second->value = value;
    it->second->expiry_time_ms = expiry_time;
    cache_list_.splice(cache_list_.begin(), cache_list_, it->second);
    ++stats_puts_;
    update_peak_size();
    return;
  }

  if (map_.size() >= capacity_) {
    auto last = cache_list_.end();
    --last;
    cache_list_.push_front(Node(key, value, expiry_time));
    try {
      map_[key] = cache_list_.begin();
      erase_node(last, EraseReason::kEvicted);
      ++stats_evictions_;
    } catch (...) {
      cache_list_.pop_front();
      throw;
    }
  } else {
    cache_list_.push_front(Node(key, value, expiry_time));
    try {
      map_[key] = cache_list_.begin();
    } catch (...) {
      cache_list_.pop_front();
      throw;
    }
  }

  ++stats_puts_;
  update_peak_size();
}

template <typename K, typename V, bool ThreadSafe>
bool LruCache<K, V, ThreadSafe>::remove(const K &key) {
  std::lock_guard<MutexType> lock(mutex_);

  auto it = map_.find(key);
  if (it == map_.end()) {
    return false;
  }

  erase_node(it->second, EraseReason::kExplicit);
  ++stats_removes_;
  return true;
}

template <typename K, typename V, bool ThreadSafe>
bool LruCache<K, V, ThreadSafe>::contains(const K &key) const {
  std::lock_guard<MutexType> lock(mutex_);
  auto it = map_.find(key);
  if (it == map_.end()) {
    return false;
  }
  return !is_expired(*it->second);
}

template <typename K, typename V, bool ThreadSafe>
std::optional<size_t> LruCache<K, V, ThreadSafe>::value_size(const K &key) const {
  std::lock_guard<MutexType> lock(mutex_);
  auto it = map_.find(key);
  if (it == map_.end() || is_expired(*it->second)) {
    return std::nullopt;
  }
  return it->second->value.size();
}

template <typename K, typename V, bool ThreadSafe>
bool LruCache<K, V, ThreadSafe>::equals(const K &key, const V &expected) const {
  std::lock_guard<MutexType> lock(mutex_);
  auto it = map_.find(key);
  if (it == map_.end() || is_expired(*it->second)) {
    return false;
  }
  return it->second->value == expected;
}

template <typename K, typename V, bool ThreadSafe>
size_t LruCache<K, V, ThreadSafe>::size() const {
  std::lock_guard<MutexType> lock(mutex_);
  return map_.size();
}

template <typename K, typename V, bool ThreadSafe>
CacheStats LruCache<K, V, ThreadSafe>::getStats() const {
  std::lock_guard<MutexType> lock(mutex_);
  CacheStats stats;
  stats.hits = stats_hits_.load(std::memory_order_relaxed);
  stats.misses = stats_misses_.load(std::memory_order_relaxed);
  stats.expired = stats_expired_.load(std::memory_order_relaxed);
  stats.evictions = stats_evictions_.load(std::memory_order_relaxed);
  stats.puts = stats_puts_.load(std::memory_order_relaxed);
  stats.removes = stats_removes_.load(std::memory_order_relaxed);
  stats.current_size = map_.size();
  stats.capacity = capacity_;
  stats.start_time_ms = start_time_ms_;
  stats.last_access_time_ms = last_access_time_ms_.load(std::memory_order_relaxed);
  stats.last_hit_time_ms = last_hit_time_ms_.load(std::memory_order_relaxed);
  stats.last_miss_time_ms = last_miss_time_ms_.load(std::memory_order_relaxed);
  stats.peak_size = peak_size_.load(std::memory_order_relaxed);
  return stats;
}

template <typename K, typename V, bool ThreadSafe>
void LruCache<K, V, ThreadSafe>::resetStats() {
  std::lock_guard<MutexType> lock(mutex_);
  stats_hits_.store(0, std::memory_order_relaxed);
  stats_misses_.store(0, std::memory_order_relaxed);
  stats_expired_.store(0, std::memory_order_relaxed);
  stats_evictions_.store(0, std::memory_order_relaxed);
  stats_puts_.store(0, std::memory_order_relaxed);
  stats_removes_.store(0, std::memory_order_relaxed);
  start_time_ms_ = static_cast<uint64_t>(current_time_ms());
  last_access_time_ms_.store(0, std::memory_order_relaxed);
  last_hit_time_ms_.store(0, std::memory_order_relaxed);
  last_miss_time_ms_.store(0, std::memory_order_relaxed);
  peak_size_.store(0, std::memory_order_relaxed);
}

template <typename K, typename V, bool ThreadSafe>
void LruCache<K, V, ThreadSafe>::update_peak_size() const {
  size_t current = map_.size();
  size_t peak = peak_size_.load(std::memory_order_relaxed);
  while (current > peak) {
    if (peak_size_.compare_exchange_weak(peak, current, std::memory_order_relaxed)) {
      break;
    }
  }
}

template <typename K, typename V, bool ThreadSafe>
void LruCache<K, V, ThreadSafe>::clear() {
  std::lock_guard<MutexType> lock(mutex_);
  cache_list_.clear();
  map_.clear();
  expiration_cursor_ = cache_list_.end();
}

template <typename K, typename V, bool ThreadSafe>
typename LruCache<K, V, ThreadSafe>::ListIterator LruCache<K, V, ThreadSafe>::erase_node(
    ListIterator it, EraseReason reason) {
  if (on_erase_) {
    // read-only: the node is still linked here
    on_erase_(it->key, reason);
  }
  auto next = std::next(it);
  if (expiration_cursor_ == it) {
    expiration_cursor_ = next;
  }
  map_.erase(it->key);
  auto erased_next = cache_list_.erase(it);
  if (cache_list_.empty()) {
    expiration_cursor_ = cache_list_.end();
  } else if (expiration_cursor_ == cache_list_.end()) {
    expiration_cursor_ = cache_list_.begin();
  }
  return erased_next;
}

template <typename K, typename V, bool ThreadSafe>
size_t LruCache<K, V, ThreadSafe>::cleanup_expired_keys() {
  std::lock_guard<MutexType> lock(mutex_);
  size_t removed_count = 0;
  auto it = cache_list_.begin();
  while (it != cache_list_.end()) {
    if (is_expired(*it)) {
      it = erase_node(it, EraseReason::kExpired);
      ++removed_count;
      ++stats_expired_;
    } else {
      ++it;
    }
  }
  return removed_count;
}

template <typename K, typename V, bool ThreadSafe>
std::vector<K> LruCache<K, V, ThreadSafe>::sample_keys(size_t sample_size,
                                                       std::mt19937 &rng) {
  std::lock_guard<MutexType> lock(mutex_);

  if (sample_size == 0 || cache_list_.empty()) {
    return {};
  }

  if (expiration_cursor_ == cache_list_.end()) {
    expiration_cursor_ = cache_list_.begin();
  }

  std::vector<K> keys;
  keys.reserve(std::min(sample_size, cache_list_.size()));

  const size_t scan_budget = std::min(cache_list_.size(), sample_size * 4);
  size_t scanned = 0;
  auto it = expiration_cursor_;

  while (scanned < scan_budget && keys.size() < sample_size) {
    keys.push_back(it->key);
    ++it;
    if (it == cache_list_.end()) {
      it = cache_list_.begin();
    }
    ++scanned;
  }

  expiration_cursor_ = it;
  std::shuffle(keys.begin(), keys.end(), rng);
  return keys;
}

template <typename K, typename V, bool ThreadSafe>
size_t LruCache<K, V, ThreadSafe>::expire_keys(const std::vector<K> &keys) {
  std::lock_guard<MutexType> lock(mutex_);

  size_t removed_count = 0;
  for (const auto &key : keys) {
    auto it = map_.find(key);
    if (it == map_.end()) {
      continue;
    }

    auto node_it = it->second;
    if (!is_expired(*node_it)) {
      continue;
    }

    erase_node(node_it, EraseReason::kExpired);
    ++removed_count;
    ++stats_expired_;
  }

  return removed_count;
}

template <typename K, typename V, bool ThreadSafe>
void LruCache<K, V, ThreadSafe>::cleanup_thread_main() {
  constexpr size_t kBackgroundSampleSize = 20;
  std::mt19937 rng(std::random_device {}());

  while (true) {
    {
      std::unique_lock<std::mutex> lock(cleanup_control_mutex_);
      const auto interval = std::chrono::milliseconds(cleanup_interval_ms_);
      cleanup_cv_.wait_for(lock, interval, [this]() { return !cleanup_running_; });
      if (!cleanup_running_) {
        break;
      }
    }

    auto keys = sample_keys(kBackgroundSampleSize, rng);
    expire_keys(keys);
  }
}

template <typename K, typename V, bool ThreadSafe>
void LruCache<K, V, ThreadSafe>::start_cleanup_thread(int64_t cleanup_interval_ms) {
  std::thread stale_thread;

  {
    std::lock_guard<std::mutex> lock(cleanup_control_mutex_);

    if (cleanup_running_ || cleanup_stopping_) {
      return;
    }

    if (cleanup_thread_.joinable()) {
      cleanup_stopping_ = true;
      stale_thread = std::move(cleanup_thread_);
    } else {
      cleanup_interval_ms_ = cleanup_interval_ms;
      cleanup_running_ = true;
      cleanup_thread_ = std::thread([this]() { this->cleanup_thread_main(); });
      return;
    }
  }

  if (stale_thread.joinable()) {
    if (stale_thread.get_id() == std::this_thread::get_id()) {
      stale_thread.detach();
    } else {
      stale_thread.join();
    }
  }

  {
    std::lock_guard<std::mutex> lock(cleanup_control_mutex_);
    cleanup_stopping_ = false;
    cleanup_interval_ms_ = cleanup_interval_ms;
    cleanup_running_ = true;
    cleanup_thread_ = std::thread([this]() { this->cleanup_thread_main(); });
  }
}

template <typename K, typename V, bool ThreadSafe>
void LruCache<K, V, ThreadSafe>::stop_cleanup_thread() {
  std::thread thread_to_join;

  {
    std::lock_guard<std::mutex> lock(cleanup_control_mutex_);
    if (cleanup_stopping_) {
      return;
    }
    if (!cleanup_running_ && !cleanup_thread_.joinable()) {
      return;
    }

    cleanup_running_ = false;
    cleanup_stopping_ = true;
    if (cleanup_thread_.joinable()) {
      thread_to_join = std::move(cleanup_thread_);
    }
  }

  cleanup_cv_.notify_all();

  if (thread_to_join.joinable()) {
    if (thread_to_join.get_id() == std::this_thread::get_id()) {
      thread_to_join.detach();
    } else {
      thread_to_join.join();
    }
  }

  {
    std::lock_guard<std::mutex> lock(cleanup_control_mutex_);
    cleanup_stopping_ = false;
  }
}

template <typename K, typename V, bool ThreadSafe>
std::map<K, V> LruCache<K, V, ThreadSafe>::get_all() const {
  std::lock_guard<MutexType> lock(mutex_);
  std::map<K, V> result;
  for (const auto &node : cache_list_) {
    if (!is_expired(node)) {
      result[node.key] = node.value;
    }
  }
  return result;
}

template <typename K, typename V, bool ThreadSafe>
std::vector<std::pair<K, std::pair<V, int64_t>>>
LruCache<K, V, ThreadSafe>::snapshot_records() const {
  std::lock_guard<MutexType> lock(mutex_);
  std::vector<std::pair<K, std::pair<V, int64_t>>> out;
  out.reserve(map_.size()); // one allocation instead of one map node per entry
  const int64_t now = current_time_ms(); // one clock read for the whole shard
  for (const auto &node : cache_list_) {
    if (node.expiry_time_ms != 0 && now > node.expiry_time_ms) {
      continue;
    }
    out.emplace_back(node.key, std::make_pair(node.value, node.expiry_time_ms));
  }
  return out;
}

} // namespace db
} // namespace minkv
