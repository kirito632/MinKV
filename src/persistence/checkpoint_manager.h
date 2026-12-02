#pragma once

#include <fcntl.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cctype>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "../core/sharded_cache.h"
#include "wal.h"

namespace minkv {
namespace db {

/**
 * @brief 工业级Checkpoint管理器 (MVP版本)
 *
 * [核心设计理念] Facade模式 + LSM-Tree思想
 * 统一调度内存快照与WAL日志截断，解决日志无限增长问题。
 *
 * [技术亮点]
 * - 双重触发策略：时间维度 + 容量维度的自适应触发
 * - LSN原子性保证：快照头部记录WAL位置，确保一致性恢复
 * - 版本轮替机制：自动清理过期快照，防止磁盘空间爆炸
 * - 阻塞式MVP设计：优先保证数据一致性，适合快速落地
 *
 * [工作流程]
 * 1. 智能触发检查 (双重条件)
 * 2. 导出内存数据 (export_all_data)
 * 3. 写入快照文件 (带LSN标记)
 * 4. 按 snapshot_lsn 清理已覆盖的旧 WAL 文件 (cleanup_wal_up_to)
 * 5. 版本轮替清理 (cleanup_old_snapshots)
 *
 * [面试亮点]
 * - "实现了基于时间与容量双维度的自适应Checkpoint触发策略"
 * - "采用Facade设计模式封装底层存储细节，提供原子性接口"
 * - "通过LSN机制解决WAL截断失败的一致性问题"
 */
template <typename K, typename V>
class SimpleCheckpointManager {
public:
  /**
   * @brief Checkpoint配置结构体
   *
   * 包含所有可调参数，支持不同场景的优化配置。
   */
  struct CheckpointConfig {
    std::string data_dir = "data"; // 数据目录

    // 双重触发策略配置
    size_t wal_size_threshold = 64 * 1024 * 1024; // WAL大小阈值 (64MB)
    std::chrono::minutes time_threshold {60};     // 时间阈值 (1小时兜底)

    // 检查和清理配置
    std::chrono::minutes check_interval {10}; // 检查间隔 (10分钟)
    bool auto_cleanup = true;                 // 自动清理旧文件
    int keep_snapshot_count = 3;              // 保留快照数量

    // 性能调优配置
    bool enable_compression = false;            // 快照压缩 (暂未实现)
    size_t write_buffer_size = 4 * 1024 * 1024; // 写入缓冲区 (4MB)
  };

  /**
   * @brief 构造函数
   *
   * @param cache 分片缓存实例
   * @param config checkpoint配置
   */
  explicit SimpleCheckpointManager(ShardedCache<K, V> *cache,
                                   const CheckpointConfig &config = CheckpointConfig {});

  /**
   * @brief 析构函数，确保资源正确释放
   */
  ~SimpleCheckpointManager();

  // 禁止拷贝和赋值
  SimpleCheckpointManager(const SimpleCheckpointManager &) = delete;
  SimpleCheckpointManager &operator=(const SimpleCheckpointManager &) = delete;

  /**
   * @brief 立即执行checkpoint (阻塞版)
   *
   * 这是 MVP 版本，会短暂阻塞所有写操作。
   * 适合快速落地和功能验证，在数据量未达到 GB 级别时完全可接受。
   *
   * 执行流程：
   * 1. 导出内存数据 (获取所有分片锁)
   * 2. 写入快照文件 (带LSN标记)
   * 3. 原子性WAL截断 (开始新日志周期)
   * 4. 更新统计信息
   * 5. 清理旧快照 (可选)
   *
   * @return 是否成功
   */
  bool checkpoint_now();

  /**
   * @brief 智能触发检查 (双重策略)
   *
   * 实现基于时间与容量双维度的自适应触发策略：
   * - 规则A：每1小时触发一次 (兜底策略，防止长时间无checkpoint)
   * - 规则B：WAL大小超过64MB触发 (防止WAL文件暴涨)
   *
   * @return 是否需要checkpoint
   */
  bool should_checkpoint() const;

  /**
   * @brief 启动后台检查线程
   *
   * 定期检查是否需要执行checkpoint，实现自动化管理。
   * 重复调用安全，后台线程已运行时直接返回。
   */
  void start_background_checker();

  /**
   * @brief 停止后台检查线程
   *
   * 重复调用安全。
   */
  void stop_background_checker();

  /**
   * @brief 从磁盘恢复数据 (LSN一致性保证)
   *
   * 恢复流程：
   * 1. 查找最新的快照文件
   * 2. 读取快照头部，获取LSN信息
   * 3. 加载快照数据到内存
   * 4. 从LSN位置开始重放WAL日志
   *
   * 通过 LSN 机制确保即使 WAL 截断失败也能正确恢复
   *
   * @return 是否成功
   */
  bool recover_from_disk();

  /**
   * @brief Checkpoint统计信息
   *
   * 用于监控和性能分析，体现运维意识。
   */
  struct CheckpointStats {
    int64_t last_checkpoint_time = 0;   // 上次checkpoint时间戳
    size_t last_checkpoint_records = 0; // 上次checkpoint记录数
    size_t total_checkpoints = 0;       // 总checkpoint次数
    size_t current_wal_size = 0;        // 当前WAL大小
    std::string last_snapshot_file;     // 最新快照文件路径

    // 性能统计
    std::chrono::milliseconds avg_checkpoint_duration {0}; // 平均耗时
    double compression_ratio = 1.0;                        // 压缩比例 (未来扩展)
    size_t total_disk_saved = 0;                           // 累计节省磁盘空间
  };

  /**
   * @brief 获取checkpoint统计信息
   */
  CheckpointStats get_stats() const;

  /**
   * @brief 清理旧的快照文件 (版本轮替)
   *
   * 保留最新的N个快照，删除其余的，防止磁盘空间无限增长。
   * 体现了对生产环境运维的考虑。
   */
  void cleanup_old_snapshots();

private:
  ShardedCache<K, V> *cache_;
  CheckpointConfig config_;

  // 后台检查线程
  std::atomic<bool> background_running_ {false};
  std::thread background_thread_;
  std::mutex background_lifecycle_mutex_;
  std::condition_variable bg_cv_;
  std::mutex bg_cv_mutex_;

  // 统计信息 (线程安全)
  mutable std::mutex stats_mutex_;
  CheckpointStats stats_;

  // 快照文件格式定义
  struct SnapshotHeader {
    char magic[4] = {'M', 'K', 'V', 'S'}; // MinKV Snapshot 标识
    uint32_t version = 1;                 // 文件格式版本
    uint32_t record_count = 0;            // 记录总数
    uint64_t wal_lsn = 0;                 // WAL 日志序列号
    uint64_t timestamp = 0;               // 创建时间戳
    uint32_t checksum = 0;                // 头部校验和
    char reserved[32] = {0};              // 预留字段
  };

  // 辅助函数
  std::string get_snapshot_path(uint64_t lsn) const;
  std::string get_snapshots_dir() const;
  /// 快照记录：值 + 绝对过期时间（0 = 永不过期）
  using SnapshotRecord = typename ShardedCache<K, V>::SnapshotRecord;

  bool write_snapshot_file(const std::string &filepath,
                           const std::vector<std::pair<K, SnapshotRecord>> &data,
                           uint64_t wal_lsn);
  bool read_snapshot_file(const std::string &filepath,
                          std::map<K, SnapshotRecord> &data,
                          uint64_t &wal_lsn);
  std::vector<std::string> list_snapshot_files() const;
  std::string find_latest_snapshot() const;
  std::optional<uint64_t> parse_snapshot_lsn(const std::string &filename) const;
  uint32_t calculate_checksum(const SnapshotHeader &header) const;
  void background_checker_loop();
  static int64_t current_time_ms();
};

// ============ 模板实现 ============

template <typename K, typename V>
SimpleCheckpointManager<K, V>::SimpleCheckpointManager(ShardedCache<K, V> *cache,
                                                       const CheckpointConfig &config)
    : cache_(cache), config_(config) {
  // 创建数据目录结构
  std::filesystem::create_directories(config_.data_dir);
  std::filesystem::create_directories(get_snapshots_dir());

  // 初始化统计信息
  stats_.last_checkpoint_time = current_time_ms();

  std::cout << "[CheckpointManager] Initialized with config:" << std::endl;
  std::cout << "  - Data dir: " << config_.data_dir << std::endl;
  std::cout << "  - WAL threshold: " << config_.wal_size_threshold / (1024 * 1024) << "MB"
            << std::endl;
  std::cout << "  - Time threshold: " << config_.time_threshold.count() << " minutes"
            << std::endl;
  std::cout << "  - Keep snapshots: " << config_.keep_snapshot_count << std::endl;
}

template <typename K, typename V>
SimpleCheckpointManager<K, V>::~SimpleCheckpointManager() {
  stop_background_checker();
}

template <typename K, typename V>
bool SimpleCheckpointManager<K, V>::checkpoint_now() {
  auto start_time = std::chrono::high_resolution_clock::now();

  std::cout << "[Checkpoint] Starting WAL-rotate checkpoint..." << std::endl;

  try {
    auto cut = cache_->capture_checkpoint_cut();
    std::string snapshot_file = get_snapshot_path(cut.snapshot_lsn);

    if (!write_snapshot_file(snapshot_file, cut.records, cut.snapshot_lsn)) {
      std::cerr << "[Checkpoint] Failed to write snapshot file: " << snapshot_file
                << std::endl;
      return false;
    }

    cache_->cleanup_wal_up_to(cut.snapshot_lsn);

    {
      std::lock_guard<std::mutex> lock(stats_mutex_);
      stats_.last_checkpoint_time = current_time_ms();
      stats_.last_checkpoint_records = cut.records.size();
      stats_.total_checkpoints++;
      stats_.last_snapshot_file = snapshot_file;

      auto end_time = std::chrono::high_resolution_clock::now();
      auto duration =
          std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

      if (stats_.total_checkpoints > 0) {
        auto total_duration =
            stats_.avg_checkpoint_duration.count() * (stats_.total_checkpoints - 1) +
            duration.count();
        stats_.avg_checkpoint_duration =
            std::chrono::milliseconds(total_duration / stats_.total_checkpoints);
      } else {
        stats_.avg_checkpoint_duration = duration;
      }
    }

    if (config_.auto_cleanup) {
      cleanup_old_snapshots();
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

    std::cout << "[Checkpoint] Completed successfully in " << duration.count() << "ms"
              << ", snapshot_lsn=" << cut.snapshot_lsn << std::endl;
    return true;

  } catch (const std::exception &e) {
    std::cerr << "[Checkpoint] Exception: " << e.what() << std::endl;
    return false;
  }
}

template <typename K, typename V>
bool SimpleCheckpointManager<K, V>::should_checkpoint() const {
  // 双重触发策略：时间维度 + 容量维度

  // 获取当前时间和WAL大小
  int64_t current_time = current_time_ms();
  int64_t last_checkpoint_time = 0;

  {
    std::lock_guard<std::mutex> lock(stats_mutex_);
    last_checkpoint_time = stats_.last_checkpoint_time;
  }

  // 计算距离上次checkpoint的时间
  auto elapsed_minutes =
      std::chrono::minutes((current_time - last_checkpoint_time) / (1000 * 60));

  // 规则A：时间阈值触发 (兜底策略)
  if (elapsed_minutes >= config_.time_threshold) {
    std::cout << "[CheckpointTrigger] Time threshold reached: " << elapsed_minutes.count()
              << " >= " << config_.time_threshold.count() << " minutes" << std::endl;
    return true;
  }

  // 规则B：WAL大小阈值触发 (防止WAL暴涨)
  size_t wal_size = cache_->get_wal_size();

  if (wal_size >= config_.wal_size_threshold) {
    std::cout << "[CheckpointTrigger] WAL size threshold reached: "
              << wal_size / (1024 * 1024)
              << "MB >= " << config_.wal_size_threshold / (1024 * 1024) << "MB"
              << std::endl;
    return true;
  }

  return false;
}

template <typename K, typename V>
void SimpleCheckpointManager<K, V>::start_background_checker() {
  std::lock_guard<std::mutex> lifecycle_lock(background_lifecycle_mutex_);

  if (background_running_.load(std::memory_order_acquire)) {
    return; // 已经在运行
  }

  if (background_thread_.joinable()) {
    background_thread_.join();
  }

  background_running_.store(true, std::memory_order_release);
  try {
    background_thread_ =
        std::thread(&SimpleCheckpointManager::background_checker_loop, this);
  } catch (...) {
    background_running_.store(false, std::memory_order_release);
    throw;
  }

  std::cout << "[CheckpointManager] Background checker started (interval: "
            << config_.check_interval.count() << " minutes)" << std::endl;
}

template <typename K, typename V>
void SimpleCheckpointManager<K, V>::stop_background_checker() {
  std::lock_guard<std::mutex> lifecycle_lock(background_lifecycle_mutex_);

  bool was_running = background_running_.exchange(false, std::memory_order_acq_rel);
  if (!was_running && !background_thread_.joinable()) {
    return;
  }

  bg_cv_.notify_all();

  if (background_thread_.joinable()) {
    background_thread_.join();
  }

  std::cout << "[CheckpointManager] Background checker stopped" << std::endl;
}

template <typename K, typename V>
void SimpleCheckpointManager<K, V>::background_checker_loop() {
  while (true) {
    std::unique_lock<std::mutex> lock(bg_cv_mutex_);
    bg_cv_.wait_for(
        lock, config_.check_interval, [this] { return !background_running_.load(); });

    if (!background_running_.load()) {
      break;
    }
    lock.unlock();

    if (should_checkpoint()) {
      std::cout << "[BackgroundChecker] Triggering automatic checkpoint..." << std::endl;

      if (checkpoint_now()) {
        std::cout << "[BackgroundChecker] Automatic checkpoint completed successfully"
                  << std::endl;
      } else {
        std::cerr << "[BackgroundChecker] Automatic checkpoint failed" << std::endl;
      }
    }
  }
}

template <typename K, typename V>
bool SimpleCheckpointManager<K, V>::recover_from_disk() {
  std::cout << "[Recovery] Starting recovery from disk..." << std::endl;

  try {
    // 1. 查找最新快照，读取数据和 snapshot_lsn
    std::string latest_snapshot = find_latest_snapshot();
    std::map<K, SnapshotRecord> snapshot_data;
    uint64_t snapshot_lsn = 0;

    if (latest_snapshot.empty()) {
      std::cout << "[Recovery] No snapshot found, replaying full WAL from lsn=0"
                << std::endl;
    } else {
      if (!read_snapshot_file(latest_snapshot, snapshot_data, snapshot_lsn)) {
        std::cerr << "[Recovery] Failed to read snapshot: " << latest_snapshot
                  << std::endl;
        return false;
      }
      std::cout << "[Recovery] Loaded " << snapshot_data.size()
                << " records from snapshot, lsn=" << snapshot_lsn << std::endl;

      // 2. 将快照数据写入 cache（不触发 WAL，直接写分片）
      //    TTL 一并恢复：停机期间已过期的条目由 put_for_recovery 丢弃。
      for (const auto &[key, record] : snapshot_data) {
        cache_->put_for_recovery(key, record.value, record.expire_at_ms);
      }
    }

    // 3. 重放 snapshot_lsn 之后的 WAL 条目
    auto entries = cache_->read_wal_after_lsn(snapshot_lsn);

    // 文件顺序 != LSN 顺序：next_lsn() 是原子自增，而 WAL 入队在那之后才拿组
    // 提交的锁，所以两个写线程可能拿到 5 和 6、却按 6,5 落盘。按文件顺序重放
    // 会让 DELETE 被它本该覆盖的 PUT 抢先，删掉的 key 又活过来。LSN 是提交顺序，
    // 重放必须按它排序。
    std::stable_sort(entries.begin(),
                     entries.end(),
                     [](const db::LogEntry &lhs, const db::LogEntry &rhs) {
                       return lhs.lsn < rhs.lsn;
                     });

    std::cout << "[Recovery] Replaying " << entries.size()
              << " WAL entries after lsn=" << snapshot_lsn << std::endl;

    uint64_t max_lsn = snapshot_lsn;
    size_t recovered = 0, errors = 0;

    for (const auto &entry : entries) {
      try {
        if (entry.op == db::LogEntry::PUT) {
          K key = Serializer<K>::deserialize(entry.key);
          V value = Serializer<V>::deserialize(entry.value);
          cache_->put_for_recovery(key, value, entry.expire_at_ms);
          recovered++;
        } else if (entry.op == db::LogEntry::DELETE) {
          K key = Serializer<K>::deserialize(entry.key);
          cache_->remove_for_recovery(key);
          recovered++;
        } else if (entry.op == db::LogEntry::CLEAR) {
          // 逻辑清空：丢弃此前从快照和更早 WAL 恢复出来的全部内容。
          cache_->clear_for_recovery();
          recovered++;
        }
        if (entry.lsn > max_lsn)
          max_lsn = entry.lsn;
      } catch (const std::exception &e) {
        errors++;
        std::cerr << "[Recovery] Failed to replay entry lsn=" << entry.lsn << ": "
                  << e.what() << std::endl;
      }
    }

    // 4. 恢复 global_lsn_，避免新写入与已恢复的 LSN 冲突
    cache_->reset_lsn(max_lsn + 1);

    std::cout << "[Recovery] Completed: " << recovered << " entries replayed, " << errors
              << " errors, next_lsn=" << (max_lsn + 1) << std::endl;
    std::cout << "[Recovery] Final cache size: " << cache_->size() << " records"
              << std::endl;

    return true;

  } catch (const std::exception &e) {
    std::cerr << "[Recovery] Exception: " << e.what() << std::endl;
    return false;
  }
}

template <typename K, typename V>
typename SimpleCheckpointManager<K, V>::CheckpointStats
SimpleCheckpointManager<K, V>::get_stats() const {
  std::lock_guard<std::mutex> lock(stats_mutex_);

  // 更新当前WAL大小
  CheckpointStats current_stats = stats_;
  current_stats.current_wal_size = cache_->get_wal_size();

  return current_stats;
}

template <typename K, typename V>
void SimpleCheckpointManager<K, V>::cleanup_old_snapshots() {
  try {
    auto snapshot_files = list_snapshot_files();
    const size_t keep_count = config_.keep_snapshot_count > 0
                                ? static_cast<size_t>(config_.keep_snapshot_count)
                                : 0;

    if (snapshot_files.size() <= keep_count) {
      return; // 不需要清理
    }

    // 按文件名中的数字 LSN 排序，兼容旧的非补零文件名 snapshot_9.bin。
    std::sort(snapshot_files.begin(),
              snapshot_files.end(),
              [this](const auto &lhs, const auto &rhs) {
                return parse_snapshot_lsn(lhs).value_or(0) >
                       parse_snapshot_lsn(rhs).value_or(0);
              });

    size_t deleted_count = 0;
    size_t total_saved_bytes = 0;

    // 删除多余的快照文件
    for (size_t i = keep_count; i < snapshot_files.size(); ++i) {
      std::string file_path = get_snapshots_dir() + "/" + snapshot_files[i];

      // 获取文件大小
      try {
        auto file_size = std::filesystem::file_size(file_path);
        total_saved_bytes += file_size;
      } catch (...) {
        // 忽略文件大小获取失败
      }

      if (std::filesystem::remove(file_path)) {
        std::cout << "[Cleanup] Removed old snapshot: " << snapshot_files[i] << std::endl;
        deleted_count++;
      }
    }

    if (deleted_count > 0) {
      std::cout << "[Cleanup] Cleaned up " << deleted_count << " old snapshots, "
                << "saved " << total_saved_bytes / (1024 * 1024) << "MB disk space"
                << std::endl;

      // 更新统计信息
      std::lock_guard<std::mutex> lock(stats_mutex_);
      stats_.total_disk_saved += total_saved_bytes;
    }

  } catch (const std::exception &e) {
    std::cerr << "[Cleanup] Exception during cleanup: " << e.what() << std::endl;
  }
}

// ============ 私有辅助函数实现 ============

template <typename K, typename V>
std::string SimpleCheckpointManager<K, V>::get_snapshot_path(uint64_t lsn) const {
  // 用 LSN 命名，单调递增，不受时钟回拨影响。固定宽度便于人工查看。
  std::ostringstream filename;
  filename << "snapshot_" << std::setw(20) << std::setfill('0') << lsn << ".bin";
  return get_snapshots_dir() + "/" + filename.str();
}

template <typename K, typename V>
std::string SimpleCheckpointManager<K, V>::get_snapshots_dir() const {
  return config_.data_dir + "/snapshots";
}

template <typename K, typename V>
bool SimpleCheckpointManager<K, V>::write_snapshot_file(
    const std::string &filepath,
    const std::vector<std::pair<K, typename SimpleCheckpointManager<K, V>::SnapshotRecord>>
        &data,
    uint64_t wal_lsn) {
  // 先写临时文件，写完后 rename() 到正式路径。
  // rename() 在 Linux 上是原子操作（POSIX 保证），确保即使写入过程中宕机，
  // 也不会产生损坏的快照文件：要么旧快照完整保留，要么新快照完整替换。
  const std::string tmp_filepath = filepath + ".tmp";

  // 清理可能残留的上次失败的临时文件
  std::filesystem::remove(tmp_filepath);

  // 使用 raw fd + writev 替代 ofstream，减少系统调用次数
  int fd = ::open(tmp_filepath.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  if (fd < 0) {
    std::cerr << "[Snapshot] Failed to create tmp file: " << tmp_filepath
              << ", error: " << std::strerror(errno) << std::endl;
    return false;
  }

  auto close_fd = [&]() {
    if (fd >= 0) {
      ::close(fd);
      fd = -1;
    }
  };

  try {
    // 准备快照头部
    SnapshotHeader header;
    header.version = 2; // v2 起每条记录带绝对过期时间
    header.record_count = static_cast<uint32_t>(data.size());
    header.wal_lsn = wal_lsn;
    header.timestamp = static_cast<uint64_t>(current_time_ms());
    header.checksum = calculate_checksum(header);

    // 写入头部（单次系统调用）
    struct iovec header_iov;
    header_iov.iov_base = &header;
    header_iov.iov_len = sizeof(header);
    if (::writev(fd, &header_iov, 1) != static_cast<ssize_t>(sizeof(header))) {
      std::cerr << "[Snapshot] Failed to write header" << std::endl;
      close_fd();
      std::filesystem::remove(tmp_filepath);
      return false;
    }

    std::cout << "[Snapshot] Writing " << data.size() << " records with LSN " << wal_lsn
              << std::endl;

    // 每个 KV 对用 5 个 iovec 片段一次写入
    // iov[0]: key_len(4B), iov[1]: key, iov[2]: value_len(4B), iov[3]: value,
    // iov[4]: expire_at(8B)
    struct iovec iov[5];
    size_t written_count = 0;
    for (const auto &[key, record] : data) {
      std::string key_str = minkv::serialize(key);
      std::string value_str = minkv::serialize(record.value);
      int64_t expire_at_ms = record.expire_at_ms;

      uint32_t key_len = static_cast<uint32_t>(key_str.size());
      uint32_t value_len = static_cast<uint32_t>(value_str.size());

      iov[0].iov_base = &key_len;
      iov[0].iov_len = sizeof(key_len);
      iov[1].iov_base = const_cast<char *>(key_str.data());
      iov[1].iov_len = key_len;
      iov[2].iov_base = &value_len;
      iov[2].iov_len = sizeof(value_len);
      iov[3].iov_base = const_cast<char *>(value_str.data());
      iov[3].iov_len = value_len;
      iov[4].iov_base = &expire_at_ms;
      iov[4].iov_len = sizeof(expire_at_ms);

      // 一次 writev 写入 5 个片段
      ssize_t total = key_len + value_len + sizeof(key_len) + sizeof(value_len) +
                      sizeof(expire_at_ms);
      if (::writev(fd, iov, 5) != total) {
        std::cerr << "[Snapshot] writev failed at record " << written_count << std::endl;
        close_fd();
        std::filesystem::remove(tmp_filepath);
        return false;
      }

      written_count++;
      if (written_count % 10000 == 0) {
        std::cout << "[Snapshot] Progress: " << written_count << "/" << data.size()
                  << " records" << std::endl;
      }
    }

    // fsync 确保数据落盘后再 rename
    if (::fsync(fd) != 0) {
      std::cerr << "[Snapshot] fsync failed, aborting atomic rename" << std::endl;
      close_fd();
      std::filesystem::remove(tmp_filepath);
      return false;
    }
    close_fd();

    // rename() 是原子操作
    std::filesystem::rename(tmp_filepath, filepath);

    std::cout << "[Snapshot] Atomically renamed tmp -> " << filepath << " ("
              << written_count << " records)" << std::endl;
    return true;

  } catch (const std::exception &e) {
    std::cerr << "[Snapshot] Write error: " << e.what() << std::endl;
    close_fd();
    std::filesystem::remove(tmp_filepath);
    return false;
  }
}

template <typename K, typename V>
bool SimpleCheckpointManager<K, V>::read_snapshot_file(
    const std::string &filepath,
    std::map<K, typename SimpleCheckpointManager<K, V>::SnapshotRecord> &data,
    uint64_t &wal_lsn) {
  // 使用 raw fd + preadv 替代 ifstream，减少系统调用
  int fd = ::open(filepath.c_str(), O_RDONLY);
  if (fd < 0) {
    std::cerr << "[Snapshot] Failed to open file: " << filepath
              << ", error: " << std::strerror(errno) << std::endl;
    return false;
  }

  auto close_fd = [&]() {
    if (fd >= 0) {
      ::close(fd);
      fd = -1;
    }
  };

  try {
    // 读取并验证头部
    SnapshotHeader header;
    struct iovec header_iov;
    header_iov.iov_base = &header;
    header_iov.iov_len = sizeof(header);
    if (::preadv(fd, &header_iov, 1, 0) != static_cast<ssize_t>(sizeof(header))) {
      std::cerr << "[Snapshot] Failed to read header" << std::endl;
      close_fd();
      return false;
    }

    // 验证魔数
    if (std::string(header.magic, 4) != "MKVS") {
      std::cerr << "[Snapshot] Invalid magic number" << std::endl;
      close_fd();
      return false;
    }

    // 验证版本（v1 无过期时间，v2 起每条记录带 8 字节绝对过期时间）
    if (header.version != 1 && header.version != 2) {
      std::cerr << "[Snapshot] Unsupported version: " << header.version << std::endl;
      close_fd();
      return false;
    }

    // 验证校验和
    uint32_t expected_checksum = header.checksum;
    header.checksum = 0;
    uint32_t actual_checksum = calculate_checksum(header);
    if (expected_checksum != actual_checksum) {
      std::cerr << "[Snapshot] Header checksum mismatch: expected " << expected_checksum
                << ", got " << actual_checksum << std::endl;
      close_fd();
      return false;
    }

    // 提取LSN信息
    wal_lsn = header.wal_lsn;

    std::cout << "[Snapshot] Reading " << header.record_count
              << " records, LSN: " << wal_lsn << std::endl;

    data.clear();

    off_t file_offset = sizeof(SnapshotHeader);

    for (uint32_t i = 0; i < header.record_count; ++i) {
      uint32_t key_len = 0;
      if (::pread(fd, &key_len, sizeof(key_len), file_offset) !=
          static_cast<ssize_t>(sizeof(key_len))) {
        std::cerr << "[Snapshot] Failed to read key length at record " << i << std::endl;
        close_fd();
        return false;
      }
      file_offset += sizeof(key_len);

      std::string key_str(key_len, '\0');
      if (key_len > 0 && ::pread(fd, key_str.data(), key_len, file_offset) !=
                             static_cast<ssize_t>(key_len)) {
        std::cerr << "[Snapshot] Failed to read key bytes at record " << i << std::endl;
        close_fd();
        return false;
      }
      file_offset += key_len;

      uint32_t value_len = 0;
      if (::pread(fd, &value_len, sizeof(value_len), file_offset) !=
          static_cast<ssize_t>(sizeof(value_len))) {
        std::cerr << "[Snapshot] Failed to read value length at record " << i
                  << std::endl;
        close_fd();
        return false;
      }
      file_offset += sizeof(value_len);

      std::string value_str(value_len, '\0');
      if (value_len > 0 && ::pread(fd, value_str.data(), value_len, file_offset) !=
                               static_cast<ssize_t>(value_len)) {
        std::cerr << "[Snapshot] Failed to read value bytes at record " << i << std::endl;
        close_fd();
        return false;
      }
      file_offset += value_len;

      int64_t expire_at_ms = 0;
      if (header.version >= 2) {
        if (::pread(fd, &expire_at_ms, sizeof(expire_at_ms), file_offset) !=
            static_cast<ssize_t>(sizeof(expire_at_ms))) {
          std::cerr << "[Snapshot] Failed to read expiry at record " << i << std::endl;
          close_fd();
          return false;
        }
        file_offset += static_cast<off_t>(sizeof(expire_at_ms));
      }

      // 转换为实际类型
      K key = minkv::deserialize<K>(key_str);
      SnapshotRecord record;
      record.value = minkv::deserialize<V>(value_str);
      record.expire_at_ms = expire_at_ms;
      data[key] = std::move(record);

      if ((i + 1) % 10000 == 0) {
        std::cout << "[Snapshot] Progress: " << (i + 1) << "/" << header.record_count
                  << " records" << std::endl;
      }
    }

    close_fd();
    std::cout << "[Snapshot] Successfully read " << data.size() << " records from "
              << filepath << std::endl;
    return true;

  } catch (const std::exception &e) {
    std::cerr << "[Snapshot] Read error: " << e.what() << std::endl;
    close_fd();
    return false;
  }
}

template <typename K, typename V>
uint32_t SimpleCheckpointManager<K, V>::calculate_checksum(
    const SnapshotHeader &header) const {
  // 简单的校验和计算：对头部字段进行异或
  uint32_t checksum = 0;
  checksum ^= header.version;
  checksum ^= header.record_count;
  checksum ^= static_cast<uint32_t>(header.wal_lsn);
  checksum ^= static_cast<uint32_t>(header.wal_lsn >> 32);
  checksum ^= static_cast<uint32_t>(header.timestamp);
  checksum ^= static_cast<uint32_t>(header.timestamp >> 32);

  // 对魔数也进行校验
  for (int i = 0; i < 4; ++i) {
    checksum ^= static_cast<uint32_t>(header.magic[i]) << (i * 8);
  }

  return checksum;
}

template <typename K, typename V>
std::vector<std::string> SimpleCheckpointManager<K, V>::list_snapshot_files() const {
  std::vector<std::string> files;

  try {
    std::string snapshots_dir = get_snapshots_dir();

    if (!std::filesystem::exists(snapshots_dir)) {
      return files;
    }

    for (const auto &entry : std::filesystem::directory_iterator(snapshots_dir)) {
      if (entry.is_regular_file()) {
        std::string filename = entry.path().filename().string();
        if (parse_snapshot_lsn(filename).has_value()) {
          files.push_back(filename);
        }
      }
    }
  } catch (const std::exception &e) {
    std::cerr << "[Snapshot] Error listing files: " << e.what() << std::endl;
  }

  return files;
}

template <typename K, typename V>
std::string SimpleCheckpointManager<K, V>::find_latest_snapshot() const {
  auto files = list_snapshot_files();
  if (files.empty()) {
    return "";
  }

  // 按文件名中的数字 LSN 选择最新快照，避免 snapshot_9.bin 排在
  // snapshot_10.bin 前面。
  std::sort(files.begin(), files.end(), [this](const auto &lhs, const auto &rhs) {
    return parse_snapshot_lsn(lhs).value_or(0) > parse_snapshot_lsn(rhs).value_or(0);
  });

  std::string latest_file = get_snapshots_dir() + "/" + files[0];
  std::cout << "[Recovery] Found latest snapshot: " << files[0] << std::endl;

  return latest_file;
}

template <typename K, typename V>
std::optional<uint64_t> SimpleCheckpointManager<K, V>::parse_snapshot_lsn(
    const std::string &filename) const {
  constexpr std::string_view prefix = "snapshot_";
  constexpr std::string_view suffix = ".bin";

  if (filename.size() <= prefix.size() + suffix.size() ||
      filename.rfind(prefix, 0) != 0 ||
      filename.compare(filename.size() - suffix.size(), suffix.size(), suffix) != 0) {
    return std::nullopt;
  }

  const size_t number_begin = prefix.size();
  const size_t number_len = filename.size() - prefix.size() - suffix.size();
  const std::string number = filename.substr(number_begin, number_len);
  if (number.empty() || !std::all_of(number.begin(), number.end(), [](unsigned char ch) {
        return std::isdigit(ch) != 0;
      })) {
    return std::nullopt;
  }

  try {
    size_t parsed = 0;
    uint64_t lsn = std::stoull(number, &parsed, 10);
    if (parsed != number.size()) {
      return std::nullopt;
    }
    return lsn;
  } catch (...) {
    return std::nullopt;
  }
}

template <typename K, typename V>
int64_t SimpleCheckpointManager<K, V>::current_time_ms() {
  auto now = std::chrono::high_resolution_clock::now();
  auto duration = now.time_since_epoch();
  return std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
}

} // namespace db
} // namespace minkv
