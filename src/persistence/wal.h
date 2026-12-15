#pragma once

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "../base/serializer.h"

namespace minkv {
namespace db {

/**
 * @brief WAL (Write-Ahead Log) 日志条目
 *
 * 每个日志条目记录一次数据库操作（PUT、DELETE、SNAPSHOT、CLEAR）。
 * 格式：[EntrySize(4B)][OpType(1B)][KeyLen(4B)][Key][ValueLen(4B)][Value][Timestamp(8B)][LSN(8B)][Checksum(4B)]
 * 其中 EntrySize 不包含自身的 4 字节，Checksum 覆盖 key+value（LSN
 * 不参与校验）。
 */
struct LogEntry {
  // CLEAR: logical wipe. Replay drops everything accumulated so far (the
  // snapshot plus every earlier entry) and continues with the entries that
  // follow. clear() writes one CLEAR record instead of truncating files so a
  // crash can never leave memory cleared while the disk still resurrects it.
  enum OpType : uint8_t { PUT = 1, DELETE = 2, SNAPSHOT = 3, CLEAR = 4 };

  OpType op;            // 操作类型
  std::string key;      // 键
  std::string value;    // 值（DELETE 时为空）
  int64_t timestamp_ms; // 时间戳（毫秒，保留用于调试/审计）
  uint64_t lsn {0}; // Log Sequence Number，严格单调递增，由 ShardedCache::next_lsn() 分配
  /**
   * @brief 绝对过期时间（毫秒，0 表示永不过期）
   *
   * v2 记录才带这个字段。它必须持久化：只写 PUT 不写 TTL，重启后过期键会被
   * 恢复成永久键 —— 既复活了本该消失的数据，又让缓存只涨不落。
   *
   * 兼容性：v1 记录的尾部是 [Timestamp(8)][LSN(8)][Checksum(4)]，v2 是
   * [Timestamp(8)][LSN(8)][ExpireAt(8)][Checksum(4)]，解析时按剩余字节数区分。
   */
  int64_t expire_at_ms {0};

  // 计算校验和（key + value，lsn 不参与）—— v1 布局
  uint32_t compute_checksum() const;
  // v2 布局：在上面的基础上把 expire_at_ms 也纳入校验
  uint32_t compute_checksum_with_expiry() const;
};

/**
 * @brief Write-Ahead Log 实现
 *
 * 核心功能：
 * 1. 异步日志写入：日志先写到内存缓冲，后台线程定期 fsync
 * 2. Checkpoint 协作：支持按 snapshot_lsn 过滤重放和清理旧 WAL
 * 3. 宕机恢复：按 WAL 文件序号顺序重放日志
 *
 * 线程安全：append/flush/rotate 的共享缓冲访问由内部锁保护
 */
class WriteAheadLog {
public:
  /**
   * @brief 构造函数
   *
   * @param data_dir 数据目录（存放 wal_<index>.log 和 snapshots/）
   * @param buffer_size 日志缓冲区大小（字节），默认 1MB
   * @param fsync_interval_ms 后台 fsync 间隔（毫秒），默认 1000ms
   */
  explicit WriteAheadLog(const std::string &data_dir,
                         size_t buffer_size = 1024 * 1024,
                         int64_t fsync_interval_ms = 1000,
                         bool manage_append_file = true);

  ~WriteAheadLog();

  // 禁止拷贝
  WriteAheadLog(const WriteAheadLog &) = delete;
  WriteAheadLog &operator=(const WriteAheadLog &) = delete;

  /**
   * @brief 追加日志条目
   *
   * 将日志条目追加到内存缓冲区。
   * 有三种触发 fsync 的时机：
   *   1. 缓冲区满时，自动 fsync 后继续写入
   *   2. 后台线程按 fsync_interval_ms_ 定期 fsync
   *   3. fsync_interval_ms_ == 0 时为同步模式，每次 append 立即 fsync
   *
   * @param entry 日志条目
   * @return 是否成功
   */
  bool append(const LogEntry &entry);

  /**
   * @brief 读取所有日志条目
   *
   * 从 WAL 文件读取全部条目，遇到校验和不匹配的损坏条目时截断。
   * 用于宕机恢复时重放日志，通常配合 read_after_snapshot() 使用。
   *
   * @return 日志条目列表
   */
  std::vector<LogEntry> read_all();

  /// @brief How parsing one WAL file ended.
  enum class ParseStatus {
    kOk,        ///< every byte parsed
    kTruncated, ///< the tail holds an incomplete record (crash mid-write)
    kCorrupt,   ///< a complete record failed framing/checksum; records may follow
    kIoError    ///< open/read failed
  };

  struct WalScanResult {
    std::vector<LogEntry> entries;
    ParseStatus status {ParseStatus::kOk};
    uint64_t valid_bytes {0};
    std::optional<uint64_t> error_offset;
  };

  /**
   * @brief 扫描指定 WAL 文件，返回所有完整条目、解析状态、最后完整偏移和故障位置。
   */
  WalScanResult scanFile(const std::string &path) const;

  /**
   * @brief 验证并在必要时修复当前活动 WAL 文件的可确认末尾残片（truncate + fsync）。
   *
   * 仅允许修复最新活动文件中可确认的 kTruncated 尾部；对 kCorrupt / kIoError
   * 保留原文件不变并返回 false。
   */
  bool repair_active_tail(std::string *error_out = nullptr);

  /**
   * @brief 严格读取 snapshot_lsn 之后的日志供恢复使用。
   *
   * - 封闭文件必须为 kOk；任何残缺、损坏或 I/O 错误均停止恢复并报告路径与偏移。
   * - 最新活动文件允许修复可确认的 kTruncated 尾部（truncate + fsync 成功后继续）；
   *   修复失败或遇到 kCorrupt / kIoError 均停止恢复并保留原文件。
   */
  bool read_after_snapshot_strict(uint64_t snapshot_lsn,
                                  std::vector<LogEntry> &out_entries,
                                  std::string *error_out = nullptr);

  /// 最小测试钩子：替换 repair_active_tail 的 fsync 调用（为空时调用真实 ::fsync）。
  void set_tail_repair_fsync_for_test(std::function<int(int)> fsync_fn);

  /**
   * @brief 读取指定 WAL 文件中的全部日志条目
   *
   * @param status 非空时写入解析结果。调用方**不能**把 kCorrupt / kIoError
   *               当成"文件是空的"：损坏条目之后可能还有可用记录。
   */
  std::vector<LogEntry> read_file(const std::string &filepath,
                                  ParseStatus *status = nullptr) const;

  /**
   * @brief 读取快照之后的日志（按 LSN 过滤）
   *
   * @param snapshot_lsn 快照时刻的 LSN（来自 SnapshotHeader::wal_lsn）
   * @return 所有 entry.lsn > snapshot_lsn 的条目，顺序与文件一致
   */
  std::vector<LogEntry> read_after_snapshot(uint64_t snapshot_lsn);

  /**
   * @brief 轮转到新的 WAL 文件
   *
   * 调用方应保证没有并发 append/flush 正在进行。
   *
   * @return 轮转前的 WAL 文件路径
   */
  std::string rotate();

  /**
   * @brief 强制 fsync 到磁盘
   *
   * 通常不需要调用，后台线程会自动 fsync。
   * fsync_interval_ms == 0 的同步模式不会启动后台线程，每次 append 会直接 fsync。
   * 用于关键操作后确保数据持久化。
   *
   * @return 是否成功
   */
  bool flush();

  /**
   * @brief 启动后台 fsync 线程
   *
   * 后台线程定期将缓冲区数据 fsync 到磁盘。
   * fsync_interval_ms == 0 时直接返回；重复调用安全。
   */
  void start_background_fsync();

  /**
   * @brief 停止后台 fsync 线程
   *
   * 调用此方法会等待后台线程退出；重复调用安全。
   */
  void stop_background_fsync();

  /**
   * @brief 获取当前日志大小（字节）
   */
  size_t get_log_size() const;

  /**
   * @brief 获取当前活动 WAL 文件路径
   *
   * 返回路径副本，避免与 WAL 轮转共享可变字符串。
   */
  std::string current_wal_path() const;

  /**
   * @brief 返回下一次轮转将使用的 WAL 文件路径
   */
  std::string nextWalPath() const;

  /**
   * @brief 在 GroupCommitManager 成功轮转到 new_wal_path 后更新活动路径与编号
   */
  void commit_rotation(const std::string &new_wal_path);

  /**
   * @brief 列出数据目录下所有 WAL 文件（按 WAL 序号升序）
   */
  std::vector<std::string> list_wal_files() const;

  /**
   * @brief 删除所有已完全被 snapshot_lsn 覆盖的旧 WAL 文件
   */
  void cleanup_logs_up_to(uint64_t snapshot_lsn);

  /**
   * @brief 序列化日志条目为二进制字符串
   *
   * 输出格式与 WAL 文件一致，供 GroupCommitManager 在 hot path 直接写入。
   * 返回 std::string 而非 std::vector<uint8_t>，与 GCM 的 CommitRequest::data 类型一致，
   * 避免类型转换拷贝。
   *
   * @param entry 日志条目
   * @return 二进制序列化结果
   */
  static std::string serialize_entry(const LogEntry &entry);
  // 返回 nullopt 表示校验和不匹配（条目损坏）
  static std::optional<LogEntry> deserialize_entry(const uint8_t *data, size_t size);

  /**
   * @brief 获取缓冲区中待 fsync 的字节数
   */
  size_t get_buffer_size() const;

  /**
   * @brief 清空当前 WAL 文件和内存缓冲区
   *
   * 谨慎使用！这会丢弃当前活动 WAL 文件中的持久化数据。
   * 不会删除历史 WAL 文件或快照文件。
   */
  void clear_all();

private:
  std::string data_dir_;     // 数据目录
  std::string wal_file_;     // WAL 文件路径
  std::string snapshot_dir_; // 快照目录
  uint64_t wal_file_index_ {1};

  size_t buffer_size_;        // 缓冲区大小
  int64_t fsync_interval_ms_; // fsync 间隔

  std::vector<uint8_t> buffer_;     // 内存缓冲区
  mutable std::mutex buffer_mutex_; // 缓冲区互斥锁

  int wal_fd_ {-1}; // WAL 文件描述符（独立 WAL 模式使用）
  bool manage_append_file_ {true}; // false 时由 GroupCommitManager 独占追加文件
  bool active_tail_verified_ {false};
  std::function<int(int)> tail_repair_fsync_for_test_;

  // 后台 fsync 线程
  std::thread fsync_thread_;
  mutable std::atomic<bool> fsync_running_ {false};
  std::mutex fsync_lifecycle_mutex_;
  std::condition_variable fsync_cv_;
  std::mutex fsync_cv_mutex_;

  // 辅助函数
  static int64_t current_time_ms();
  static std::string wal_filename_for_index(uint64_t index);
  static bool parse_wal_index(const std::string &filename, uint64_t &index);
  void fsync_thread_main();
  bool repair_active_tail_locked(std::string *error_out);
  bool write_to_buffer(const LogEntry &entry);
  bool flush_buffer_to_disk();
  void reopen_wal_file_locked(const std::string &filepath);
};


} // namespace db
} // namespace minkv
