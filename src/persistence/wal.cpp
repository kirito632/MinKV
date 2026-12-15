#include "wal.h"

#include <fcntl.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <iostream>

#include "../base/async_logger.h"

namespace minkv {
namespace db {

std::string WriteAheadLog::wal_filename_for_index(uint64_t index) {
  return "wal_" + std::to_string(index) + ".log";
}

bool WriteAheadLog::parse_wal_index(const std::string &filename, uint64_t &index) {
  if (filename.size() < 9 || filename.rfind("wal_", 0) != 0 ||
      filename.substr(filename.size() - 4) != ".log") {
    return false;
  }
  try {
    index = std::stoull(filename.substr(4, filename.size() - 8));
    return true;
  } catch (...) {
    return false;
  }
}

int64_t WriteAheadLog::current_time_ms() {
  auto now = std::chrono::high_resolution_clock::now();
  auto duration = now.time_since_epoch();
  return std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
}

uint32_t LogEntry::compute_checksum() const {
  // 简单的校验和：按 key 后接 value 的字节顺序计算 hash
  uint32_t checksum = 0;
  for (char c : key) {
    checksum = checksum * 31 + static_cast<uint8_t>(c);
  }
  for (char c : value) {
    checksum = checksum * 31 + static_cast<uint8_t>(c);
  }
  return checksum;
}

uint32_t LogEntry::compute_checksum_with_expiry() const {
  uint32_t checksum = compute_checksum();
  const uint64_t raw = static_cast<uint64_t>(expire_at_ms);
  for (int i = 0; i < 8; ++i) {
    checksum = checksum * 31 + static_cast<uint8_t>((raw >> (i * 8)) & 0xFFu);
  }
  return checksum;
}

WriteAheadLog::WriteAheadLog(const std::string &data_dir,
                             size_t buffer_size,
                             int64_t fsync_interval_ms,
                             bool manage_append_file)
    : data_dir_(data_dir),
      buffer_size_(buffer_size),
      fsync_interval_ms_(fsync_interval_ms),
      manage_append_file_(manage_append_file) {
  try {
    std::filesystem::create_directories(data_dir);
    snapshot_dir_ = data_dir + "/snapshots";
    std::filesystem::create_directories(snapshot_dir_);

    if (manage_append_file_) {
      buffer_.reserve(buffer_size_);
    }

    uint64_t max_index = 0;
    for (const auto &path : list_wal_files()) {
      uint64_t idx = 0;
      if (parse_wal_index(std::filesystem::path(path).filename().string(), idx)) {
        max_index = std::max(max_index, idx);
      }
    }

    wal_file_index_ = (max_index == 0) ? 1 : max_index;
    const std::string active_path =
        data_dir_ + "/" + wal_filename_for_index(wal_file_index_);
    if (manage_append_file_) {
      reopen_wal_file_locked(active_path);
    } else {
      wal_file_ = active_path;
      wal_fd_ = -1;
      active_tail_verified_ = false;
    }
  } catch (...) {
    if (wal_fd_ >= 0) {
      ::close(wal_fd_);
      wal_fd_ = -1;
    }
    throw;
  }
}

WriteAheadLog::~WriteAheadLog() {
  stop_background_fsync();
  flush();
  if (wal_fd_ >= 0) {
    ::close(wal_fd_);
    wal_fd_ = -1;
  }
}

bool WriteAheadLog::append(const LogEntry &entry) {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  if (!manage_append_file_) {
    return false;
  }
  if (!active_tail_verified_) {
    std::string repair_error;
    if (!repair_active_tail_locked(&repair_error)) {
      LOG_ERROR << "[WAL] append rejected before active tail repair: " << repair_error;
      return false;
    }
  }
  if (!write_to_buffer(entry)) {
    return false;
  }
  // fsync_interval_ms_ == 0 表示同步刷盘模式：每次写入立即 fsync
  if (fsync_interval_ms_ == 0) {
    return flush_buffer_to_disk();
  }
  return true;
}

bool WriteAheadLog::write_to_buffer(const LogEntry &entry) {
  auto serialized = serialize_entry(entry);

  // 检查缓冲区是否满
  if (buffer_.size() + serialized.size() > buffer_size_) {
    // 缓冲区满，先 fsync
    if (!flush_buffer_to_disk()) {
      return false;
    }
  }

  // 追加到缓冲区
  buffer_.insert(buffer_.end(), serialized.begin(), serialized.end());
  return true;
}

bool WriteAheadLog::flush_buffer_to_disk() {
  if (buffer_.empty()) {
    return true;
  }

  if (wal_fd_ < 0) {
    return false;
  }

  // 用 POSIX write 写入，处理短写（partial write）
  const uint8_t *ptr = buffer_.data();
  size_t remaining = buffer_.size();
  while (remaining > 0) {
    ssize_t written = ::write(wal_fd_, ptr, remaining);
    if (written < 0) {
      if (errno == EINTR)
        continue;   // 被信号中断，重试
      return false; // 真正的写入错误（磁盘满等）
    }
    ptr += written;
    remaining -= written;
  }

  // 真正的 fsync：把 OS page cache 刷到磁盘
  if (::fsync(wal_fd_) != 0) {
    return false;
  }

  buffer_.clear();
  return true;
}

bool WriteAheadLog::flush() {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  if (!manage_append_file_) {
    return true;
  }
  return flush_buffer_to_disk();
}

WriteAheadLog::WalScanResult WriteAheadLog::scanFile(const std::string &filepath) const {
  WalScanResult result;
  result.status = ParseStatus::kOk;
  result.valid_bytes = 0;
  result.error_offset = std::nullopt;

  int fd = ::open(filepath.c_str(), O_RDONLY);
  if (fd == -1) {
    LOG_ERROR << "[WAL] cannot open " << filepath << ": " << std::strerror(errno);
    result.status = ParseStatus::kIoError;
    result.error_offset = 0;
    return result;
  }

  ::posix_fadvise(fd, 0, 0, POSIX_FADV_SEQUENTIAL);
  ::posix_fadvise(fd, 0, 0, POSIX_FADV_WILLNEED);

  struct stat st {};
  if (::fstat(fd, &st) != 0 || st.st_size < 0) {
    ::close(fd);
    result.status = ParseStatus::kIoError;
    result.error_offset = 0;
    return result;
  }

  const size_t file_size = static_cast<size_t>(st.st_size);
  if (file_size == 0) {
    ::close(fd);
    return result;
  }

  // 补读所有短读（short read）并处理 EINTR；若在达到 file_size 前遇到 EOF 或错误，
  // 记为物理短读 / I/O 错误，禁止当作空文件或正常截断处理。
  std::vector<uint8_t> data(file_size);
  size_t filled = 0;
  while (filled < data.size()) {
    const ssize_t got = ::pread(
        fd, data.data() + filled, data.size() - filled, static_cast<off_t>(filled));
    if (got < 0) {
      if (errno == EINTR) {
        continue;
      }
      LOG_ERROR << "[WAL] read failed on " << filepath << ": " << std::strerror(errno);
      ::close(fd);
      result.status = ParseStatus::kIoError;
      result.valid_bytes = 0;
      result.error_offset = filled;
      return result;
    }
    if (got == 0) {
      LOG_ERROR << "[WAL] short read (unexpected EOF) on " << filepath << " at offset "
                << filled << " of " << file_size;
      ::close(fd);
      result.status = ParseStatus::kIoError;
      result.valid_bytes = 0;
      result.error_offset = filled;
      return result;
    }
    filled += static_cast<size_t>(got);
  }
  ::close(fd);

  constexpr size_t kMinV1BodySize =
      1 + sizeof(uint32_t) + sizeof(uint32_t) + sizeof(int64_t) + sizeof(uint64_t) +
      sizeof(uint32_t); // 29 bytes
  constexpr size_t kMinV2BodySize = kMinV1BodySize + sizeof(int64_t); // 37 bytes

  uint64_t offset = 0;
  while (offset < data.size()) {
    const uint64_t record_offset = offset;
    const size_t remaining_from_start = data.size() - static_cast<size_t>(offset);

    if (remaining_from_start < sizeof(uint32_t)) {
      // 1..3 字节残缺长度前缀：可确认的尾部残片
      result.status = ParseStatus::kTruncated;
      result.valid_bytes = record_offset;
      result.error_offset = record_offset;
      return result;
    }

    uint32_t entry_size = 0;
    std::memcpy(&entry_size, data.data() + offset, sizeof(entry_size));
    const size_t payload_offset = static_cast<size_t>(offset) + sizeof(uint32_t);
    const size_t payload_available = data.size() - payload_offset;

    if (entry_size < kMinV1BodySize) {
      // 长度前缀小于最小合法记录（v1=29B, v2=37B）：属于长度损坏，不可视为普通截断。
      result.status = ParseStatus::kCorrupt;
      result.valid_bytes = record_offset;
      result.error_offset = record_offset;
      return result;
    }

    if (entry_size > payload_available) {
      // 载荷不完整：进一步校验已写入的头部字段，过滤掉中段长度损坏。
      bool plausible_tail = true;
      if (payload_available >= 1) {
        const uint8_t op = data[payload_offset];
        if (op != LogEntry::PUT && op != LogEntry::DELETE &&
            op != LogEntry::SNAPSHOT && op != LogEntry::CLEAR) {
          plausible_tail = false;
        }
      }
      if (plausible_tail && payload_available >= 1 + sizeof(uint32_t)) {
        uint32_t key_len = 0;
        std::memcpy(&key_len, data.data() + payload_offset + 1, sizeof(key_len));
        if (key_len > entry_size - kMinV1BodySize) {
          plausible_tail = false;
        } else if (payload_available >= 1 + sizeof(uint32_t) +
                                            static_cast<size_t>(key_len) +
                                            sizeof(uint32_t)) {
          uint32_t value_len = 0;
          std::memcpy(&value_len,
                      data.data() + payload_offset + 1 + sizeof(uint32_t) + key_len,
                      sizeof(value_len));
          const uint64_t v1_total =
              static_cast<uint64_t>(kMinV1BodySize) + key_len + value_len;
          const uint64_t v2_total =
              static_cast<uint64_t>(kMinV2BodySize) + key_len + value_len;
          if (entry_size != v1_total && entry_size != v2_total) {
            plausible_tail = false;
          }
        }
      }

      result.status = plausible_tail ? ParseStatus::kTruncated : ParseStatus::kCorrupt;
      result.valid_bytes = record_offset;
      result.error_offset = record_offset;
      return result;
    }

    auto entry = deserialize_entry(data.data() + payload_offset, entry_size);
    if (!entry) {
      result.status = ParseStatus::kCorrupt;
      result.valid_bytes = record_offset;
      result.error_offset = record_offset;
      return result;
    }

    result.entries.push_back(std::move(*entry));
    offset = record_offset + sizeof(uint32_t) + entry_size;
    result.valid_bytes = offset;
  }

  return result;
}

void WriteAheadLog::set_tail_repair_fsync_for_test(std::function<int(int)> fsync_fn) {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  tail_repair_fsync_for_test_ = std::move(fsync_fn);
}

bool WriteAheadLog::repair_active_tail_locked(std::string *error_out) {
  auto scan = scanFile(wal_file_);
  if (scan.status == ParseStatus::kOk) {
    active_tail_verified_ = true;
    return true;
  }

  if (scan.status == ParseStatus::kTruncated) {
    int repair_fd = wal_fd_;
    bool close_temp_fd = false;
    if (repair_fd < 0) {
      if (manage_append_file_) {
        const std::string msg =
            "[WAL] cannot repair truncated active file (fd closed): " + wal_file_ +
            ", valid_bytes=" + std::to_string(scan.valid_bytes);
        if (error_out) {
          *error_out = msg;
        }
        return false;
      }
      repair_fd = ::open(wal_file_.c_str(), O_RDWR);
      if (repair_fd < 0) {
        const std::string msg =
            "[WAL] cannot open active file for tail repair: " + wal_file_ +
            ", error=" + std::strerror(errno);
        if (error_out) {
          *error_out = msg;
        }
        return false;
      }
      close_temp_fd = true;
    }

    auto cleanup_fd = [&]() {
      if (close_temp_fd && repair_fd >= 0) {
        ::close(repair_fd);
        repair_fd = -1;
      }
    };

    if (::ftruncate(repair_fd, static_cast<off_t>(scan.valid_bytes)) != 0) {
      const int saved_errno = errno;
      cleanup_fd();
      const std::string msg =
          "[WAL] ftruncate failed on " + wal_file_ +
          ", valid_bytes=" + std::to_string(scan.valid_bytes) +
          ", error=" + std::strerror(saved_errno);
      if (error_out) {
        *error_out = msg;
      }
      return false;
    }
    const int fsync_rc = tail_repair_fsync_for_test_
                             ? tail_repair_fsync_for_test_(repair_fd)
                             : ::fsync(repair_fd);
    cleanup_fd();
    if (fsync_rc != 0) {
      const std::string msg =
          "[WAL] fsync after tail truncate failed on " + wal_file_ +
          ", valid_bytes=" + std::to_string(scan.valid_bytes);
      if (error_out) {
        *error_out = msg;
      }
      return false;
    }
    active_tail_verified_ = true;
    return true;
  }

  const char *kind = (scan.status == ParseStatus::kCorrupt) ? "corrupt" : "io_error";
  const std::string msg =
      "[WAL] active file " + wal_file_ + " cannot be repaired (" + kind +
      "), valid_bytes=" + std::to_string(scan.valid_bytes) + ", error_offset=" +
      std::to_string(scan.error_offset.value_or(scan.valid_bytes));
  if (error_out) {
    *error_out = msg;
  }
  return false;
}

bool WriteAheadLog::repair_active_tail(std::string *error_out) {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  return repair_active_tail_locked(error_out);
}

bool WriteAheadLog::read_after_snapshot_strict(uint64_t snapshot_lsn,
                                               std::vector<LogEntry> &out_entries,
                                               std::string *error_out) {
  out_entries.clear();
  const auto files = list_wal_files();
  const std::string active_path = current_wal_path();

  for (size_t i = 0; i < files.size(); ++i) {
    const std::string &path = files[i];
    const bool is_active = (i + 1 == files.size() && path == active_path);
    auto scan = scanFile(path);

    if (scan.status == ParseStatus::kTruncated && is_active) {
      std::string repair_err;
      if (!repair_active_tail(&repair_err)) {
        if (error_out) {
          *error_out = repair_err;
        }
        LOG_ERROR << repair_err;
        out_entries.clear();
        return false;
      }
    } else if (scan.status != ParseStatus::kOk) {
      const char *kind = "unknown";
      if (scan.status == ParseStatus::kTruncated) {
        kind = "truncated_closed_file";
      } else if (scan.status == ParseStatus::kCorrupt) {
        kind = "corrupt";
      } else if (scan.status == ParseStatus::kIoError) {
        kind = "io_error";
      }
      const std::string msg =
          "[WAL] unrecoverable WAL file " + path + " (" + kind +
          "), valid_bytes=" + std::to_string(scan.valid_bytes) + ", error_offset=" +
          std::to_string(scan.error_offset.value_or(scan.valid_bytes));
      if (error_out) {
        *error_out = msg;
      }
      LOG_ERROR << msg;
      out_entries.clear();
      return false;
    }

    for (auto &entry : scan.entries) {
      if (entry.lsn > snapshot_lsn) {
        out_entries.push_back(std::move(entry));
      }
    }
  }

  return true;
}

std::vector<LogEntry> WriteAheadLog::read_file(const std::string &filepath,
                                               ParseStatus *status) const {
  auto scan = scanFile(filepath);
  if (status != nullptr) {
    *status = scan.status;
  }
  return std::move(scan.entries);
}

std::vector<LogEntry> WriteAheadLog::read_all() {
  std::vector<LogEntry> entries;
  for (const auto &path : list_wal_files()) {
    ParseStatus status = ParseStatus::kOk;
    auto file_entries = read_file(path, &status);
    if (status == ParseStatus::kCorrupt || status == ParseStatus::kIoError) {
      LOG_ERROR << "[WAL] " << path << " could not be parsed completely ("
                << (status == ParseStatus::kCorrupt ? "corrupt record" : "io error")
                << "); recovery may be missing the entries that follow.";
    }
    entries.insert(entries.end(), file_entries.begin(), file_entries.end());
  }
  return entries;
}

std::vector<LogEntry> WriteAheadLog::read_after_snapshot(uint64_t snapshot_lsn) {
  auto all_entries = read_all();

  std::vector<LogEntry> result;
  for (const auto &entry : all_entries) {
    if (entry.lsn > snapshot_lsn) {
      result.push_back(entry);
    }
  }

  return result;
}

std::string WriteAheadLog::rotate() {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  if (!flush_buffer_to_disk()) {
    throw std::runtime_error("rotate: failed to flush current WAL");
  }

  std::string old_path = wal_file_;
  ++wal_file_index_;
  reopen_wal_file_locked(data_dir_ + "/" + wal_filename_for_index(wal_file_index_));
  return old_path;
}

void WriteAheadLog::start_background_fsync() {
  std::lock_guard<std::mutex> lifecycle_lock(fsync_lifecycle_mutex_);

  if (fsync_interval_ms_ == 0 || fsync_running_.load(std::memory_order_acquire)) {
    return;
  }

  if (fsync_thread_.joinable()) {
    fsync_thread_.join();
  }

  fsync_running_.store(true, std::memory_order_release);
  try {
    fsync_thread_ = std::thread([this]() { this->fsync_thread_main(); });
  } catch (...) {
    fsync_running_.store(false, std::memory_order_release);
    throw;
  }
}

void WriteAheadLog::stop_background_fsync() {
  std::lock_guard<std::mutex> lifecycle_lock(fsync_lifecycle_mutex_);

  bool was_running = fsync_running_.exchange(false, std::memory_order_acq_rel);
  if (!was_running && !fsync_thread_.joinable()) {
    return;
  }

  fsync_cv_.notify_all();

  if (fsync_thread_.joinable()) {
    fsync_thread_.join();
  }
}

void WriteAheadLog::fsync_thread_main() {
  // 防御性检查：同步刷盘模式不会启动后台线程。
  if (fsync_interval_ms_ == 0) {
    return;
  }
  while (true) {
    std::unique_lock<std::mutex> lock(fsync_cv_mutex_);
    fsync_cv_.wait_for(lock, std::chrono::milliseconds(fsync_interval_ms_), [this] {
      return !fsync_running_.load(std::memory_order_relaxed);
    });

    if (!fsync_running_.load(std::memory_order_relaxed)) {
      break;
    }

    lock.unlock();
    flush();
  }
}

size_t WriteAheadLog::get_log_size() const {
  size_t total_size = 0;
  for (const auto &path : list_wal_files()) {
    std::error_code ec;
    total_size += std::filesystem::file_size(path, ec);
  }

  size_t buf_size = 0;
  {
    std::lock_guard<std::mutex> lock(buffer_mutex_);
    buf_size = buffer_.size();
  }

  return total_size + buf_size;
}

std::string WriteAheadLog::current_wal_path() const {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  return std::string(wal_file_);
}

std::string WriteAheadLog::nextWalPath() const {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  return data_dir_ + "/" + wal_filename_for_index(wal_file_index_ + 1);
}

void WriteAheadLog::commit_rotation(const std::string &new_wal_path) {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  uint64_t idx = 0;
  if (parse_wal_index(std::filesystem::path(new_wal_path).filename().string(), idx)) {
    wal_file_index_ = std::max(wal_file_index_, idx);
  } else {
    ++wal_file_index_;
  }
  wal_file_ = new_wal_path;
  active_tail_verified_ = true;
}

std::vector<std::string> WriteAheadLog::list_wal_files() const {
  std::vector<std::pair<uint64_t, std::string>> indexed;
  if (!std::filesystem::exists(data_dir_)) {
    return {};
  }

  for (const auto &entry : std::filesystem::directory_iterator(data_dir_)) {
    if (!entry.is_regular_file()) {
      continue;
    }
    uint64_t index = 0;
    auto filename = entry.path().filename().string();
    if (parse_wal_index(filename, index)) {
      indexed.emplace_back(index, entry.path().string());
    }
  }

  std::sort(indexed.begin(), indexed.end(), [](const auto &lhs, const auto &rhs) {
    return lhs.first < rhs.first;
  });

  std::vector<std::string> files;
  files.reserve(indexed.size());
  for (const auto &it : indexed) {
    files.push_back(it.second);
  }
  return files;
}

void WriteAheadLog::cleanup_logs_up_to(uint64_t snapshot_lsn) {
  const std::string active_path = current_wal_path();
  auto files = list_wal_files();
  if (files.size() <= 1) {
    return;
  }

  for (size_t i = 0; i + 1 < files.size(); ++i) {
    if (files[i] == active_path) {
      continue;
    }
    auto scan = scanFile(files[i]);

    // 仅允许清理完整解析（kOk）的已封闭文件；封闭文件残缺、损坏或 I/O 错误均保留原文件。
    if (scan.status != ParseStatus::kOk) {
      const char *kind = "io error";
      if (scan.status == ParseStatus::kTruncated) {
        kind = "truncated closed file";
      } else if (scan.status == ParseStatus::kCorrupt) {
        kind = "corrupt record";
      }
      LOG_WARN << "[WAL] keeping " << files[i]
               << ": it could not be parsed completely (" << kind
               << ", valid_bytes=" << scan.valid_bytes << ").";
      continue;
    }

    uint64_t max_lsn = 0;
    for (const auto &entry : scan.entries) {
      max_lsn = std::max(max_lsn, entry.lsn);
    }
    if (max_lsn <= snapshot_lsn) {
      std::error_code ec;
      std::filesystem::remove(files[i], ec);
    }
  }
}

size_t WriteAheadLog::get_buffer_size() const {
  std::lock_guard<std::mutex> lock(buffer_mutex_);
  return buffer_.size();
}

void WriteAheadLog::clear_all() {
  std::lock_guard<std::mutex> lock(buffer_mutex_);

  // ftruncate 截断当前 WAL 文件，保持同一 inode，GCM 的 fd 不失效
  if (wal_fd_ >= 0) {
    if (::ftruncate(wal_fd_, 0) != 0) {
      throw std::runtime_error("clear_all: ftruncate failed: " +
                               std::string(std::strerror(errno)));
    }
  }

  buffer_.clear();
}

std::string WriteAheadLog::serialize_entry(const LogEntry &entry) {
  // The size prefix covers the entire record body, including its fixed fields.
  constexpr size_t kFixedBodySize = 1 + 4 + 4 + 8 + 8 + 8 + 4;
  constexpr size_t kMaxPayloadSize =
      std::numeric_limits<uint32_t>::max() - kFixedBodySize;
  if (entry.key.size() > kMaxPayloadSize ||
      entry.value.size() > kMaxPayloadSize - entry.key.size()) {
    throw std::invalid_argument("WAL entry exceeds the record size limit");
  }
  const auto entry_size =
      static_cast<uint32_t>(kFixedBodySize + entry.key.size() + entry.value.size());

  std::string data;
  // 预留空间减少 reallocation
  // 格式: entry_size(4B) + op(1B) + key_len(4B) + key + value_len(4B) + value +
  // timestamp(8B) + lsn(8B) + expire_at(8B) + checksum(4B)
  data.reserve(sizeof(entry_size) + entry_size);
  data.append(reinterpret_cast<const char *>(&entry_size), sizeof(entry_size));

  // 写入操作类型
  data.push_back(static_cast<char>(static_cast<uint8_t>(entry.op)));

  // 安全转换：已经检查过大小限制
  uint32_t key_len = static_cast<uint32_t>(entry.key.size());
  uint32_t value_len = static_cast<uint32_t>(entry.value.size());

  // 写入 key
  data.append(reinterpret_cast<const char *>(&key_len), sizeof(key_len));
  data.append(entry.key);

  // 写入 value
  data.append(reinterpret_cast<const char *>(&value_len), sizeof(value_len));
  data.append(entry.value);

  // 写入时间戳
  data.append(reinterpret_cast<const char *>(&entry.timestamp_ms),
              sizeof(entry.timestamp_ms));

  // 写入 LSN
  data.append(reinterpret_cast<const char *>(&entry.lsn), sizeof(entry.lsn));

  // 写入绝对过期时间（v2）
  data.append(reinterpret_cast<const char *>(&entry.expire_at_ms),
              sizeof(entry.expire_at_ms));

  // 写入校验和（覆盖 key/value/expire）
  uint32_t checksum = entry.compute_checksum_with_expiry();
  data.append(reinterpret_cast<const char *>(&checksum), sizeof(checksum));

  return data;
}

void WriteAheadLog::reopen_wal_file_locked(const std::string &filepath) {
  if (wal_fd_ >= 0) {
    ::close(wal_fd_);
    wal_fd_ = -1;
  }

  wal_file_ = filepath;
  active_tail_verified_ = false;
  wal_fd_ = ::open(wal_file_.c_str(), O_WRONLY | O_CREAT | O_APPEND, 0644);
  if (wal_fd_ < 0) {
    throw std::runtime_error(std::string("Failed to open WAL file: ") + wal_file_ + " (" +
                             std::strerror(errno) + ")");
  }
  struct stat st {};
  if (::fstat(wal_fd_, &st) == 0 && st.st_size == 0) {
    active_tail_verified_ = true;
  }
}

std::optional<LogEntry> WriteAheadLog::deserialize_entry(const uint8_t *data,
                                                         size_t size) {
  LogEntry entry;
  size_t offset = 0;

  auto require = [&](size_t bytes) -> bool {
    return offset <= size && bytes <= size - offset;
  };

  auto read_bytes = [&](void *dst, size_t bytes) -> bool {
    if (!require(bytes)) {
      return false;
    }
    std::memcpy(dst, data + offset, bytes);
    offset += bytes;
    return true;
  };

  auto read_string = [&](std::string &out, size_t min_remaining_after) -> bool {
    uint32_t len = 0;
    if (!read_bytes(&len, sizeof(len)) || !require(min_remaining_after) ||
        len > size - offset - min_remaining_after) {
      return false;
    }
    out.assign(reinterpret_cast<const char *>(data + offset), len);
    offset += len;
    return true;
  };

  uint8_t op = 0;
  if (!read_bytes(&op, sizeof(op))) {
    return std::nullopt;
  }
  if (op != LogEntry::PUT && op != LogEntry::DELETE && op != LogEntry::SNAPSHOT &&
      op != LogEntry::CLEAR) {
    return std::nullopt;
  }
  entry.op = static_cast<LogEntry::OpType>(op);

  constexpr size_t kTimestampSize = sizeof(entry.timestamp_ms);
  constexpr size_t kLsnSize = sizeof(entry.lsn);
  constexpr size_t kExpirySize = sizeof(entry.expire_at_ms);
  constexpr size_t kChecksumSize = sizeof(uint32_t);
  constexpr size_t kValueLenSize = sizeof(uint32_t);

  if (!read_string(entry.key,
                   kValueLenSize + kTimestampSize + kLsnSize + kChecksumSize) ||
      !read_string(entry.value, kTimestampSize + kLsnSize + kChecksumSize) ||
      !read_bytes(&entry.timestamp_ms, sizeof(entry.timestamp_ms)) ||
      !read_bytes(&entry.lsn, sizeof(entry.lsn))) {
    return std::nullopt;
  }

  // v1 尾部只有校验和，v2 多一个绝对过期时间。
  const size_t remaining = size - offset;
  const bool has_expiry = remaining == kExpirySize + kChecksumSize;
  if (has_expiry && !read_bytes(&entry.expire_at_ms, sizeof(entry.expire_at_ms))) {
    return std::nullopt;
  }

  uint32_t stored_checksum = 0;
  if (!read_bytes(&stored_checksum, sizeof(stored_checksum)) || offset != size) {
    return std::nullopt;
  }

  const uint32_t computed_checksum =
      has_expiry ? entry.compute_checksum_with_expiry() : entry.compute_checksum();
  if (stored_checksum != computed_checksum) {
    return std::nullopt; // 条目损坏，通知调用方截断
  }

  return entry;
}

} // namespace db
} // namespace minkv
