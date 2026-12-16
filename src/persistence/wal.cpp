#include "wal.h"

#include <fcntl.h>
#include <sys/uio.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <stdexcept>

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
  const char *first = filename.data() + 4;
  const char *last = filename.data() + filename.size() - 4;
  const auto parsed = std::from_chars(first, last, index);
  return parsed.ec == std::errc {} && parsed.ptr == last;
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

WriteAheadLog::WriteAheadLog(const std::string &data_dir) : data_dir_(data_dir) {
  uint64_t max_index = 0;
  for (const auto &path : list_wal_files()) {
    uint64_t idx = 0;
    if (parse_wal_index(std::filesystem::path(path).filename().string(), idx)) {
      max_index = std::max(max_index, idx);
    }
  }

  wal_file_index_ = (max_index == 0) ? 1 : max_index;
  wal_file_ = (std::filesystem::path(data_dir_) / wal_filename_for_index(wal_file_index_))
                  .string();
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

  constexpr size_t kMinV1BodySize = 1 + sizeof(uint32_t) + sizeof(uint32_t) +
                                    sizeof(int64_t) + sizeof(uint64_t) +
                                    sizeof(uint32_t);                 // 29 bytes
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
        if (op != LogEntry::PUT && op != LogEntry::DELETE && op != LogEntry::SNAPSHOT &&
            op != LogEntry::CLEAR) {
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
  std::lock_guard<std::mutex> lock(wal_state_mutex_);
  tail_repair_fsync_for_test_ = std::move(fsync_fn);
}

bool WriteAheadLog::sync_active_file_locked(uint64_t valid_bytes,
                                            std::string *error_out) {
  const int sync_fd = ::open(wal_file_.c_str(), O_RDWR);
  if (sync_fd < 0) {
    const std::string msg = "[WAL] cannot open active file for sync: " + wal_file_ +
                            ", valid_bytes=" + std::to_string(valid_bytes) +
                            ", error=" + std::strerror(errno);
    if (error_out) {
      *error_out = msg;
    }
    return false;
  }

  const int fsync_rc = tail_repair_fsync_for_test_ ? tail_repair_fsync_for_test_(sync_fd)
                                                   : ::fsync(sync_fd);
  ::close(sync_fd);
  if (fsync_rc != 0) {
    const std::string msg = "[WAL] fsync active file failed on " + wal_file_ +
                            ", valid_bytes=" + std::to_string(valid_bytes);
    if (error_out) {
      *error_out = msg;
    }
    return false;
  }
  return true;
}

bool WriteAheadLog::repair_active_tail_locked(std::string *error_out) {
  auto scan = scanFile(wal_file_);
  if (scan.status == ParseStatus::kOk) {
    return sync_active_file_locked(scan.valid_bytes, error_out);
  }

  if (scan.status == ParseStatus::kTruncated) {
    const int repair_fd = ::open(wal_file_.c_str(), O_RDWR);
    if (repair_fd < 0) {
      const std::string msg =
          "[WAL] cannot open active file for tail repair: " + wal_file_ +
          ", error=" + std::strerror(errno);
      if (error_out) {
        *error_out = msg;
      }
      return false;
    }

    if (::ftruncate(repair_fd, static_cast<off_t>(scan.valid_bytes)) != 0) {
      const int saved_errno = errno;
      ::close(repair_fd);
      const std::string msg = "[WAL] ftruncate failed on " + wal_file_ +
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
    ::close(repair_fd);
    if (fsync_rc != 0) {
      const std::string msg = "[WAL] fsync after tail truncate failed on " + wal_file_ +
                              ", valid_bytes=" + std::to_string(scan.valid_bytes);
      if (error_out) {
        *error_out = msg;
      }
      return false;
    }
    return true;
  }

  const char *kind = (scan.status == ParseStatus::kCorrupt) ? "corrupt" : "io_error";
  const std::string msg =
      "[WAL] active file " + wal_file_ + " cannot be repaired (" + kind +
      "), valid_bytes=" + std::to_string(scan.valid_bytes) +
      ", error_offset=" + std::to_string(scan.error_offset.value_or(scan.valid_bytes));
  if (error_out) {
    *error_out = msg;
  }
  return false;
}

bool WriteAheadLog::repair_active_tail(std::string *error_out) {
  std::lock_guard<std::mutex> lock(wal_state_mutex_);
  return repair_active_tail_locked(error_out);
}

bool WriteAheadLog::read_after_snapshot_strict(uint64_t snapshot_lsn,
                                               std::vector<LogEntry> &out_entries,
                                               std::string *error_out,
                                               bool require_active) {
  out_entries.clear();
  std::vector<std::string> files;
  if (!list_wal_files_checked(files, error_out)) {
    if (error_out) {
      LOG_ERROR << *error_out;
    }
    return false;
  }
  // 成功枚举且无 WAL 文件（空目录或纯快照目录）：跳过 WAL 同步，不创建占位文件。
  if (files.empty()) {
    if (require_active && error_out) {
      *error_out = "[WAL] missing active WAL: " + current_wal_path();
    }
    return !require_active;
  }

  const std::string active_path = current_wal_path();
  if (files.back() != active_path) {
    const std::string msg = "[WAL] active WAL path mismatch: expected " + active_path +
                            ", found last file " + files.back();
    if (error_out) {
      *error_out = msg;
    }
    LOG_ERROR << msg;
    return false;
  }

  for (size_t i = 0; i < files.size(); ++i) {
    const std::string &path = files[i];
    const bool is_active = (i + 1 == files.size());
    auto scan = scanFile(path);

    if (is_active &&
        (scan.status == ParseStatus::kOk || scan.status == ParseStatus::kTruncated)) {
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

size_t WriteAheadLog::get_log_size() const {
  size_t total_size = 0;
  // Size is advisory. An enumeration failure must not terminate the checkpoint worker.
  std::vector<std::string> files;
  std::string error;
  if (!list_wal_files_checked(files, &error)) {
    LOG_ERROR << error;
    return 0;
  }
  for (const auto &path : files) {
    std::error_code ec;
    const auto size = std::filesystem::file_size(path, ec);
    if (!ec) {
      total_size += size;
    }
  }
  return total_size;
}

std::string WriteAheadLog::current_wal_path() const {
  std::lock_guard<std::mutex> lock(wal_state_mutex_);
  return std::string(wal_file_);
}

std::string WriteAheadLog::nextWalPath() const {
  std::lock_guard<std::mutex> lock(wal_state_mutex_);
  return (std::filesystem::path(data_dir_) / wal_filename_for_index(wal_file_index_ + 1))
      .string();
}

void WriteAheadLog::commit_rotation(const std::string &new_wal_path) {
  std::lock_guard<std::mutex> lock(wal_state_mutex_);
  uint64_t idx = 0;
  if (parse_wal_index(std::filesystem::path(new_wal_path).filename().string(), idx)) {
    wal_file_index_ = std::max(wal_file_index_, idx);
  } else {
    ++wal_file_index_;
  }
  wal_file_ = new_wal_path;
}

bool WriteAheadLog::list_wal_files_checked(std::vector<std::string> &files,
                                           std::string *error_out) const {
  files.clear();
  std::error_code ec;
  const bool exists = std::filesystem::exists(data_dir_, ec);
  if (ec) {
    if (error_out) {
      *error_out = "[WAL] cannot access data_dir " + data_dir_ + ": " + ec.message();
    }
    return false;
  }
  if (!exists) {
    return true;
  }
  const bool is_dir = std::filesystem::is_directory(data_dir_, ec);
  if (ec || !is_dir) {
    if (error_out) {
      *error_out = "[WAL] data_dir is not a directory: " + data_dir_ +
                   (ec ? (": " + ec.message()) : "");
    }
    return false;
  }

  std::vector<std::pair<uint64_t, std::string>> indexed;
  std::filesystem::directory_iterator it(data_dir_, ec);
  if (ec) {
    if (error_out) {
      *error_out =
          "[WAL] failed to enumerate data_dir " + data_dir_ + ": " + ec.message();
    }
    return false;
  }
  while (it != std::filesystem::directory_iterator()) {
    uint64_t index = 0;
    if (parse_wal_index(it->path().filename().string(), index)) {
      if (!it->is_regular_file(ec) || ec) {
        if (error_out) {
          *error_out = "[WAL] cannot inspect WAL file " + it->path().string() +
                       (ec ? ": " + ec.message() : ": not a regular file");
        }
        return false;
      }
      indexed.emplace_back(index, it->path().string());
    }
    // A failed increment can also reach end, so inspect ec before the next test.
    it.increment(ec);
    if (ec) {
      if (error_out) {
        *error_out = "[WAL] failed while enumerating " + data_dir_ + ": " + ec.message();
      }
      return false;
    }
  }

  std::sort(indexed.begin(), indexed.end(), [](const auto &lhs, const auto &rhs) {
    return lhs.first < rhs.first;
  });

  files.reserve(indexed.size());
  for (const auto &item : indexed) {
    files.push_back(item.second);
  }
  return true;
}

std::vector<std::string> WriteAheadLog::list_wal_files() const {
  std::vector<std::string> files;
  std::string error;
  if (!list_wal_files_checked(files, &error)) {
    throw std::runtime_error(error);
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
      LOG_WARN << "[WAL] keeping " << files[i] << ": it could not be parsed completely ("
               << kind << ", valid_bytes=" << scan.valid_bytes << ").";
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
