/**
 * @file test_wal_cleanup.cpp
 * @brief cleanup_logs_up_to() must never delete a file it could not parse.
 *
 * It used to decide purely on the max LSN of whatever read_file() managed to
 * parse. A corrupt record made that an empty vector, so the LSN range looked
 * like "0" and the file was removed -- together with any usable records after
 * the damage. A crash-truncated tail, by contrast, is safe to drop: nothing can
 * follow an incomplete record.
 *
 * The cases below build WAL files byte by byte, which keeps them deterministic
 * (no crash or I/O fault needed).
 */

#include <sys/stat.h>
#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <system_error>
#include <vector>

#include "persistence/wal.h"
#include "test_temp_dir.h"

#define CHECK(cond)                                                                  \
  do {                                                                               \
    if (!(cond)) {                                                                   \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                  \
    }                                                                                \
  } while (false)

namespace {

using minkv::db::LogEntry;
using minkv::db::WriteAheadLog;

std::string fresh_dir(const char *name) {
  static minkv_test::ScopedTempDir root("wal_cleanup");
  const std::string dir = root.child(name);
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  std::filesystem::create_directories(dir, ec);
  return dir;
}

void write_file(const std::string &path, const std::string &bytes) {
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
}

LogEntry make_entry(uint64_t lsn) {
  LogEntry entry;
  entry.op = LogEntry::PUT;
  entry.key = "k" + std::to_string(lsn);
  entry.value = "value";
  entry.timestamp_ms = 1700000000000LL + static_cast<int64_t>(lsn);
  entry.lsn = lsn;
  return entry;
}

std::string record(uint64_t lsn) {
  return WriteAheadLog::serialize_entry(make_entry(lsn));
}

std::string current_file(const std::string &dir) {
  return dir + "/wal_2.log";
}

std::string older_file(const std::string &dir) {
  return dir + "/wal_1.log";
}

/// A file whose first record has a broken checksum, followed by a good record.
void case_corrupt_record_is_kept() {
  const std::string dir = fresh_dir("corrupt");
  std::string corrupt = record(10);
  corrupt.back() ^= 0xFF; // break the trailing checksum
  write_file(older_file(dir), corrupt + record(20));
  write_file(current_file(dir), record(30));

  WriteAheadLog wal(dir);
  wal.cleanup_logs_up_to(25); // would cover lsn 10 and 20
  CHECK(std::filesystem::exists(older_file(dir)));
  std::printf("case corrupt-record-kept        ok\n");
}

/// The ordinary case: fully covered files still go away.
void case_covered_file_is_deleted() {
  const std::string dir = fresh_dir("covered");
  write_file(older_file(dir), record(10) + record(20));
  write_file(current_file(dir), record(30));

  WriteAheadLog wal(dir);
  // Parsing itself must still work before we touch cleanup.
  std::vector<LogEntry> entries;
  for (const auto &path : wal.list_wal_files()) {
    auto scan = wal.scanFile(path);
    CHECK(scan.status == WriteAheadLog::ParseStatus::kOk);
    for (auto &e : scan.entries) {
      entries.push_back(std::move(e));
    }
  }
  CHECK(entries.size() == 3);
  CHECK(entries.front().lsn == 10);
  CHECK(entries.back().lsn == 30);

  wal.cleanup_logs_up_to(25);
  CHECK(!std::filesystem::exists(older_file(dir)));
  // The active file is never a candidate.
  CHECK(std::filesystem::exists(current_file(dir)));
  std::printf("case covered-file-deleted       ok\n");
}

/// A closed older file with a truncated tail must NOT be deleted by cleanup.
void case_closed_truncated_tail_is_kept() {
  const std::string dir = fresh_dir("truncated");
  const std::string rec10 = record(10);
  const std::string bytes = rec10 + std::string(2, '\x5a');
  write_file(older_file(dir), bytes);
  write_file(current_file(dir), record(30));

  WriteAheadLog wal(dir);
  auto scan = wal.scanFile(older_file(dir));
  CHECK(scan.status == WriteAheadLog::ParseStatus::kTruncated);
  CHECK(scan.valid_bytes == rec10.size());
  CHECK(scan.error_offset.has_value() && *scan.error_offset == rec10.size());

  wal.cleanup_logs_up_to(25);
  CHECK(std::filesystem::exists(older_file(dir)));
  CHECK(std::filesystem::file_size(older_file(dir)) == bytes.size());

  // 严格恢复遇到封闭文件残缺必须停止并报告路径和偏移
  std::vector<LogEntry> strict_entries;
  std::string err;
  CHECK(!wal.read_after_snapshot_strict(0, strict_entries, &err));
  CHECK(err.find("wal_1.log") != std::string::npos);
  CHECK(err.find("valid_bytes=" + std::to_string(rec10.size())) != std::string::npos);
  std::printf("case closed-truncated-kept      ok\n");
}

/// A closed older file that holds only partial bytes must also be kept.
void case_closed_partial_only_is_kept() {
  const std::string dir = fresh_dir("partial");
  write_file(older_file(dir), std::string(3, '\x7f'));
  write_file(current_file(dir), record(30));

  WriteAheadLog wal(dir);
  auto scan = wal.scanFile(older_file(dir));
  CHECK(scan.status == WriteAheadLog::ParseStatus::kTruncated);
  CHECK(scan.valid_bytes == 0);
  CHECK(scan.error_offset.has_value() && *scan.error_offset == 0);

  wal.cleanup_logs_up_to(25);
  CHECK(std::filesystem::exists(older_file(dir)));
  CHECK(std::filesystem::file_size(older_file(dir)) == 3);
  std::printf("case closed-partial-kept        ok\n");
}

/// Mid-file corruption must be kept by cleanup and stop strict recovery with offset info.
void case_middle_corruption_is_kept_and_stops_recovery() {
  const std::string dir = fresh_dir("recovery");
  const std::string rec10 = record(10);
  std::string corrupt = record(20);
  corrupt.back() ^= 0xFF;
  const std::string bytes = rec10 + corrupt + record(30);
  write_file(older_file(dir), bytes);
  write_file(current_file(dir), record(40));

  WriteAheadLog wal(dir);
  auto scan = wal.scanFile(older_file(dir));
  CHECK(scan.status == WriteAheadLog::ParseStatus::kCorrupt);
  CHECK(scan.entries.size() == 1);
  CHECK(scan.entries[0].lsn == 10);
  CHECK(scan.valid_bytes == rec10.size());
  CHECK(scan.error_offset.has_value() && *scan.error_offset == rec10.size());

  wal.cleanup_logs_up_to(50);
  CHECK(std::filesystem::exists(older_file(dir)));
  CHECK(std::filesystem::file_size(older_file(dir)) == bytes.size());

  std::vector<LogEntry> strict_entries;
  std::string err;
  CHECK(!wal.read_after_snapshot_strict(0, strict_entries, &err));
  CHECK(err.find("wal_1.log") != std::string::npos);
  CHECK(err.find("valid_bytes=" + std::to_string(rec10.size())) != std::string::npos);
  std::printf("case middle-corrupt-kept        ok\n");
}

/// An unreadable closed file (I/O error) must never be deleted by cleanup.
void case_io_error_file_is_kept() {
  const std::string dir = fresh_dir("io_error");
  const std::string older = older_file(dir);
  write_file(older, record(10));
  write_file(current_file(dir), record(30));

  if (::geteuid() == 0) {
    // Root bypasses mode 0000 permissions; skip chmod check gracefully.
    std::printf("case io-error-kept (root skip)  ok\n");
    return;
  }

  struct ChmodGuard {
    std::string path;

    ~ChmodGuard() { ::chmod(path.c_str(), 0644); }
  } guard {older};

  CHECK(::chmod(older.c_str(), 0000) == 0);

  WriteAheadLog wal(dir);
  auto scan = wal.scanFile(older);
  CHECK(scan.status == WriteAheadLog::ParseStatus::kIoError);

  wal.cleanup_logs_up_to(50);
  CHECK(std::filesystem::exists(older));

  std::vector<LogEntry> strict_entries;
  std::string err;
  CHECK(!wal.read_after_snapshot_strict(0, strict_entries, &err));
  CHECK(err.find("wal_1.log") != std::string::npos);
  std::printf("case io-error-kept              ok\n");
}

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== WAL cleanup must not delete unparsable files ===\n");
  case_corrupt_record_is_kept();
  case_covered_file_is_deleted();
  case_closed_truncated_tail_is_kept();
  case_closed_partial_only_is_kept();
  case_middle_corruption_is_kept_and_stops_recovery();
  case_io_error_file_is_kept();
  std::printf("=== all WAL cleanup tests passed ===\n");
  return 0;
}
