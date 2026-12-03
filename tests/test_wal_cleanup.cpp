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

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <system_error>
#include <vector>

#include "persistence/wal.h"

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
  const std::string dir = std::string("/tmp/minkv_wal_cleanup_") + name;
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
  const auto entries = wal.read_after_snapshot(0);
  CHECK(entries.size() == 3);
  CHECK(entries.front().lsn == 10);
  CHECK(entries.back().lsn == 30);

  wal.cleanup_logs_up_to(25);
  CHECK(!std::filesystem::exists(older_file(dir)));
  // The active file is never a candidate.
  CHECK(std::filesystem::exists(current_file(dir)));
  std::printf("case covered-file-deleted       ok\n");
}

/// A crash tail (incomplete record) has nothing after it, so it may be dropped.
void case_truncated_tail_is_deleted() {
  const std::string dir = fresh_dir("truncated");
  write_file(older_file(dir), record(10) + std::string(2, '\0'));
  write_file(current_file(dir), record(30));

  WriteAheadLog wal(dir);
  wal.cleanup_logs_up_to(25);
  CHECK(!std::filesystem::exists(older_file(dir)));
  std::printf("case truncated-tail-deleted     ok\n");
}

/// A file that is nothing but a partial record parses to zero entries; dropping
/// it is still correct because it holds nothing recoverable.
void case_partial_only_is_deleted() {
  const std::string dir = fresh_dir("partial");
  write_file(older_file(dir), std::string(3, '\x7f'));
  write_file(current_file(dir), record(30));

  WriteAheadLog wal(dir);
  wal.cleanup_logs_up_to(25);
  CHECK(!std::filesystem::exists(older_file(dir)));
  std::printf("case partial-only-deleted       ok\n");
}

/// Corruption must not stop recovery from replaying what came before it.
void case_recovery_keeps_prefix() {
  const std::string dir = fresh_dir("recovery");
  std::string corrupt = record(20);
  corrupt.back() ^= 0xFF;
  write_file(older_file(dir), record(10) + corrupt + record(30));
  write_file(current_file(dir), record(40));

  WriteAheadLog wal(dir);
  const auto entries = wal.read_after_snapshot(0);
  CHECK(entries.size() == 2); // 10 and 40; the damaged pair is unusable
  CHECK(entries.front().lsn == 10);
  CHECK(entries.back().lsn == 40);
  std::printf("case recovery-prefix-kept       ok\n");
}

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== WAL cleanup must not delete unparsable files ===\n");
  case_corrupt_record_is_kept();
  case_covered_file_is_deleted();
  case_truncated_tail_is_deleted();
  case_partial_only_is_deleted();
  case_recovery_keeps_prefix();
  std::printf("=== all WAL cleanup tests passed ===\n");
  return 0;
}
