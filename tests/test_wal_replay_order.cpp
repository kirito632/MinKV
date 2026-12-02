/**
 * @file test_wal_replay_order.cpp
 * @brief Recovery must replay by LSN, not by file order.
 *
 * `next_lsn()` is an atomic fetch_add, but the WAL enqueue happens afterwards
 * under the group-commit mutex. Two writers can therefore take LSN 5 and 6 and
 * land in the file as 6,5. Replaying in file order lets a DELETE be overwritten
 * by the PUT it superseded -- the deleted key comes back.
 *
 * These cases build the WAL byte by byte in a deliberately wrong order, which
 * keeps the test deterministic.
 */

#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <system_error>

#include "core/sharded_cache.h"
#include "persistence/checkpoint_manager.h"

#define CHECK(cond)                                                                  \
  do {                                                                               \
    if (!(cond)) {                                                                   \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                  \
    }                                                                                \
  } while (false)

namespace {

using Cache = minkv::db::ShardedCache<std::string, std::string>;
using Manager = minkv::db::SimpleCheckpointManager<std::string, std::string>;
using minkv::db::LogEntry;

std::string fresh_dir(const char *name) {
  const std::string dir = std::string("/tmp/minkv_wal_order_") + name;
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  std::filesystem::create_directories(dir, ec);
  return dir;
}

LogEntry entry(LogEntry::OpType op,
               const std::string &key,
               const std::string &value,
               uint64_t lsn) {
  LogEntry e;
  e.op = op;
  e.key = key;
  e.value = value;
  e.timestamp_ms = 1700000000000LL + static_cast<int64_t>(lsn);
  e.lsn = lsn;
  return e;
}

std::string pending_bytes;

void append_record(LogEntry::OpType op,
                   const std::string &key,
                   const std::string &value,
                   uint64_t lsn) {
  pending_bytes += minkv::db::WriteAheadLog::serialize_entry(entry(op, key, value, lsn));
}

void write_wal(const std::string &dir) {
  std::ofstream out(dir + "/wal_1.log", std::ios::binary | std::ios::trunc);
  out.write(pending_bytes.data(), static_cast<std::streamsize>(pending_bytes.size()));
  pending_bytes.clear();
}

void recover(const std::string &dir, Cache &cache) {
  Manager::CheckpointConfig config;
  config.data_dir = dir;
  config.auto_cleanup = false;
  Manager manager(&cache, config);
  CHECK(manager.recover_from_disk());
}

/// File order [DELETE lsn=2][PUT lsn=1]: by LSN the delete wins.
void case_delete_supersedes_earlier_put() {
  const std::string dir = fresh_dir("delete_after_put");
  append_record(LogEntry::DELETE, "k", "", 2);
  append_record(LogEntry::PUT, "k", "v1", 1);
  write_wal(dir);

  Cache cache(1024, 4);
  cache.enable_persistence(dir, 10);
  recover(dir, cache);
  CHECK(!cache.get("k").has_value());
  std::printf("case delete-supersedes-put      ok\n");
}

/// File order [PUT 1][PUT 3][PUT 2]: the newest write by LSN must win.
void case_latest_write_wins() {
  const std::string dir = fresh_dir("latest_wins");
  append_record(LogEntry::PUT, "k", "v1", 1);
  append_record(LogEntry::PUT, "k", "v3", 3);
  append_record(LogEntry::PUT, "k", "v2", 2);
  write_wal(dir);

  Cache cache(1024, 4);
  cache.enable_persistence(dir, 10);
  recover(dir, cache);
  const auto value = cache.get("k");
  CHECK(value.has_value());
  CHECK(*value == "v3");
  std::printf("case latest-write-wins          ok\n");
}

/// The ordinary in-order case must keep working.
void case_in_order_replay_unchanged() {
  const std::string dir = fresh_dir("in_order");
  append_record(LogEntry::PUT, "a", "1", 1);
  append_record(LogEntry::PUT, "b", "2", 2);
  append_record(LogEntry::DELETE, "a", "", 3);
  append_record(LogEntry::PUT, "c", "4", 4);
  write_wal(dir);

  Cache cache(1024, 4);
  cache.enable_persistence(dir, 10);
  recover(dir, cache);
  CHECK(!cache.get("a").has_value());
  CHECK(cache.get("b").has_value());
  CHECK(cache.get("c").has_value());
  std::printf("case in-order-replay            ok\n");
}

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== WAL replay must follow LSN order ===\n");
  case_delete_supersedes_earlier_put();
  case_latest_write_wins();
  case_in_order_replay_unchanged();
  std::printf("=== all replay-order tests passed ===\n");
  return 0;
}
