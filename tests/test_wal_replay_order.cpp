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
#include "test_temp_dir.h"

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
  static minkv_test::ScopedTempDir root("wal_order");
  const std::string dir = root.child(name);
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

void case_truncated_tail_repair_and_continue() {
  const std::string rec_a =
      minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::PUT, "A", "va", 1));
  const std::string rec_b =
      minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::PUT, "B", "vb", 2));

  struct TailVariant {
    const char *name;
    std::string tail;
  };
  const TailVariant variants[] = {
      {"single_byte", std::string(1, '\x7f')},
      {"partial_len", rec_b.substr(0, 2)},
      {"partial_payload", rec_b.substr(0, 12)},
  };

  for (const auto &v : variants) {
    const std::string dir = fresh_dir(v.name);
    const std::string wal_path = dir + "/wal_1.log";
    {
      std::ofstream out(wal_path, std::ios::binary | std::ios::trunc);
      const std::string bytes = rec_a + v.tail;
      out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
      CHECK(out.good());
    }

    // 扫描应准确报告最后完整偏移与截断位置
    {
      minkv::db::WriteAheadLog scanner(dir, 1024 * 1024, 0);
      auto scan = scanner.scanFile(wal_path);
      CHECK(scan.status == minkv::db::WriteAheadLog::ParseStatus::kTruncated);
      CHECK(scan.entries.size() == 1);
      CHECK(scan.entries[0].key == "A");
      CHECK(scan.valid_bytes == rec_a.size());
      CHECK(scan.error_offset.has_value() && *scan.error_offset == rec_a.size());
    }

    // 恢复应自动截断并同步活动文件尾部，随后写入新键并关闭
    {
      Cache cache(1024, 4);
      cache.enable_persistence(dir, 10);
      recover(dir, cache);
      CHECK(cache.get("A").value() == "va");
      CHECK(!cache.get("B").has_value());
      CHECK(std::filesystem::file_size(wal_path) == rec_a.size());

      cache.put("NEW", "after-repair");
    }

    // 第二次重启后，原键 A 与新键 NEW 均应可见，且 WAL 文件完全干净
    {
      minkv::db::WriteAheadLog scanner(dir, 1024 * 1024, 0);
      auto scan = scanner.scanFile(wal_path);
      CHECK(scan.status == minkv::db::WriteAheadLog::ParseStatus::kOk);
      CHECK(scan.entries.size() == 2);
    }
    {
      Cache cache(1024, 4);
      cache.enable_persistence(dir, 10);
      recover(dir, cache);
      CHECK(cache.get("A").value() == "va");
      CHECK(cache.get("NEW").value() == "after-repair");
      CHECK(!cache.get("B").has_value());
    }
  }
  std::printf("case truncated-tail-repair      ok\n");
}

void case_eviction_delete_complete_put_truncated() {
  const std::string dir = fresh_dir("eviction_half_tail");
  const std::string wal_path = dir + "/wal_1.log";
  const std::string rec_a =
      minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::PUT, "A", "va", 1));
  const std::string rec_b =
      minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::PUT, "B", "vb", 2));
  const std::string rec_del_b =
      minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::DELETE, "B", "", 3));
  const std::string rec_c =
      minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::PUT, "C", "vc", 4));

  {
    std::ofstream out(wal_path, std::ios::binary | std::ios::trunc);
    const std::string bytes = rec_a + rec_b + rec_del_b + rec_c.substr(0, rec_c.size() / 2);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    CHECK(out.good());
  }

  // 符合 T03 前缀 1 结果：仅保留 A，B 已被 DELETE，半截 C 被截断清理
  {
    Cache cache(2, 1);
    cache.enable_persistence(dir, 10);
    recover(dir, cache);
    CHECK(cache.size() == 1);
    CHECK(cache.get("A").value() == "va");
    CHECK(!cache.get("B").has_value());
    CHECK(!cache.get("C").has_value());

    cache.put("D", "vd");
  }

  // 第二次重启后 A 和新键 D 均可见
  {
    Cache cache(2, 1);
    cache.enable_persistence(dir, 10);
    recover(dir, cache);
    CHECK(cache.size() == 2);
    CHECK(cache.get("A").value() == "va");
    CHECK(cache.get("D").value() == "vd");
    CHECK(!cache.get("B").has_value());
    CHECK(!cache.get("C").has_value());
  }
  std::printf("case eviction-delete-half-put   ok\n");
}

void case_tail_repair_fsync_failure_blocks_append() {
  const std::string dir = fresh_dir("repair_fsync_fail");
  const std::string wal_path = dir + "/wal_1.log";
  const std::string rec_a =
      minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::PUT, "A", "va", 1));
  {
    std::ofstream out(wal_path, std::ios::binary | std::ios::trunc);
    const std::string bytes = rec_a + std::string(2, '\x2a');
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    CHECK(out.good());
  }

  // 1. 恢复阶段尾部修复 fsync 失败：恢复必须失败，且不允许继续写入
  {
    Cache cache(16, 1);
    cache.enable_persistence(dir, 10);
    cache.set_wal_tail_repair_fsync_for_test([](int) { return -1; });
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    Manager mgr(&cache, cfg);
    CHECK(!mgr.recover_from_disk());
    const std::string err = mgr.last_recovery_error();
    CHECK(err.find("wal_1.log") != std::string::npos);
    CHECK(err.find("valid_bytes=" + std::to_string(rec_a.size())) != std::string::npos);

    bool threw = false;
    try {
      cache.put("blocked", "v");
    } catch (const std::logic_error &) {
      threw = true;
    }
    CHECK(threw);
  }

  // 2. 独立 WriteAheadLog 在修复未同步成功前也拒绝 append
  {
    std::ofstream out(wal_path, std::ios::binary | std::ios::trunc);
    const std::string bytes = rec_a + std::string(2, '\x2a');
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    CHECK(out.good());
  }
  {
    minkv::db::WriteAheadLog wal(dir, 1024 * 1024, 0);
    wal.set_tail_repair_fsync_for_test([](int) { return -1; });
    CHECK(!wal.append(entry(LogEntry::PUT, "X", "vx", 2)));
  }

  std::printf("case tail-repair-fsync-fail     ok\n");
}

void case_unrecoverable_corrupt_tail_reports_file_and_offset() {
  const std::string dir = fresh_dir("corrupt_length");
  const std::string wal_path = dir + "/wal_1.log";
  const std::string rec_a =
      minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::PUT, "A", "va", 1));
  const std::string zero_len(4, '\0'); // entry_size == 0 -> 长度损坏而非截断
  const size_t expected_size = rec_a.size() + zero_len.size();
  {
    std::ofstream out(wal_path, std::ios::binary | std::ios::trunc);
    const std::string bytes = rec_a + zero_len;
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    CHECK(out.good());
  }

  Cache cache(16, 1);
  cache.enable_persistence(dir, 10);
  Manager::CheckpointConfig cfg;
  cfg.data_dir = dir;
  cfg.auto_cleanup = false;
  Manager mgr(&cache, cfg);

  CHECK(!mgr.recover_from_disk());
  const std::string err = mgr.last_recovery_error();
  CHECK(err.find("wal_1.log") != std::string::npos);
  CHECK(err.find("valid_bytes=" + std::to_string(rec_a.size())) != std::string::npos);
  // 不可确认完整性时保留原始证据，不得截断原文件
  CHECK(std::filesystem::file_size(wal_path) == expected_size);
  std::printf("case corrupt-tail-reports-info  ok\n");
}

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== WAL replay must follow LSN order ===\n");
  case_delete_supersedes_earlier_put();
  case_latest_write_wins();
  case_in_order_replay_unchanged();
  case_truncated_tail_repair_and_continue();
  case_eviction_delete_complete_put_truncated();
  case_tail_repair_fsync_failure_blocks_append();
  case_unrecoverable_corrupt_tail_reports_file_and_offset();
  std::printf("=== all replay-order tests passed ===\n");
  return 0;
}
