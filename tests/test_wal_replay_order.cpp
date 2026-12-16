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

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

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
      minkv::db::WriteAheadLog scanner(dir);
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
      minkv::db::WriteAheadLog scanner(dir);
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
    const std::string bytes =
        rec_a + rec_b + rec_del_b + rec_c.substr(0, rec_c.size() / 2);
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

  // 1. 恢复阶段尾部修复 fsync 失败：恢复必须失败，保留完整前缀，禁止续写，
  //    同一实例与重开实例在持续注入失败时即便重扫 kOk 仍必须拒绝，解除注入后重试成功。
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

    // 截断后完整前缀必须逐字节保留
    {
      std::ifstream in(wal_path, std::ios::binary);
      std::string content((std::istreambuf_iterator<char>(in)),
                          std::istreambuf_iterator<char>());
      CHECK(content == rec_a);
    }

    auto assert_write_blocked = [](Cache &c) {
      bool threw = false;
      try {
        c.put("blocked", "v");
      } catch (const std::logic_error &) {
        threw = true;
      }
      CHECK(threw);
    };
    assert_write_blocked(cache);

    // 同一实例重扫此时已为 kOk，但持续注入同步失败时仍必须拒绝恢复和续写
    CHECK(!mgr.recover_from_disk());
    assert_write_blocked(cache);
    cache.disable_persistence();
  }

  // 跨实例重开且继续注入同步失败：即使文件已为 kOk 仍不可放行
  {
    Cache cache(16, 1);
    cache.enable_persistence(dir, 10);
    cache.set_wal_tail_repair_fsync_for_test([](int) { return -1; });
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    Manager mgr(&cache, cfg);
    CHECK(!mgr.recover_from_disk());

    bool threw = false;
    try {
      cache.put("blocked2", "v");
    } catch (const std::logic_error &) {
      threw = true;
    }
    CHECK(threw);

    // 撤销失败注入，改用计数真实 fsync -> 恢复成功，仅同步 1 次
    int sync_calls = 0;
    cache.set_wal_tail_repair_fsync_for_test([&](int fd) {
      ++sync_calls;
      return ::fsync(fd);
    });
    CHECK(mgr.recover_from_disk());
    CHECK(sync_calls == 1);
    CHECK(cache.get("A").value() == "va");
    cache.put("B", "vb");
    cache.disable_persistence();
  }

  // 重开确认 A 与 B 均持久化
  {
    Cache cache(16, 1);
    cache.enable_persistence(dir, 10);
    recover(dir, cache);
    CHECK(cache.get("A").value() == "va");
    CHECK(cache.get("B").value() == "vb");
    cache.disable_persistence();
  }

  // 2. 仅含残片截断至 0 字节的跨实例重试：0 字节 WAL 不得绕过恢复与 fsync
  {
    const std::string zero_dir = fresh_dir("repair_truncate_to_zero");
    const std::string zero_wal = zero_dir + "/wal_1.log";
    {
      std::ofstream out(zero_wal, std::ios::binary | std::ios::trunc);
      out.write("\x1a\x2b", 2);
      CHECK(out.good());
    }
    {
      Cache cache(16, 1);
      cache.enable_persistence(zero_dir, 10);
      cache.set_wal_tail_repair_fsync_for_test([](int) { return -1; });
      Manager::CheckpointConfig cfg;
      cfg.data_dir = zero_dir;
      cfg.auto_cleanup = false;
      Manager mgr(&cache, cfg);
      CHECK(!mgr.recover_from_disk());
      CHECK(std::filesystem::file_size(zero_wal) == 0);
      cache.disable_persistence();
    }
    // 跨实例重开 0 字节 WAL：在启用前注入 fsync 失败时，enable_persistence 必须拒绝放行；
    // 撤销失败注入后，启用时完成 1 次真实 fsync 并允许后续写入。
    {
      Cache cache(16, 1);
      cache.set_wal_tail_repair_fsync_for_test([](int) { return -1; });
      bool enable_threw = false;
      try {
        cache.enable_persistence(zero_dir, 10);
      } catch (const std::runtime_error &) {
        enable_threw = true;
      }
      CHECK(enable_threw);
      CHECK(!cache.is_persistence_enabled());

      int sync_calls = 0;
      cache.set_wal_tail_repair_fsync_for_test([&](int fd) {
        ++sync_calls;
        return ::fsync(fd);
      });
      cache.enable_persistence(zero_dir, 10);
      CHECK(sync_calls == 1);
      cache.put("B", "vb");
      cache.disable_persistence();
    }
    {
      Cache cache(16, 1);
      cache.enable_persistence(zero_dir, 10);
      recover(zero_dir, cache);
      CHECK(cache.get("B").value() == "vb");
      cache.disable_persistence();
    }
  }

  // 3. 空目录与纯快照目录（无 WAL 文件）：严格读取跳过 WAL 同步且不创建占位 WAL
  {
    const std::string empty_dir = fresh_dir("strict_no_wal");
    minkv::db::WriteAheadLog scanner(empty_dir);
    int sync_calls = 0;
    scanner.set_tail_repair_fsync_for_test([&](int fd) {
      ++sync_calls;
      return ::fsync(fd);
    });
    std::vector<LogEntry> entries;
    std::string err;
    CHECK(scanner.read_after_snapshot_strict(0, entries, &err));
    CHECK(entries.empty());
    CHECK(sync_calls == 0);
    CHECK(scanner.list_wal_files().empty());
  }

  // 4. 只读扫描不存在路径不创建目录/文件；直接 enable_persistence 创建多级目录并落盘；
  //    兼容历史 LogEntry::SNAPSHOT (opcode 3) 解析。
  {
    const std::string missing_dir = fresh_dir("nonexistent_probe") + "/nested/deep";
    CHECK(!std::filesystem::exists(missing_dir));
    minkv::db::WriteAheadLog scanner(missing_dir);
    CHECK(scanner.list_wal_files().empty());
    CHECK(!std::filesystem::exists(missing_dir));

    // 直接使用 ShardedCache::enable_persistence 启用不存在的多级目录（不构造
    // CheckpointManager）
    Cache direct_cache(16, 1);
    direct_cache.enable_persistence(missing_dir, 10);
    direct_cache.put("direct_k", "direct_v");
    direct_cache.disable_persistence();
    CHECK(std::filesystem::is_directory(missing_dir));

    minkv::db::WriteAheadLog verify_scanner(missing_dir);
    const auto files = verify_scanner.list_wal_files();
    CHECK(files.size() == 1);
    auto scan = verify_scanner.scanFile(files[0]);
    CHECK(scan.status == minkv::db::WriteAheadLog::ParseStatus::kOk);
    CHECK(scan.entries.size() == 1);
    CHECK(scan.entries[0].key == "direct_k" && scan.entries[0].value == "direct_v");
  }
  {
    const std::string snap_op_dir = fresh_dir("legacy_snapshot_op");
    std::filesystem::create_directories(snap_op_dir);
    const std::string snap_wal = snap_op_dir + "/wal_1.log";
    const std::string snap_rec =
        minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::SNAPSHOT, "", "", 1));
    const std::string put_rec =
        minkv::db::WriteAheadLog::serialize_entry(entry(LogEntry::PUT, "k", "v", 2));
    {
      std::ofstream out(snap_wal, std::ios::binary | std::ios::trunc);
      out.write(snap_rec.data(), static_cast<std::streamsize>(snap_rec.size()));
      out.write(put_rec.data(), static_cast<std::streamsize>(put_rec.size()));
      CHECK(out.good());
    }
    minkv::db::WriteAheadLog scanner(snap_op_dir);
    auto scan = scanner.scanFile(snap_wal);
    CHECK(scan.status == minkv::db::WriteAheadLog::ParseStatus::kOk);
    CHECK(scan.entries.size() == 2);
    CHECK(scan.entries[0].op == LogEntry::SNAPSHOT);

    std::vector<LogEntry> strict_entries;
    std::string err;
    CHECK(scanner.read_after_snapshot_strict(0, strict_entries, &err));
    CHECK(strict_entries.size() == 2);
    CHECK(strict_entries[0].op == LogEntry::SNAPSHOT);
    CHECK(strict_entries[1].op == LogEntry::PUT && strict_entries[1].key == "k");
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

void case_concurrent_lsn_allocation() {
  Cache cache(16, 1);
  CHECK(cache.current_lsn() == 0 && cache.next_lsn() == 1);
  CHECK(cache.current_lsn() == 1 && cache.current_lsn() == 1);
  constexpr size_t workers = 4, per_worker = 1024;
  std::vector<uint64_t> numbers(workers * per_worker);
  std::vector<std::thread> threads;
  for (size_t t = 0; t < workers; ++t) {
    threads.emplace_back([&, t] {
      for (size_t i = 0; i < per_worker; ++i) {
        numbers[t * per_worker + i] = cache.next_lsn();
      }
    });
  }
  for (auto &thread : threads) {
    thread.join();
  }
  std::sort(numbers.begin(), numbers.end());
  for (size_t i = 0; i < numbers.size(); ++i) {
    CHECK(numbers[i] == i + 2);
  }
  CHECK(cache.current_lsn() == numbers.back());
}

void case_directory_and_lsn_boundaries() {
  const auto dir = fresh_dir("wal_paths") + "/";
  std::ofstream(dir + "wal_x.log").close();
  std::ofstream(dir + "wal_9backup.log").close();
  Cache cache(16, 1);
  cache.enable_persistence(dir, 10000);
  for (int i = 0; i < 10; ++i) {
    cache.put("k" + std::to_string(i), i == 0 ? "" : "v");
  }
  // Shutdown must drain pending writes without waiting for the ten-second deadline.
  const auto start = std::chrono::steady_clock::now();
  cache.disable_persistence();
  CHECK(std::chrono::steady_clock::now() - start < std::chrono::seconds(2));

  minkv::db::WriteAheadLog wal(dir);
  CHECK(wal.list_wal_files().size() == 1);
  CHECK(wal.current_wal_path() == dir + "wal_1.log");
  const auto scan = wal.scanFile(wal.current_wal_path());
  CHECK(scan.status == minkv::db::WriteAheadLog::ParseStatus::kOk);
  CHECK(scan.entries.size() == 10);
  CHECK(scan.entries[0].op == LogEntry::PUT && scan.entries[0].key == "k0");
  CHECK(scan.entries[0].value.empty() && scan.entries[0].lsn != 0);
  std::vector<LogEntry> after;
  CHECK(wal.read_after_snapshot_strict(scan.entries[4].lsn, after));
  CHECK(after.size() == 5);
  for (size_t i = 0; i < after.size(); ++i) {
    CHECK(after[i].lsn == scan.entries[i + 5].lsn);
  }
  Cache reopened(16, 1);
  reopened.enable_persistence(dir, 1);
  recover(dir, reopened);
  CHECK(reopened.size() == 10 && reopened.get("k0").value() == "");
  reopened.disable_persistence();
}

void case_missing_active_wal() {
  const auto dir = fresh_dir("missing_active");
  append_record(LogEntry::PUT, "k", "value", 7);
  write_wal(dir);
  Cache cache(16, 1);
  cache.enable_persistence(dir, 1);
  Manager::CheckpointConfig config;
  config.data_dir = dir;
  Manager manager(&cache, config);
  const auto active = dir + "/wal_1.log";
  std::filesystem::rename(active, active + ".saved");
  CHECK(!manager.recover_from_disk());
  CHECK(cache.size() == 0 && cache.current_lsn() == 0);
  bool rejected = false;
  try {
    cache.put("bad", "write");
  } catch (const std::logic_error &) {
    rejected = true;
  }
  CHECK(rejected);
  // A malformed WAL entry must not be silently omitted from the file list.
  std::filesystem::create_directory(active);
  CHECK(!manager.recover_from_disk());
  std::filesystem::rename(active, active + ".invalid");
  std::filesystem::rename(active + ".saved", active);
  const auto snapshots = dir + "/snapshots";
  std::filesystem::rename(snapshots, snapshots + ".saved");
  std::ofstream(snapshots).close();
  CHECK(!manager.recover_from_disk());
  std::filesystem::rename(snapshots, snapshots + ".invalid");
  std::filesystem::rename(snapshots + ".saved", snapshots);
  CHECK(manager.recover_from_disk());
  CHECK(cache.get("k").value() == "value" && cache.current_lsn() == 7);
  cache.disable_persistence();
}

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== WAL replay must follow LSN order ===\n");
  case_concurrent_lsn_allocation();
  case_directory_and_lsn_boundaries();
  case_missing_active_wal();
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
