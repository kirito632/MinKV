/**
 * @file test_eviction_durability.cpp
 * @brief A capacity eviction must not come back after a restart.
 *
 * Before this, only explicit remove() left a DELETE in the WAL. A key pushed out
 * by the LRU was still present in the WAL (and in an older snapshot), so a
 * restart restored it -- and it could then evict a key that was still live.
 *
 * The three removal paths are treated differently on purpose:
 *   - explicit remove  -> already logged by remove();
 *   - TTL expiry       -> the PUT record carries the absolute expiry, so replay
 *                         drops it; logging a DELETE would be redundant;
 *   - capacity eviction-> the only path with no durable trace, now logged.
 *
 * Recovery here uses a larger capacity than the writer did, so a missing DELETE
 * cannot be masked by the recovery pass evicting the same keys again.
 */

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "base/serializer.h"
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
  static minkv_test::ScopedTempDir root("evict");
  const std::string dir = root.child(name);
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  return dir;
}

void sleep_ms(int ms) {
  std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

std::vector<LogEntry> scan_dir_after_lsn(const std::string &dir, uint64_t after_lsn) {
  minkv::db::WriteAheadLog scanner(dir);
  std::vector<LogEntry> out;
  for (const auto &path : scanner.list_wal_files()) {
    auto scan = scanner.scanFile(path);
    CHECK(scan.status == minkv::db::WriteAheadLog::ParseStatus::kOk);
    for (auto &entry : scan.entries) {
      if (entry.lsn > after_lsn) {
        out.push_back(std::move(entry));
      }
    }
  }
  return out;
}

size_t count_deletes_in_dir(const std::string &dir) {
  size_t deletes = 0;
  for (const auto &entry : scan_dir_after_lsn(dir, 0)) {
    if (entry.op == LogEntry::DELETE) {
      ++deletes;
    }
  }
  return deletes;
}

/// Recover into a much larger cache so replay cannot hide a missing DELETE.
template <typename F>
void restart_roomy(const std::string &dir, F &&check) {
  Cache cache(4096, 1);
  cache.enable_persistence(dir, 10);
  Manager::CheckpointConfig config;
  config.data_dir = dir;
  config.auto_cleanup = false;
  Manager manager(&cache, config);
  CHECK(manager.recover_from_disk());
  check(cache);
}

void case_eviction_not_resurrected() {
  const std::string dir = fresh_dir("evicted");
  {
    Cache cache(50, 1); // 50 keys, single shard -> deterministic LRU
    cache.enable_persistence(dir, 10);
    for (int i = 0; i < 50; ++i) {
      cache.put("k" + std::to_string(i), "value");
    }
    for (int i = 0; i < 10; ++i) {
      cache.put("n" + std::to_string(i), "value"); // evicts k0..k9
    }
    cache.disable_persistence();
    CHECK(count_deletes_in_dir(dir) == 10); // one per eviction, no more
  }
  restart_roomy(dir, [](Cache &cache) {
    for (int i = 0; i < 10; ++i) {
      CHECK(!cache.get("k" + std::to_string(i)).has_value()); // would be the bug
    }
    for (int i = 10; i < 50; ++i) {
      CHECK(cache.get("k" + std::to_string(i)).has_value());
    }
    for (int i = 0; i < 10; ++i) {
      CHECK(cache.get("n" + std::to_string(i)).has_value());
    }
  });
  std::printf("case eviction-not-resurrected    ok\n");
}

void case_expiry_writes_no_delete() {
  const std::string dir = fresh_dir("expiry");
  {
    Cache cache(1024, 1);
    cache.enable_persistence(dir, 10);
    cache.put("ttl", "value", 40);
    sleep_ms(120);
    CHECK(!cache.get("ttl").has_value()); // lazy expiry removes it
    cache.disable_persistence();
    CHECK(count_deletes_in_dir(dir) == 0); // and writes no DELETE
  }
  restart_roomy(dir, [](Cache &cache) { CHECK(!cache.get("ttl").has_value()); });
  std::printf("case expiry-writes-no-delete     ok\n");
}

void case_explicit_remove_writes_one_delete() {
  const std::string dir = fresh_dir("remove");
  Cache cache(1024, 1);
  cache.enable_persistence(dir, 10);
  cache.put("gone", "value");
  CHECK(cache.remove("gone"));
  cache.disable_persistence();
  CHECK(count_deletes_in_dir(dir) == 1); // logged once, not twice
  std::printf("case explicit-remove-once        ok\n");
}

void case_evict_then_reput_keeps_new_value() {
  const std::string dir = fresh_dir("reput");
  {
    Cache cache(50, 1);
    cache.enable_persistence(dir, 10);
    for (int i = 0; i < 50; ++i) {
      cache.put("k" + std::to_string(i), "old");
    }
    cache.put("n0", "value");           // evicts k0
    cache.put("k0", "brand-new-value"); // k0 comes back; evicts k1
    cache.disable_persistence();
    CHECK(count_deletes_in_dir(dir) == 2);
  }
  restart_roomy(dir, [](Cache &cache) {
    const auto value = cache.get("k0");
    CHECK(value.has_value());
    CHECK(*value == "brand-new-value"); // the DELETE must not win over the PUT
    CHECK(!cache.get("k1").has_value());
    CHECK(cache.get("n0").has_value());
  });
  std::printf("case evict-then-reput            ok\n");
}

template <typename K, typename V>
void run_cap2_eviction_and_double_recovery(const std::string &dir,
                                           const K &kA,
                                           const V &vA,
                                           const K &kB,
                                           const V &vB,
                                           const K &kC,
                                           const V &vC,
                                           const K &kD,
                                           const V &vD,
                                           bool use_update_in_place,
                                           const char *label) {
  using TypedCache = minkv::db::ShardedCache<K, V>;
  using TypedManager = minkv::db::SimpleCheckpointManager<K, V>;

  uint64_t max_lsn_before_restart = 0;
  size_t wal_count_before_restart = 0;

  {
    TypedCache cache(2, 1);
    cache.enable_persistence(dir, 10);
    cache.put(kA, vA);
    cache.put(kB, vB);
    // Read A so A is promoted to MRU and B becomes the LRU victim.
    auto got_a = cache.get(kA);
    CHECK(got_a.has_value() && *got_a == vA);

    if (use_update_in_place) {
      auto inserted = cache.update_in_place(kC, [&](const std::optional<V> &cur) -> V {
        CHECK(!cur.has_value());
        return vC;
      });
      CHECK(inserted == vC);
    } else {
      cache.put(kC, vC);
    }

    cache.disable_persistence();
    auto entries = scan_dir_after_lsn(dir, 0);
    // Expect exact sequence: PUT A, PUT B, DELETE B, PUT C (no duplicate DELETE).
    CHECK(entries.size() == 4);
    CHECK(entries[0].op == LogEntry::PUT);
    CHECK(entries[1].op == LogEntry::PUT);
    CHECK(entries[2].op == LogEntry::DELETE);
    CHECK(entries[3].op == LogEntry::PUT);
    CHECK(entries[2].key == minkv::Serializer<K>::serialize(kB));
    CHECK(entries[3].key == minkv::Serializer<K>::serialize(kC));
    CHECK(entries[2].lsn < entries[3].lsn);

    max_lsn_before_restart = entries.back().lsn;
    wal_count_before_restart = entries.size();
  }

  // Recover twice from the exact same disk state; neither recovery may append WAL.
  for (int attempt = 0; attempt < 2; ++attempt) {
    TypedCache cache(2, 1);
    cache.enable_persistence(dir, 10);
    typename TypedManager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    TypedManager mgr(&cache, cfg);
    CHECK(mgr.recover_from_disk());

    CHECK(cache.size() == 2);
    auto a = cache.get(kA);
    auto b = cache.get(kB);
    auto c = cache.get(kC);
    CHECK(a.has_value() && *a == vA);
    CHECK(!b.has_value());
    CHECK(c.has_value() && *c == vC);

    auto after_entries = scan_dir_after_lsn(dir, 0);
    CHECK(after_entries.size() == wal_count_before_restart);
    CHECK(cache.current_lsn() == max_lsn_before_restart);

    if (attempt == 1) {
      // First new write after recovery must receive LSN > original max LSN.
      cache.put(kD, vD);
      cache.disable_persistence();
      auto post_write = scan_dir_after_lsn(dir, max_lsn_before_restart);
      CHECK(!post_write.empty());
      for (const auto &e : post_write) {
        CHECK(e.lsn > max_lsn_before_restart);
      }
    }
  }

  std::printf("case cap2-%-26s ok\n", label);
}

void case_cap2_string_and_int_eviction() {
  run_cap2_eviction_and_double_recovery<std::string, std::string>(
      fresh_dir("cap2_str_put"),
      "A",
      "va",
      "B",
      "vb",
      "C",
      "vc",
      "D",
      "vd",
      false,
      "string-put");
  run_cap2_eviction_and_double_recovery<std::string, std::string>(
      fresh_dir("cap2_str_uip"),
      "A",
      "va",
      "B",
      "vb",
      "C",
      "vc",
      "D",
      "vd",
      true,
      "string-update_in_place");
  run_cap2_eviction_and_double_recovery<int, int>(
      fresh_dir("cap2_int_put"), 1, 100, 2, 200, 3, 300, 4, 400, false, "int-put");
  run_cap2_eviction_and_double_recovery<int, int>(fresh_dir("cap2_int_uip"),
                                                  1,
                                                  100,
                                                  2,
                                                  200,
                                                  3,
                                                  300,
                                                  4,
                                                  400,
                                                  true,
                                                  "int-update_in_place");
}

// Crash prefix boundaries for [PUT A, PUT B] + 0/1/2 of [DELETE B, PUT C].
void case_eviction_crash_prefixes() {
  auto make_entry =
      [](LogEntry::OpType op, const std::string &k, const std::string &v, uint64_t lsn) {
        LogEntry e;
        e.op = op;
        e.key = k;
        e.value = v;
        e.timestamp_ms = 1700000000000LL + static_cast<int64_t>(lsn);
        e.lsn = lsn;
        return minkv::db::WriteAheadLog::serialize_entry(e);
      };

  const std::string base =
      make_entry(LogEntry::PUT, "A", "va", 1) + make_entry(LogEntry::PUT, "B", "vb", 2);
  const std::string del_b = make_entry(LogEntry::DELETE, "B", "", 3);
  const std::string put_c = make_entry(LogEntry::PUT, "C", "vc", 4);

  auto check_prefix = [&](const char *name,
                          const std::string &wal_bytes,
                          bool expect_a,
                          bool expect_b,
                          bool expect_c) {
    const std::string dir = fresh_dir(name);
    std::filesystem::create_directories(dir);
    {
      std::ofstream out(dir + "/wal_1.log", std::ios::binary | std::ios::trunc);
      out.write(wal_bytes.data(), static_cast<std::streamsize>(wal_bytes.size()));
    }
    Cache cache(2, 1);
    cache.enable_persistence(dir, 10);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    Manager mgr(&cache, cfg);
    CHECK(mgr.recover_from_disk());
    CHECK(cache.get("A").has_value() == expect_a);
    CHECK(cache.get("B").has_value() == expect_b);
    CHECK(cache.get("C").has_value() == expect_c);
  };

  check_prefix("prefix_0", base, true, true, false);
  check_prefix("prefix_1", base + del_b, true, false, false);
  check_prefix("prefix_2", base + del_b + put_c, true, false, true);
  std::printf("case eviction-crash-prefixes     ok\n");
}

// Rollback invariants on callback throw, WAL enqueue failure, and expired slot reuse.
void case_write_prepare_rollback_and_expired_reuse() {
  const std::string dir = fresh_dir("prepare_rollback");
  Cache cache(2, 1);
  cache.enable_persistence(dir, 10);

  // 1. Live key: callback throw and WAL enqueue failure must leave value & LRU intact.
  cache.put("A", "va", 5000);
  cache.put("B", "vb");
  CHECK(cache.get("A").value() == "va"); // A is MRU, B is LRU victim

  bool threw = false;
  try {
    cache.update_in_place("A", [](const std::optional<std::string> &cur) -> std::string {
      CHECK(cur.has_value() && *cur == "va");
      throw std::runtime_error("cb fail");
    });
  } catch (const std::runtime_error &) {
    threw = true;
  }
  CHECK(threw);
  CHECK(cache.get("A").value() == "va");
  CHECK(cache.size() == 2);

  // 2. Full shard new key: WAL enqueue failure must not evict B or insert C.
  cache.fail_next_wal_enqueue_for_test();
  threw = false;
  try {
    cache.put("C", "vc");
  } catch (const std::runtime_error &) {
    threw = true;
  }
  CHECK(threw);
  CHECK(cache.size() == 2);
  CHECK(cache.get("A").value() == "va");
  CHECK(cache.get("B").value() == "vb");
  CHECK(!cache.get("C").has_value());

  // Same for update_in_place on full shard.
  cache.fail_next_wal_enqueue_for_test();
  threw = false;
  try {
    cache.update_in_place("C", [](const std::optional<std::string> &cur) -> std::string {
      CHECK(!cur.has_value());
      return "vc";
    });
  } catch (const std::runtime_error &) {
    threw = true;
  }
  CHECK(threw);
  CHECK(cache.size() == 2);
  CHECK(!cache.get("C").has_value());

  // 3. Expired slot reuse: expired A seen as nullopt in callback, reuses slot without
  //    evicting B.
  cache.put("A", "short", 30);
  sleep_ms(80);
  // First fail WAL enqueue on expired slot reuse: B must remain untouched.
  cache.fail_next_wal_enqueue_for_test();
  threw = false;
  try {
    cache.update_in_place("A", [](const std::optional<std::string> &cur) -> std::string {
      CHECK(!cur.has_value());
      return "reborn";
    });
  } catch (const std::runtime_error &) {
    threw = true;
  }
  CHECK(threw);
  CHECK(cache.get("B").value() == "vb");

  // Now succeed: A reuses its slot, B is NOT evicted!
  auto reborn = cache.update_in_place(
      "A", [](const std::optional<std::string> &cur) -> std::string {
        CHECK(!cur.has_value());
        return "reborn";
      });
  CHECK(reborn == "reborn");
  CHECK(cache.size() == 2);
  CHECK(cache.get("A").value() == "reborn");
  CHECK(cache.get("B").value() == "vb");

  std::printf("case prepare-rollback-reuse      ok\n");
}

// Recovery into undersized shard must reject publish, report shard & required
// capacity, preserve original cache state, and succeed after increasing capacity.
void case_recovery_over_capacity_and_retry() {
  const std::string dir = fresh_dir("over_capacity");
  {
    Cache writer(4, 1);
    writer.enable_persistence(dir, 10);
    writer.put("k1", "v1");
    writer.put("k2", "v2");
    writer.put("k3", "v3");
    sleep_ms(60);
  }

  // Attempt recovery into capacity-2 cache containing sentinel key.
  {
    Cache small(2, 1);
    small.put("sentinel", "keep_me");
    small.enable_persistence(dir, 10);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    Manager mgr(&small, cfg);

    CHECK(!mgr.recover_from_disk());
    const std::string err = mgr.last_recovery_error();
    CHECK(err.find("Shard 0") != std::string::npos);
    CHECK(err.find("required=3") != std::string::npos);
    CHECK(err.find("capacity=2") != std::string::npos);

    // Original state must be preserved untouched.
    CHECK(small.size() == 1);
    CHECK(small.get("sentinel").value() == "keep_me");
    CHECK(!small.get("k1").has_value());
  }

  // Retry with capacity 3 -> succeeds cleanly.
  {
    Cache roomy(3, 1);
    roomy.enable_persistence(dir, 10);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    Manager mgr(&roomy, cfg);
    CHECK(mgr.recover_from_disk());
    CHECK(roomy.size() == 3);
    CHECK(roomy.get("k1").value() == "v1");
    CHECK(roomy.get("k2").value() == "v2");
    CHECK(roomy.get("k3").value() == "v3");
  }

  std::printf("case recovery-over-capacity      ok\n");
}

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== eviction durability ===\n");
  case_eviction_not_resurrected();
  case_expiry_writes_no_delete();
  case_explicit_remove_writes_one_delete();
  case_evict_then_reput_keeps_new_value();
  case_cap2_string_and_int_eviction();
  case_eviction_crash_prefixes();
  case_write_prepare_rollback_and_expired_reuse();
  case_recovery_over_capacity_and_retry();
  std::printf("=== all eviction durability tests passed ===\n");
  return 0;
}
