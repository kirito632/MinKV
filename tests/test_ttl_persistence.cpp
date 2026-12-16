/**
 * @file test_ttl_persistence.cpp
 * @brief A TTL must survive a restart, and an entry that expired while the
 *        process was down must not come back.
 *
 * Before this, the WAL stored a plain PUT and the snapshot stored a plain value,
 * so every TTL entry was restored as a permanent one: the data that should have
 * expired was resurrected and the cache only grew.
 *
 * The formats now carry an absolute expiry. WAL records are told apart by their
 * footer length (v1 = 24 bytes, v2 = 32), so an old file still reads.
 */

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "core/lru_cache.h"
#include "core/minkv.h"
#include "core/sharded_cache.h"
#include "core/ttl_clock.h"
#include "persistence/checkpoint_manager.h"
#include "server/http_server.h"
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
  static minkv_test::ScopedTempDir root("ttl");
  const std::string dir = root.child(name);
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  return dir;
}

Manager::CheckpointConfig config_for(const std::string &dir) {
  Manager::CheckpointConfig config;
  config.data_dir = dir;
  config.auto_cleanup = false;
  return config;
}

void sleep_ms(int ms) {
  std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

/// Reopen the directory in a brand new cache and hand it to `check`.
template <typename F>
void restart(const std::string &dir, F &&check) {
  Cache cache(4096, 4);
  cache.enable_persistence(dir, 10);
  Manager manager(&cache, config_for(dir));
  CHECK(manager.recover_from_disk());
  check(cache);
}

/// v1 WAL record: footer is [timestamp(8)][lsn(8)][checksum(4)], no expiry.
std::string v1_record(const std::string &key, const std::string &value, uint64_t lsn) {
  LogEntry entry;
  entry.op = LogEntry::PUT;
  entry.key = key;
  entry.value = value;
  entry.timestamp_ms = 1700000000000LL;
  entry.lsn = lsn;

  std::string body;
  body.push_back(static_cast<char>(entry.op));
  const uint32_t key_len = static_cast<uint32_t>(key.size());
  body.append(reinterpret_cast<const char *>(&key_len), sizeof(key_len));
  body += key;
  const uint32_t value_len = static_cast<uint32_t>(value.size());
  body.append(reinterpret_cast<const char *>(&value_len), sizeof(value_len));
  body += value;
  body.append(reinterpret_cast<const char *>(&entry.timestamp_ms),
              sizeof(entry.timestamp_ms));
  body.append(reinterpret_cast<const char *>(&entry.lsn), sizeof(entry.lsn));
  const uint32_t checksum = entry.compute_checksum();
  body.append(reinterpret_cast<const char *>(&checksum), sizeof(checksum));

  const uint32_t size = static_cast<uint32_t>(body.size());
  std::string out(reinterpret_cast<const char *>(&size), sizeof(size));
  out += body;
  return out;
}

void case_ttl_survives_restart() {
  const std::string dir = fresh_dir("survives");
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    cache.put("ttl", "v", 60000);
    cache.put("forever", "v", 0);
  }
  restart(dir, [](Cache &cache) {
    CHECK(cache.get("ttl").has_value());
    CHECK(cache.get("forever").has_value());
  });
  std::printf("case ttl-survives-restart        ok\n");
}

void case_expired_while_down_is_dropped() {
  const std::string dir = fresh_dir("expired_down");
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    cache.put("short", "v", 120);
    cache.put("forever", "v", 0);
  }
  sleep_ms(200); // expires while nothing is running
  restart(dir, [](Cache &cache) {
    CHECK(!cache.get("short").has_value()); // must not come back
    CHECK(cache.get("forever").has_value());
  });
  std::printf("case expired-while-down-dropped   ok\n");
}

void case_ttl_restored_as_remaining_time() {
  const std::string dir = fresh_dir("remaining");
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    cache.put("k", "v", 500);
  }
  restart(dir, [](Cache &cache) {
    CHECK(cache.get("k").has_value()); // still alive right after recovery
    sleep_ms(650);
    CHECK(!cache.get("k").has_value()); // ... and the restored TTL still fires
  });
  std::printf("case ttl-restored-as-remaining    ok\n");
}

void case_snapshot_carries_ttl() {
  const std::string dir = fresh_dir("snapshot");
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    Manager manager(&cache, config_for(dir));
    cache.put("k", "v", 500);
    cache.put("forever", "v", 0);
    CHECK(manager.checkpoint_now()); // the snapshot now holds the expiry
  }
  restart(dir, [](Cache &cache) {
    CHECK(cache.get("k").has_value());
    CHECK(cache.get("forever").has_value());
    sleep_ms(650);
    CHECK(!cache.get("k").has_value());
    CHECK(cache.get("forever").has_value());
  });
  std::printf("case snapshot-carries-ttl        ok\n");
}

void case_v1_wal_record_still_reads() {
  const std::string dir = fresh_dir("v1_wal");
  {
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    std::ofstream out(dir + "/wal_1.log", std::ios::binary | std::ios::trunc);
    const std::string bytes = v1_record("legacy", "old-value", 1);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  }
  restart(dir, [](Cache &cache) {
    const auto value = cache.get("legacy");
    CHECK(value.has_value());
    CHECK(*value == "old-value");
  });
  std::printf("case v1-wal-record-still-reads   ok\n");
}

/// v2 WAL record with explicit expire_at_ms and lsn for boundary/LSN tests.
std::string v2_record(const std::string &key,
                      const std::string &value,
                      uint64_t lsn,
                      int64_t expire_at_ms) {
  LogEntry entry;
  entry.op = LogEntry::PUT;
  entry.key = key;
  entry.value = value;
  entry.timestamp_ms = 1700000000000LL;
  entry.lsn = lsn;
  entry.expire_at_ms = expire_at_ms;
  return minkv::db::WriteAheadLog::serialize_entry(entry);
}

int64_t current_wall_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

void case_expired_overwrite_hides_wal_permanent() {
  const std::string dir = fresh_dir("expired_overwrite_wal");
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    cache.put("k", "permanent-old", 0);
    cache.put("keep", "forever", 0);
    cache.put("k", "short-new", 80);
  }
  sleep_ms(160);
  restart(dir, [](Cache &cache) {
    CHECK(!cache.get("k").has_value());
    const auto keep = cache.get("keep");
    CHECK(keep.has_value() && *keep == "forever");

    // 过期后再次写入新值，重启后应保持可见
    cache.put("k", "rewritten-after-expire", 0);
  });
  restart(dir, [](Cache &cache) {
    const auto k = cache.get("k");
    CHECK(k.has_value() && *k == "rewritten-after-expire");
    const auto keep = cache.get("keep");
    CHECK(keep.has_value() && *keep == "forever");
  });
  std::printf("case expired-overwrite-wal       ok\n");
}

std::vector<LogEntry> scan_wal_after_lsn(const std::string &dir, uint64_t after_lsn) {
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

void case_expired_overwrite_hides_snapshot_permanent() {
  const std::string dir = fresh_dir("expired_overwrite_snapshot");
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    Manager manager(&cache, config_for(dir));
    cache.put("k", "snapshot-permanent", 0);
    cache.put("keep", "forever", 0);
    CHECK(manager.checkpoint_now());
    cache.put("k", "short-after-snapshot", 80);
  }
  sleep_ms(160);
  restart(dir, [](Cache &cache) {
    CHECK(!cache.get("k").has_value());
    const auto keep = cache.get("keep");
    CHECK(keep.has_value() && *keep == "forever");
    cache.put("k", "after-snapshot-expire", 0);
  });
  restart(dir, [](Cache &cache) {
    const auto k = cache.get("k");
    CHECK(k.has_value() && *k == "after-snapshot-expire");
    const auto keep = cache.get("keep");
    CHECK(keep.has_value() && *keep == "forever");
  });
  std::printf("case expired-overwrite-snapshot  ok\n");
}

void case_expired_overwrite_boundary_lsn_and_rewrite() {
  const std::string dir = fresh_dir("expired_boundary_lsn");
  const int64_t now_ms = current_wall_ms();
  {
    std::error_code ec;
    std::filesystem::create_directories(dir, ec);
    std::ofstream out(dir + "/wal_1.log", std::ios::binary | std::ios::trunc);
    // LSN 1: 永久旧值；LSN 2: 恰好到期（expire_at_ms == now_ms，恢复时 <= now）
    const std::string r1 = v2_record("boundary", "old-perm", 1, 0);
    const std::string r2 = v2_record("boundary", "at-boundary", 2, now_ms);
    // LSN 3: 永久旧值；LSN 4: 已过期覆盖；LSN 5: 过期后再次写入永久新值
    const std::string r3 = v2_record("rewrite", "old-perm", 3, 0);
    const std::string r4 = v2_record("rewrite", "expired-mid", 4, now_ms - 10);
    const std::string r5 = v2_record("rewrite", "fresh-perm", 5, 0);
    // LSN 6: 永久键保留
    const std::string r6 = v2_record("zero_ttl", "stays", 6, 0);
    // LSN 10: 末尾是一条已过期 PUT，用来验证 max_lsn 依然推进到 10
    const std::string r7 = v2_record("tail_expired", "gone", 10, now_ms - 5);
    for (const auto &rec : {r1, r2, r3, r4, r5, r6, r7}) {
      out.write(rec.data(), static_cast<std::streamsize>(rec.size()));
    }
    CHECK(out.good());
  }

  // 略微推进墙钟确保 now_ms 边界已被覆盖
  sleep_ms(5);

  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    Manager manager(&cache, config_for(dir));
    CHECK(manager.recover_from_disk());

    CHECK(!cache.get("boundary").has_value());
    const auto rewrite = cache.get("rewrite");
    CHECK(rewrite.has_value() && *rewrite == "fresh-perm");
    const auto zero_ttl = cache.get("zero_ttl");
    CHECK(zero_ttl.has_value() && *zero_ttl == "stays");
    CHECK(!cache.get("tail_expired").has_value());

    // 恢复后的首次写入必须获得 > 10 的 LSN
    cache.put("post_recovery", "ok", 0);
  }

  {
    const auto after_entries = scan_wal_after_lsn(dir, 10);
    bool found_post = false;
    for (const auto &entry : after_entries) {
      if (entry.op == LogEntry::PUT && entry.key == "post_recovery") {
        CHECK(entry.lsn >= 11);
        found_post = true;
      }
    }
    CHECK(found_post);
  }

  restart(dir, [](Cache &cache) {
    CHECK(!cache.get("boundary").has_value());
    const auto rewrite = cache.get("rewrite");
    CHECK(rewrite.has_value() && *rewrite == "fresh-perm");
    const auto zero_ttl = cache.get("zero_ttl");
    CHECK(zero_ttl.has_value() && *zero_ttl == "stays");
    const auto post = cache.get("post_recovery");
    CHECK(post.has_value() && *post == "ok");
  });
  std::printf("case expired-boundary-lsn        ok\n");
}

struct ControlledClockState {
  static inline std::atomic<int64_t> steady_us {0};
  static inline std::atomic<int64_t> wall_us {0};

  static minkv::db::ttl::SteadyTimePoint steady_now() {
    return minkv::db::ttl::SteadyTimePoint(
        std::chrono::microseconds(steady_us.load(std::memory_order_acquire)));
  }

  static minkv::db::ttl::WallTimePoint wall_now() {
    return minkv::db::ttl::WallTimePoint(
        std::chrono::microseconds(wall_us.load(std::memory_order_acquire)));
  }

  static void set(int64_t s_us, int64_t w_us) {
    steady_us.store(s_us, std::memory_order_release);
    wall_us.store(w_us, std::memory_order_release);
  }
};

template <typename Fn>
bool throws_invalid_argument(Fn &&fn) {
  try {
    fn();
    return false;
  } catch (const std::invalid_argument &) {
    return true;
  }
}

void case_negative_and_overflow_ttl_rejected() {
  const std::string dir = fresh_dir("ttl_validation");
  constexpr int64_t kOverflowTtl = std::numeric_limits<int64_t>::max();
  constexpr int64_t kLargeOverflowTtl =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::duration::max())
          .count();

  // 1. 独立 LruCache（ThreadSafe=true 与 false）
  {
    minkv::db::LruCache<std::string, std::string, true> lru_ts(8);
    lru_ts.put("k", "orig", 0);
    CHECK(throws_invalid_argument([&]() { lru_ts.put("k", "bad", -1); }));
    CHECK(throws_invalid_argument([&]() { lru_ts.put("k", "bad", kOverflowTtl); }));
    CHECK(throws_invalid_argument([&]() { lru_ts.put("k", "bad", kLargeOverflowTtl); }));
    const auto v = lru_ts.get("k");
    CHECK(v.has_value() && *v == "orig");

    minkv::db::LruCache<std::string, std::string, false> lru_raw(8);
    lru_raw.put("k", "orig", 0);
    CHECK(throws_invalid_argument([&]() { lru_raw.put("k", "bad", -100); }));
    CHECK(throws_invalid_argument([&]() { lru_raw.put("k", "bad", kOverflowTtl); }));
    const auto v2 = lru_raw.get("k");
    CHECK(v2.has_value() && *v2 == "orig");
  }

  // 2. 普通 KV、向量以及 HTTP 两个写入口，验证原值与 WAL 均不变
  {
    auto engine = std::make_shared<minkv::MinKV<std::string, std::string>>(4096, 4);
    engine->enablePersistence(dir, 10);
    engine->put("kv_key", "kv_orig", 0);
    engine->vectorPut("vec_key", {1.0f, 2.0f, 3.0f}, 0);

    // C++ KV & Vector
    CHECK(throws_invalid_argument([&]() { engine->put("kv_key", "bad", -1); }));
    CHECK(throws_invalid_argument([&]() { engine->put("kv_key", "bad", kOverflowTtl); }));
    CHECK(throws_invalid_argument(
        [&]() { engine->put("kv_key", "bad", kLargeOverflowTtl); }));
    CHECK(throws_invalid_argument(
        [&]() { engine->vectorPut("vec_key", {9.0f, 9.0f, 9.0f}, -5); }));
    CHECK(throws_invalid_argument(
        [&]() { engine->vectorPut("vec_key", {9.0f, 9.0f, 9.0f}, kOverflowTtl); }));

    // HTTP /kv/set 与 /vector/put
    minkv::server::HttpServer http(engine, nullptr, "127.0.0.1", 0);
    auto post_kv = [&](const std::string &body) {
      httplib::Request req;
      httplib::Response res;
      req.body = body;
      http.dispatch_kv_set_for_test(req, res);
      return res.status;
    };
    auto post_vec = [&](const std::string &body) {
      httplib::Request req;
      httplib::Response res;
      req.body = body;
      http.dispatch_vector_put_for_test(req, res);
      return res.status;
    };

    CHECK(post_kv(R"({"key":"kv_key","value":"bad","ttl_ms":-1})") == 400);
    CHECK(post_kv(R"({"key":"kv_key","value":"bad","ttl_ms":9223372036854775807})") ==
          400);
    CHECK(post_vec(R"({"key":"vec_key","embedding":[9.0,9.0,9.0],"ttl_ms":-1})") == 400);
    CHECK(
        post_vec(
            R"({"key":"vec_key","embedding":[9.0,9.0,9.0],"ttl_ms":9223372036854775807})") ==
        400);

    // 确认内存原值与向量未变
    const auto kv_after = engine->get("kv_key");
    CHECK(kv_after.has_value() && *kv_after == "kv_orig");
    const auto vec_after = engine->vectorGet("vec_key");
    CHECK(vec_after.size() == 3 && vec_after[0] == 1.0f);

    engine->disablePersistence();
    const auto wal_entries = scan_wal_after_lsn(dir, 0);
    CHECK(wal_entries.size() == 2);
    CHECK(wal_entries[0].op == LogEntry::PUT && wal_entries[0].key == "kv_key");
    CHECK(wal_entries[1].op == LogEntry::PUT && wal_entries[1].key == "vec_key");
  }
  std::printf("case ttl-validation-rejected     ok\n");
}

void case_controlled_clock_precision_and_boundaries() {
  const std::string dir = fresh_dir("controlled_clock");
  constexpr int64_t kBaseWallUs = 1700000000000000LL; // 1700000000000 ms
  constexpr int64_t kBaseWallMs = 1700000000000LL;

  ControlledClockState::set(100990, kBaseWallUs + 100990);
  minkv::db::ttl::ScopedClockOverride clock_guard(&ControlledClockState::steady_now,
                                                  &ControlledClockState::wall_now);

  // 1. 100.99 ms 写入 TTL 1 ms；101.00 ms 仍可读/未清理/进快照；101.99 ms 全部一致过期
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    cache.put("k1", "v1", 1);
    cache.put("k_zero", "forever", 0);

    // 101.00 ms: 仍可读，清理不删，快照包含且墙钟期限向上取整至 base + 102 ms
    ControlledClockState::set(101000, kBaseWallUs + 101000);
    CHECK(cache.get("k1").has_value());
    CHECK(cache.manualExpiration(-1) == 0);
    auto cut_live = cache.capture_checkpoint_cut();
    auto find_in_cut = [](const Cache::CheckpointCut &cut,
                          const std::string &k) -> std::optional<Cache::SnapshotRecord> {
      for (const auto &kv : cut.records) {
        if (kv.first == k) {
          return kv.second;
        }
      }
      return std::nullopt;
    };
    auto k1_live = find_in_cut(cut_live, "k1");
    auto kz_live = find_in_cut(cut_live, "k_zero");
    CHECK(k1_live.has_value() && k1_live->expire_at_ms == kBaseWallMs + 102);
    CHECK(kz_live.has_value() && kz_live->expire_at_ms == 0);

    // 验证 WAL 记录中的 expire_at_ms 同样向上取整至 base + 102 ms（复用上述 cut_live
    // 同步点）
    auto entries = scan_wal_after_lsn(dir, 0);
    bool checked_wal_expiry = false;
    for (const auto &e : entries) {
      if (e.op == LogEntry::PUT && e.key == "k1") {
        CHECK(e.expire_at_ms == kBaseWallMs + 102);
        checked_wal_expiry = true;
      }
    }
    CHECK(checked_wal_expiry);

    // 101.99 ms: 单调钟精确到期（now >= deadline），读取/清理/快照一致判定过期
    ControlledClockState::set(101990, kBaseWallUs + 101990);
    auto cut_expired = cache.capture_checkpoint_cut();
    CHECK(!find_in_cut(cut_expired, "k1").has_value());
    CHECK(find_in_cut(cut_expired, "k_zero").has_value());
    CHECK(cache.manualExpiration(-1) == 1);
    CHECK(!cache.get("k1").has_value());
    CHECK(cache.get("k_zero").has_value());
  }

  // 2. 跨停机恢复：固定墙钟偏移下量化延迟 < 1 ms（101.00 ms 恢复 -> 102.00 ms 到期）
  ControlledClockState::set(101000, kBaseWallUs + 101000);
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    Manager manager(&cache, config_for(dir));
    CHECK(manager.recover_from_disk());
    CHECK(cache.get("k1").has_value());
    CHECK(cache.get("k_zero").has_value());

    // 101.99 ms 仍存活（量化延迟 0.01 ms < 1 ms）
    ControlledClockState::set(101990, kBaseWallUs + 101990);
    CHECK(cache.get("k1").has_value());

    // 102.00 ms 到期
    ControlledClockState::set(102000, kBaseWallUs + 102000);
    CHECK(!cache.get("k1").has_value());
    CHECK(cache.get("k_zero").has_value());
  }

  // 3. 在 102.00 ms 重启恢复：k1 已过期直接丢弃
  ControlledClockState::set(102000, kBaseWallUs + 102000);
  {
    Cache cache(4096, 4);
    cache.enable_persistence(dir, 10);
    Manager manager(&cache, config_for(dir));
    CHECK(manager.recover_from_disk());
    CHECK(!cache.get("k1").has_value());
    CHECK(cache.get("k_zero").has_value());
  }
  std::printf("case controlled-clock-precision  ok\n");
}

void case_update_in_place_and_wall_rollback_and_lock_wait() {
  const std::string dir = fresh_dir("update_rollback_lockwait");
  constexpr int64_t kBaseWallUs = 1700000000000000LL;
  constexpr int64_t kBaseWallMs = 1700000000000LL;

  ControlledClockState::set(200000, kBaseWallUs + 200000);
  minkv::db::ttl::ScopedClockOverride clock_guard(&ControlledClockState::steady_now,
                                                  &ControlledClockState::wall_now);

  // 1. update_in_place 保留存活键原期限（含 WAL）+ 墙钟回拨不影响内存 TTL
  {
    Cache cache(4096, 1);
    cache.enable_persistence(dir, 10);
    cache.put("live", "v1", 50); // steady deadline = 250ms, wall = base + 250ms

    // 墙钟回拨 10 分钟，单调钟推进 20ms（总 220ms）
    ControlledClockState::set(220000, kBaseWallUs - 600000000LL);
    const std::string updated = cache.update_in_place(
        "live", [](const std::optional<std::string> &old_val) -> std::string {
          CHECK(old_val.has_value() && *old_val == "v1");
          return "v2";
        });
    CHECK(updated == "v2");

    // 墙钟仍然回拨，单调钟到 249.99ms 仍存活，250.00ms 到期
    ControlledClockState::set(249990, kBaseWallUs - 600000000LL);
    auto got = cache.get("live");
    CHECK(got.has_value() && *got == "v2");

    // 检查 WAL 中 update_in_place 保留了原 wall_expiry_ms (base + 250)
    (void)cache.capture_checkpoint_cut();
    bool found_v2 = false;
    for (const auto &e : scan_wal_after_lsn(dir, 0)) {
      if (e.op == LogEntry::PUT && e.key == "live" && e.value == "v2") {
        CHECK(e.expire_at_ms == kBaseWallMs + 250);
        found_v2 = true;
      }
    }
    CHECK(found_v2);

    ControlledClockState::set(250000, kBaseWallUs + 250000);
    // 过期槽位上 update_in_place 视为不存在，新建默认永久（且复用槽位不淘汰）
    const std::string recreated = cache.update_in_place(
        "live", [](const std::optional<std::string> &old_val) -> std::string {
          CHECK(!old_val.has_value());
          return "v3_permanent";
        });
    CHECK(recreated == "v3_permanent");

    // 推进单调钟 100 秒仍存活
    ControlledClockState::set(100250000, kBaseWallUs + 100250000);
    auto perm = cache.get("live");
    CHECK(perm.has_value() && *perm == "v3_permanent");
    auto cut = cache.capture_checkpoint_cut();
    bool found_perm = false;
    for (const auto &kv : cut.records) {
      if (kv.first == "live") {
        CHECK(kv.second.expire_at_ms == 0);
        found_perm = true;
      }
    }
    CHECK(found_perm);
  }

  // 2. 锁等待测试：等待分片锁期间流逝的时间不计入 TTL
  {
    ControlledClockState::set(500000, kBaseWallUs + 500000);
    Cache cache(64, 1); // 单分片，确保两个 key 落同一分片锁

    std::mutex mu;
    std::condition_variable cv;
    bool holder_entered = false;
    bool release_holder = false;

    std::thread holder([&]() {
      cache.update_in_place("blocker", [&](const std::optional<std::string> &) {
        std::unique_lock<std::mutex> lk(mu);
        holder_entered = true;
        cv.notify_all();
        cv.wait(lk, [&]() { return release_holder; });
        return std::string("done");
      });
    });

    {
      std::unique_lock<std::mutex> lk(mu);
      cv.wait(lk, [&]() { return holder_entered; });
    }

    std::atomic<bool> writer_done {false};
    std::thread writer([&]() {
      cache.put("waited", "val", 10); // TTL = 10ms
      writer_done.store(true, std::memory_order_release);
    });

    // 等待 writer 阻塞在分片锁上，同时推进受控时钟 50ms（远大于 10ms TTL）
    std::this_thread::sleep_for(std::chrono::milliseconds(15));
    CHECK(!writer_done.load(std::memory_order_acquire));
    ControlledClockState::set(550000, kBaseWallUs + 550000);

    {
      std::lock_guard<std::mutex> lk(mu);
      release_holder = true;
    }
    cv.notify_all();
    holder.join();
    writer.join();

    // writer 在 550ms 拿到锁后才采样时钟，因此 559.99ms 仍存活，560.00ms 到期
    ControlledClockState::set(559990, kBaseWallUs + 559990);
    auto v = cache.get("waited");
    CHECK(v.has_value() && *v == "val");

    ControlledClockState::set(560000, kBaseWallUs + 560000);
    CHECK(!cache.get("waited").has_value());
  }
  std::printf("case update-rollback-lockwait    ok\n");
}

void case_v1_snapshot_still_reads() {
  const std::string dir = fresh_dir("v1_snapshot");
  const std::string snap_dir = dir + "/snapshots";
  std::error_code ec;
  std::filesystem::create_directories(snap_dir, ec);

  // 手工写入 version=1 快照文件（不含每条记录的 expire_at_ms）
  struct V1SnapshotHeader {
    char magic[4] = {'M', 'K', 'V', 'S'};
    uint32_t version = 1;
    uint32_t record_count = 1;
    uint64_t wal_lsn = 7;
    uint64_t timestamp = 1700000000000ULL;
    uint32_t checksum = 0;
    char reserved[32] = {0};
  };

  V1SnapshotHeader header;
  uint32_t checksum = 0;
  checksum ^= header.version;
  checksum ^= header.record_count;
  checksum ^= static_cast<uint32_t>(header.wal_lsn);
  checksum ^= static_cast<uint32_t>(header.wal_lsn >> 32);
  checksum ^= static_cast<uint32_t>(header.timestamp);
  checksum ^= static_cast<uint32_t>(header.timestamp >> 32);
  for (int i = 0; i < 4; ++i) {
    checksum ^= static_cast<uint32_t>(header.magic[i]) << (i * 8);
  }
  header.checksum = checksum;

  const std::string key = "v1_snap_key";
  const std::string val = "v1_snap_val";
  const uint32_t key_len = static_cast<uint32_t>(key.size());
  const uint32_t val_len = static_cast<uint32_t>(val.size());

  std::ofstream out(snap_dir + "/snapshot_00000000000000000007.bin",
                    std::ios::binary | std::ios::trunc);
  out.write(reinterpret_cast<const char *>(&header), sizeof(header));
  out.write(reinterpret_cast<const char *>(&key_len), sizeof(key_len));
  out.write(key.data(), static_cast<std::streamsize>(key.size()));
  out.write(reinterpret_cast<const char *>(&val_len), sizeof(val_len));
  out.write(val.data(), static_cast<std::streamsize>(val.size()));
  out.close();
  CHECK(out.good());

  restart(dir, [](Cache &cache) {
    const auto v = cache.get("v1_snap_key");
    CHECK(v.has_value() && *v == "v1_snap_val");
    auto cut = cache.capture_checkpoint_cut();
    bool found = false;
    for (const auto &kv : cut.records) {
      if (kv.first == "v1_snap_key") {
        CHECK(kv.second.expire_at_ms == 0);
        found = true;
      }
    }
    CHECK(found);
  });
  std::printf("case v1-snapshot-still-reads     ok\n");
}

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== TTL persistence ===\n");
  case_ttl_survives_restart();
  case_expired_while_down_is_dropped();
  case_ttl_restored_as_remaining_time();
  case_snapshot_carries_ttl();
  case_v1_wal_record_still_reads();
  case_v1_snapshot_still_reads();
  case_expired_overwrite_hides_wal_permanent();
  case_expired_overwrite_hides_snapshot_permanent();
  case_expired_overwrite_boundary_lsn_and_rewrite();
  case_negative_and_overflow_ttl_rejected();
  case_controlled_clock_precision_and_boundaries();
  case_update_in_place_and_wall_rollback_and_lock_wait();
  std::printf("=== all TTL persistence tests passed ===\n");
  return 0;
}
