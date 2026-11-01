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

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <string>
#include <system_error>
#include <thread>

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
  const std::string dir = std::string("/tmp/minkv_evict_") + name;
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  return dir;
}

void sleep_ms(int ms) {
  std::this_thread::sleep_for(std::chrono::milliseconds(ms));
}

size_t count_deletes(Cache &cache) {
  // Group commit is asynchronous: wait for the queue to reach the WAL files.
  sleep_ms(120);
  size_t deletes = 0;
  for (const auto &entry : cache.read_wal_after_lsn(0)) {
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
    CHECK(count_deletes(cache) == 10); // one per eviction, no more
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
    CHECK(count_deletes(cache) == 0);     // and writes no DELETE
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
  CHECK(count_deletes(cache) == 1); // logged once, not twice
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
    cache.put("n0", "value");            // evicts k0
    cache.put("k0", "brand-new-value");  // k0 comes back; evicts k1
    CHECK(count_deletes(cache) == 2);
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

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== eviction durability ===\n");
  case_eviction_not_resurrected();
  case_expiry_writes_no_delete();
  case_explicit_remove_writes_one_delete();
  case_evict_then_reput_keeps_new_value();
  std::printf("=== all eviction durability tests passed ===\n");
  return 0;
}
