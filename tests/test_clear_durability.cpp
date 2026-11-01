/**
 * @file test_clear_durability.cpp
 * @brief clear() must survive a restart.
 *
 * Recovery = load the newest snapshot, then replay WAL entries with
 * lsn > snapshot_lsn. A clear() that only wipes memory therefore comes back
 * from the dead: the pre-clear PUTs are still in the WAL, and when a checkpoint
 * ran before the clear they are in the snapshot as well.
 *
 * clear() now appends one CLEAR record and fsyncs it before returning; replay
 * drops everything accumulated so far when it reaches that record. The cases
 * below pin that down, and the last one guards the ordinary recovery path
 * against collateral damage from the change.
 *
 * CHECK always evaluates (assert() would vanish under -DNDEBUG).
 */

#include <cstdio>
#include <cstdlib>
#include <filesystem>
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

constexpr int64_t kFsyncMs = 10;
constexpr size_t kKeys = 200;

std::string fresh_dir(const char *name) {
  const std::string dir = std::string("/tmp/minkv_clear_") + name;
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

void fill(Cache &cache, const char *prefix, size_t count) {
  for (size_t i = 0; i < count; ++i) {
    cache.put(std::string(prefix) + std::to_string(i), std::string(64, 'x'));
  }
}

/// Reopen the data directory in a brand new cache and hand it to `check`.
template <typename F>
void restart(const std::string &dir, F &&check) {
  Cache cache(10000, 4);
  cache.enable_persistence(dir, kFsyncMs);
  Manager manager(&cache, config_for(dir));
  CHECK(manager.recover_from_disk());
  check(cache);
}

/// No snapshot on disk: the only record of the clear is the WAL entry.
void case_clear_without_checkpoint() {
  const std::string dir = fresh_dir("no_snapshot");
  {
    Cache cache(10000, 4);
    cache.enable_persistence(dir, kFsyncMs);
    fill(cache, "k", kKeys);
    CHECK(cache.size() == kKeys);
    cache.clear();
    CHECK(cache.size() == 0);
  }
  restart(dir, [](Cache &cache) {
    // Without the CLEAR record this is kKeys: replay resurrects every PUT.
    CHECK(cache.size() == 0);
    CHECK(!cache.get("k0").has_value());
    CHECK(!cache.get("k199").has_value());
  });
  std::printf("case clear-without-checkpoint    ok\n");
}

/// The hard case: a snapshot already holds the data that is being cleared.
void case_clear_after_checkpoint() {
  const std::string dir = fresh_dir("after_checkpoint");
  {
    Cache cache(10000, 4);
    cache.enable_persistence(dir, kFsyncMs);
    Manager manager(&cache, config_for(dir));
    fill(cache, "k", kKeys);
    CHECK(manager.checkpoint_now()); // snapshot holds kKeys records
    cache.clear();                   // ... and must not win on recovery
    CHECK(cache.size() == 0);
  }
  restart(dir, [](Cache &cache) {
    CHECK(cache.size() == 0);
    CHECK(!cache.get("k0").has_value());
  });
  std::printf("case clear-after-checkpoint      ok\n");
}

/// Writes that happen after the clear must still be durable.
void case_writes_after_clear_survive() {
  const std::string dir = fresh_dir("post_writes");
  {
    Cache cache(10000, 4);
    cache.enable_persistence(dir, kFsyncMs);
    fill(cache, "old", kKeys);
    cache.clear();
    fill(cache, "new", 3);
    CHECK(cache.size() == 3);
  }
  restart(dir, [](Cache &cache) {
    CHECK(cache.size() == 3);
    CHECK(cache.get("new0").has_value());
    CHECK(cache.get("new2").has_value());
    CHECK(!cache.get("old0").has_value());
  });
  std::printf("case writes-after-clear          ok\n");
}

void case_clear_is_idempotent_on_empty() {
  const std::string dir = fresh_dir("empty");
  {
    Cache cache(10000, 4);
    cache.enable_persistence(dir, kFsyncMs);
    cache.clear();
    cache.clear();
    CHECK(cache.size() == 0);
  }
  restart(dir, [](Cache &cache) { CHECK(cache.size() == 0); });
  std::printf("case clear-empty                 ok\n");
}

/// Guard against collateral damage: plain snapshot + WAL replay still works.
void case_normal_recovery_unaffected() {
  const std::string dir = fresh_dir("normal");
  {
    Cache cache(10000, 4);
    cache.enable_persistence(dir, kFsyncMs);
    Manager manager(&cache, config_for(dir));
    fill(cache, "a", 100);
    CHECK(manager.checkpoint_now());
    fill(cache, "b", 50); // only these live in the WAL after the snapshot
  }
  restart(dir, [](Cache &cache) {
    CHECK(cache.size() == 150);
    CHECK(cache.get("a0").has_value());
    CHECK(cache.get("b49").has_value());
  });
  std::printf("case normal-recovery             ok\n");
}

} // namespace

int main() {
  std::printf("=== clear() durability regression ===\n");
  case_clear_without_checkpoint();
  case_clear_after_checkpoint();
  case_writes_after_clear_survive();
  case_clear_is_idempotent_on_empty();
  case_normal_recovery_unaffected();
  std::printf("=== all clear-durability tests passed ===\n");
  return 0;
}
