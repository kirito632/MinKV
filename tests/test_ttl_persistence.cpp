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

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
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
  const std::string dir = std::string("/tmp/minkv_ttl_") + name;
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

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== TTL persistence ===\n");
  case_ttl_survives_restart();
  case_expired_while_down_is_dropped();
  case_ttl_restored_as_remaining_time();
  case_snapshot_carries_ttl();
  case_v1_wal_record_still_reads();
  std::printf("=== all TTL persistence tests passed ===\n");
  return 0;
}
