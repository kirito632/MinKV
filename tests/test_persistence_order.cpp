/**
 * @file test_persistence_order.cpp
 * @brief Persisted order must match the order the cache was actually modified.
 *
 * Oracle: after a workload, reopen the cache from its own WAL and compare the
 * two states. Disagreement means the LSN order differs from the modification
 * order -- e.g. a PUT taking its LSN before the shard lock while a concurrent
 * remove takes a larger one inside it, so replay applies the DELETE last and the
 * newer value disappears.
 *
 * Three phases, weakest to strongest for this specific race:
 *   1. paired trials -- two threads start together, one puts, one removes the
 *      same key. Every trial is one coin flip on the interleaving, and the large
 *      value widens the gap between "take the LSN" and "take the shard lock".
 *   2. two hot keys, many threads  -- same-key contention sustained.
 *   3. small cache with many keys  -- evictions interleaved with writes.
 */

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <map>
#include <random>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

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

std::string fresh_dir(int id) {
  const std::string dir = "/tmp/minkv_order_" + std::to_string(id);
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  return dir;
}

/// Reopen `dir` into a large cache (no evictions) and compare with `memory_state`.
void compare(const std::string &dir,
             const std::map<std::string, std::string> &memory_state,
             const char *phase,
             int round) {
  Cache recovered(8192, 1);
  recovered.enable_persistence(dir, 1);
  Manager::CheckpointConfig config;
  config.data_dir = dir;
  config.auto_cleanup = false;
  Manager manager(&recovered, config);
  CHECK(manager.recover_from_disk());

  const auto recovered_state = recovered.export_all_data();
  if (recovered_state.size() != memory_state.size()) {
    std::fprintf(stderr,
                 "[%s %d] size mismatch: memory=%zu recovered=%zu\n",
                 phase,
                 round,
                 memory_state.size(),
                 recovered_state.size());
    std::abort();
  }
  for (const auto &[key, value] : memory_state) {
    const auto it = recovered_state.find(key);
    if (it == recovered_state.end() || it->second != value) {
      std::fprintf(
          stderr, "[%s %d] key %s differs after recovery\n", phase, round, key.c_str());
      std::abort();
    }
  }
}

/// One race: put and remove the same key, started together.
void paired_trial(int id) {
  const std::string dir = fresh_dir(id);
  const std::string value(4096, 'P');
  std::map<std::string, std::string> memory_state;
  {
    Cache cache(8, 1);
    cache.enable_persistence(dir, 1);
    std::atomic<bool> go {false};
    std::thread putter([&]() {
      while (!go.load(std::memory_order_acquire)) {
      }
      cache.put("race", value);
    });
    std::thread remover([&]() {
      while (!go.load(std::memory_order_acquire)) {
      }
      cache.remove("race");
    });
    go.store(true, std::memory_order_release);
    putter.join();
    remover.join();
    CHECK(!cache.persistence_degraded());
    memory_state = cache.export_all_data();
  }
  compare(dir, memory_state, "paired", id);
}

struct Phase {
  const char *name;
  int keys;
  size_t capacity;
  int threads;
  int ops;
  size_t value_size;
};

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);

  constexpr int kTrials = 120;
  for (int i = 0; i < kTrials; ++i) {
    paired_trial(i);
  }
  std::printf("paired trials: %d agree\n", kTrials);

  const Phase phases[2] = {
      {"hot-keys", 2, 4, 8, 2500, 4096},
      {"evictions", 24, 12, 4, 1500, 64},
  };
  constexpr int kRounds = 4;

  for (const Phase &phase : phases) {
    for (int round = 0; round < kRounds; ++round) {
      const std::string dir = fresh_dir(1000 + round * 10 + phase.keys);
      std::map<std::string, std::string> memory_state;
      {
        Cache cache(phase.capacity, 1);
        cache.enable_persistence(dir, 5);
        std::vector<std::thread> threads;
        threads.reserve(static_cast<size_t>(phase.threads));
        for (int t = 0; t < phase.threads; ++t) {
          threads.emplace_back([&, t]() {
            std::mt19937 gen(7919u * static_cast<unsigned>(t) + 31u);
            std::string value(phase.value_size, 'v');
            for (int i = 0; i < phase.ops; ++i) {
              const std::string key = "k" + std::to_string(gen() % phase.keys);
              if (i % 5 == 0) {
                cache.remove(key);
              } else {
                value[0] = static_cast<char>('a' + (i % 26));
                value[1] = static_cast<char>('a' + t);
                cache.put(key, value);
              }
            }
          });
        }
        for (std::thread &thread : threads) {
          thread.join();
        }
        CHECK(!cache.persistence_degraded());
        memory_state = cache.export_all_data();
      }
      compare(dir, memory_state, phase.name, round);
      std::printf("phase %-9s round %d: %zu live keys agree\n",
                  phase.name,
                  round,
                  memory_state.size());
    }
  }

  std::printf("=== memory and recovered state agree ===\n");
  return 0;
}
