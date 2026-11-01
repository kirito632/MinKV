/**
 * @file test_ann_enable_window.cpp
 * @brief enable_ann_index must publish atomically with respect to writes.
 *
 * Invariant: if enable returns true, every vector key in the cache is in the
 * index. A writer that never pauses aborts the build by design (the whole point
 * of the epoch), so the writer runs in bursts with a pause between them -- which
 * is also the only situation in which a real deployment should call enable.
 *
 * The window this guards is narrow (a write landing between the last epoch
 * check and the flag store), so this test is a regression guard rather than a
 * deterministic reproducer: it fails loudly if the window is ever widened.
 */

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "core/sharded_cache.h"

#define CHECK(cond)                                                                  \
  do {                                                                               \
    if (!(cond)) {                                                                   \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                  \
    }                                                                                \
  } while (false)

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  using Cache = minkv::db::ShardedCache<std::string, std::string>;
  constexpr size_t kDim = 16;
  constexpr int kSeedKeys = 400;
  constexpr int kRounds = 5;

  int successes = 0;
  for (int round = 0; round < kRounds; ++round) {
    Cache cache(200000, 8);
    Cache::AnnConfig config;
    config.dim = kDim;

    std::mt19937 gen(static_cast<unsigned>(round) * 7919u + 17u);
    std::normal_distribution<float> dist(0.0f, 1.0f);
    std::vector<float> vec(kDim);
    for (int i = 0; i < kSeedKeys; ++i) {
      for (float &value : vec) {
        value = dist(gen);
      }
      cache.vectorPut("k" + std::to_string(i), vec);
    }

    std::atomic<bool> stop {false};
    std::atomic<int> next {kSeedKeys};
    std::thread writer([&, round]() {
      std::mt19937 local_gen(static_cast<unsigned>(round) * 104729u + 3u);
      std::normal_distribution<float> local_dist(0.0f, 1.0f);
      std::vector<float> local_vec(kDim);
      while (!stop.load()) {
        for (int burst = 0; burst < 300; ++burst) {
          for (float &value : local_vec) {
            value = local_dist(local_gen);
          }
          cache.vectorPut("k" + std::to_string(next.fetch_add(1)), local_vec);
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(150));
      }
    });

    bool enabled = false;
    for (int attempt = 0; attempt < 6 && !enabled; ++attempt) {
      enabled = cache.enable_ann_index(config);
      // A refused enable must leave the cache exactly as it was.
      CHECK(enabled || !cache.ann_enabled());
    }
    stop.store(true);
    writer.join();

    if (!enabled) {
      std::printf("round %d: every attempt lost the race (writer never paused)\n", round);
      continue;
    }
    ++successes;

    size_t present = 0;
    const int total = next.load();
    for (int i = 0; i < total; ++i) {
      if (!cache.vectorGet("k" + std::to_string(i)).empty()) {
        ++present;
      }
    }
    const auto stats = cache.ann_stats();
    CHECK(!stats.empty());
    std::printf("round %d: cache_vector_keys=%zu ann.live=%zu\n", round, present,
                stats[0].live);
    // The invariant under test: nothing in the cache is missing from the index.
    CHECK(stats[0].live == present);
  }

  std::printf("rounds where enable succeeded: %d/%d\n", successes, kRounds);
  CHECK(successes > 0);
  std::printf("=== enable publishes atomically ===\n");
  return 0;
}
