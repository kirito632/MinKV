/**
 * @file test_ann_enable_window.cpp
 * @brief enable_ann_index must publish atomically with respect to writes.
 *
 * Invariant: if enable returns true, every vector key in the cache is in the
 * index. A bounded writer races one build per round. If the build refuses to
 * publish, a second build after the writer exits must index all keys.
 */

#include <cstdio>
#include <cstdlib>
#include <future>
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
  constexpr int kSeedKeys = 64;
  constexpr int kWrites = 64;
  constexpr int kRounds = 5;

  for (int round = 0; round < kRounds; ++round) {
    Cache cache(kSeedKeys + kWrites, 8);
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

    std::promise<void> start;
    auto ready = start.get_future();
    std::thread writer([&]() {
      ready.wait();
      for (int i = 0; i < kWrites; ++i) {
        cache.vectorPut("k" + std::to_string(kSeedKeys + i), vec);
        std::this_thread::yield();
      }
    });

    start.set_value();
    const bool enabled = cache.enable_ann_index(config);
    writer.join();

    if (!enabled) {
      CHECK(!cache.ann_enabled());
      CHECK(cache.ann_stats().empty());
      CHECK(cache.enable_ann_index(config));
    }
    CHECK(cache.ann_enabled());
    CHECK(cache.size() == kSeedKeys + kWrites);
    const auto stats = cache.ann_stats();
    CHECK(!stats.empty());
    CHECK(stats[0].live == kSeedKeys + kWrites);
    std::printf("round %d: %s, ann.live=%zu\n",
                round,
                enabled ? "initial build published" : "quiescent retry published",
                stats[0].live);
  }

  std::printf("=== enable publishes atomically ===\n");
  return 0;
}
