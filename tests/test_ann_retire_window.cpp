/**
 * @file test_ann_retire_window.cpp
 * @brief A plain put racing a vectorPut must not desynchronise the index.
 *
 * The retire path (a key stops being a vector) used to probe `contains()` under
 * a shared lock and then erase under an exclusive one. A vectorPut publishing in
 * between had its fresh entry erased: the cache kept the vector, the index
 * dropped it, and a later /vector/get would hand back a plain string as if it
 * were the vector.
 *
 * That interleaving needs a publish inside the probe-to-erase gap of a plain
 * put, which is narrow enough that this test did not reproduce it on the unfixed
 * code. It therefore pins the invariant rather than the bug: the fix is
 * justified by the lock order (the check and the erase now happen under one
 * shard lock, so the sequence cannot occur), and a widened window would show up
 * here.
 *
 * The final state is "whichever write landed last", so the invariant is simply:
 * index membership == (the cached value is a vector of the indexed size).
 */

#include <atomic>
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
  constexpr int kRounds = 15;
  constexpr int kOps = 3000;

  int bad_rounds = 0;
  for (int round = 0; round < kRounds; ++round) {
    Cache cache(8192, 4);
    Cache::AnnConfig config;
    config.dim = kDim;
    CHECK(cache.enable_ann_index(config));

    std::thread vector_writer([&, round]() {
      std::mt19937 gen(static_cast<unsigned>(round) * 2654435761u + 11u);
      std::normal_distribution<float> dist(0.0f, 1.0f);
      std::vector<float> vec(kDim);
      for (int i = 0; i < kOps; ++i) {
        for (float &value : vec) {
          value = dist(gen);
        }
        cache.vectorPut("hot", vec);
      }
    });
    std::thread plain_writer([&]() {
      for (int i = 0; i < kOps; ++i) {
        cache.put("hot", "plain-value-not-a-vector");
      }
    });

    vector_writer.join();
    plain_writer.join();

    const auto value = cache.get("hot");
    const bool holds_vector = value.has_value() && value->size() == kDim * sizeof(float);
    const long expected = holds_vector ? 1L : 0L;
    const auto stats = cache.ann_stats();
    CHECK(!stats.empty());
    const long delta = static_cast<long>(stats[0].live) - expected;

    if (holds_vector) {
      // If the cache holds a vector, the search must be able to hand it back
      // as a vector of the right width (not as opaque bytes).
      CHECK(cache.vectorGet("hot").size() == kDim);
    }
    std::printf("round %2d: cache_holds_vector=%d ann.live=%zu delta=%+ld\n",
                round,
                static_cast<int>(holds_vector),
                stats[0].live,
                delta);
    if (delta != 0) {
      ++bad_rounds;
    }
  }

  std::printf("rounds with a desynchronised index: %d/%d\n", bad_rounds, kRounds);
  CHECK(bad_rounds == 0);
  std::printf("=== retire path keeps the index in sync ===\n");
  return 0;
}
