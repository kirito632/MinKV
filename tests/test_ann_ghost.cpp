/**
 * @file test_ann_ghost.cpp
 * @brief A remove that lands before the index publish must not leave a node.
 *
 * The index is maintained outside the shard lock, so this interleaving is real:
 *
 *   T1: put(k)        -> shard updated
 *   T2: remove(k)     -> shard -> on_erase -> ann_on_erase(k): nothing to erase
 *   T1: ann_on_put(k) -> publishes a node that no removal path will ever retire
 *
 * Such a node is not a query-visible ghost (the search re-checks the cache), but
 * it holds a graph slot and a vector copy forever: compaction rebuilds from the
 * key map, so it never drops it either. A single rewritten key hides the leak
 * (the next put retires the stale id as its predecessor), so the reproducer uses
 * unique keys: one thread publishes the key it is about to write, another keeps
 * removing exactly that key.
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
  constexpr size_t kDim = 8;
  constexpr int kKeys = 4000;

  Cache cache(100000, 8);
  Cache::AnnConfig config;
  config.dim = kDim;
  CHECK(cache.enable_ann_index(config));

  std::vector<std::string> keys(kKeys);
  for (int i = 0; i < kKeys; ++i) {
    keys[i] = "u" + std::to_string(i);
  }

  std::atomic<int> in_flight {-1};

  std::thread writer([&]() {
    std::mt19937 gen(12345);
    std::normal_distribution<float> dist(0.0f, 1.0f);
    std::vector<float> vec(kDim);
    for (int i = 0; i < kKeys; ++i) {
      for (float &value : vec) {
        value = dist(gen);
      }
      in_flight.store(i, std::memory_order_release);
      cache.vectorPut(keys[static_cast<size_t>(i)], vec);
    }
    in_flight.store(kKeys, std::memory_order_release);
  });

  std::thread remover([&]() {
    // Spin on the key the writer is currently publishing and delete exactly it.
    int seen = -1;
    while (true) {
      const int current = in_flight.load(std::memory_order_acquire);
      if (current >= kKeys) {
        break;
      }
      if (current >= 0 && current != seen) {
        seen = current;
        cache.remove(keys[static_cast<size_t>(current)]);
      }
    }
  });

  writer.join();
  remover.join();

  size_t present = 0;
  for (const auto &key : keys) {
    if (cache.get(key).has_value()) {
      ++present;
    }
  }

  const auto stats = cache.ann_stats();
  CHECK(!stats.empty());
  const long delta = static_cast<long>(stats[0].live) - static_cast<long>(present);
  std::printf("cache_keys=%zu ann.live=%zu delta=%+ld\n", present, stats[0].live, delta);
  // Index entries with no cache key behind them: leaked nodes.
  CHECK(delta <= 0);
  std::printf(delta == 0 ? "=== no ghost nodes ===\n" : "=== leaked nodes above ===\n");
  return delta == 0 ? 0 : 1;
}
