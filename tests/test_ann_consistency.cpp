/**
 * @file test_ann_consistency.cpp
 * @brief ShardedCache + HNSW consistency tests.
 *
 * This is the layer where mistakes are easiest to make: the index has to follow
 * every KV mutation, and three of the removal paths (capacity eviction, TTL
 * expiry, explicit remove) never go through vectorPut. Missing any one of them
 * makes the search return ghost keys that the cache no longer holds.
 *
 * assert-based like the rest of the repository, so do not build with -DNDEBUG.
 */

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "core/sharded_cache.h"
#include "persistence/checkpoint_manager.h"
#include "test_temp_dir.h"

// CHECK() vanishes under -DNDEBUG, and these tests establish their
// preconditions by calling into the cache inside it. CHECK always evaluates, so
// a Release build exercises the same paths as a Debug build instead of
// dereferencing whatever the skipped call was supposed to set up.
#define CHECK(cond)                                                                  \
  do {                                                                               \
    if (!(cond)) {                                                                   \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                  \
    }                                                                                \
  } while (false)

namespace {

using Cache = minkv::db::ShardedCache<std::string, std::string>;

std::vector<float> random_vector(std::mt19937 &gen, size_t dim, float spread) {
  std::normal_distribution<float> dist(0.0f, spread);
  std::vector<float> vec(dim);
  for (float &value : vec) {
    value = dist(gen);
  }
  return vec;
}

/// Every returned key must still be in the cache with a vector of query size.
void assert_no_ghost(Cache &cache, const std::vector<float> &query, size_t k) {
  for (const auto &hit : cache.vectorSearchScored(query, k, 64)) {
    const std::vector<float> stored = cache.vectorGet(hit.first);
    CHECK(stored.size() == query.size());
  }
}

} // namespace

int main() {
  std::printf("=== ShardedCache + HNSW consistency tests ===\n");
  std::mt19937 gen(20261025u);

  // ---------------------------------------------------------------
  // 1. Recall against the exact scan once the index is enabled.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 16;
    constexpr size_t kCount = 800;

    Cache cache(256, 8);
    Cache::AnnConfig config;
    config.dim = kDim;
    CHECK(cache.enable_ann_index(config));
    CHECK(cache.ann_enabled());

    std::vector<std::vector<float>> database;
    database.reserve(kCount);
    for (size_t i = 0; i < kCount; ++i) {
      database.push_back(random_vector(gen, kDim, 1.0f));
      cache.vectorPut("k" + std::to_string(i), database.back());
    }

    double recall_sum = 0.0;
    constexpr size_t kQueries = 20;
    for (size_t q = 0; q < kQueries; ++q) {
      std::vector<float> query = database[(q * 37) % kCount];
      for (float &value : query) {
        value += 0.05f;
      }
      const std::vector<std::string> exact = cache.vectorSearchExact(query, 10);
      CHECK(exact.size() == 10);
      const std::set<std::string> truth(exact.begin(), exact.end());

      const auto approximate = cache.vectorSearchScored(query, 10, 64);
      size_t hits = 0;
      for (const auto &match : approximate) {
        if (truth.count(match.first) != 0) {
          ++hits;
        }
      }
      recall_sum += static_cast<double>(hits) / truth.size();
      assert_no_ghost(cache, query, 10);
    }
    const double recall = recall_sum / kQueries;
    const auto stats = cache.ann_stats();
    std::printf("%-22s recall@10=%.4f live=%zu tombstones=%zu\n",
                "ann-recall",
                recall,
                stats.empty() ? 0 : stats[0].live,
                stats.empty() ? 0 : stats[0].tombstones);
    CHECK(recall >= 0.95);
    CHECK(!stats.empty());
    CHECK(stats[0].live == kCount);
  }

  // ---------------------------------------------------------------
  // 2. Capacity eviction: keys pushed out by LRU must leave the index too.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    constexpr size_t kCapacity = 64; // 16 shards x 4 entries

    Cache cache(4, 16);
    Cache::AnnConfig config;
    config.dim = kDim;
    CHECK(cache.enable_ann_index(config));

    for (size_t i = 0; i < 400; ++i) {
      cache.vectorPut("e" + std::to_string(i), random_vector(gen, kDim, 1.0f));
    }
    CHECK(cache.size() <= kCapacity);

    for (size_t q = 0; q < 30; ++q) {
      assert_no_ghost(cache, random_vector(gen, kDim, 1.0f), 10);
    }
    const auto stats = cache.ann_stats();
    std::printf("%-22s cache=%zu ann_live=%zu tombstones=%zu\n",
                "eviction",
                cache.size(),
                stats.empty() ? 0 : stats[0].live,
                stats.empty() ? 0 : stats[0].tombstones);
    // The index must not hold far more live entries than the cache can store.
    CHECK(stats[0].live <= cache.size() + 8);
  }

  // ---------------------------------------------------------------
  // 3. TTL expiry
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    Cache cache(64, 4);
    Cache::AnnConfig config;
    config.dim = kDim;
    CHECK(cache.enable_ann_index(config));

    for (size_t i = 0; i < 40; ++i) {
      cache.vectorPut("t" + std::to_string(i), random_vector(gen, kDim, 1.0f), 1);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    const std::vector<float> query = random_vector(gen, kDim, 1.0f);
    const auto results = cache.vectorSearchScored(query, 10, 64);
    std::printf("%-22s expired results=%zu\n", "ttl-expiry", results.size());
    CHECK(results.empty()); // everything expired: nothing may be returned
  }

  // ---------------------------------------------------------------
  // 4. Explicit remove
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    Cache cache(128, 4);
    Cache::AnnConfig config;
    config.dim = kDim;
    CHECK(cache.enable_ann_index(config));

    for (size_t i = 0; i < 60; ++i) {
      cache.vectorPut("r" + std::to_string(i), random_vector(gen, kDim, 1.0f));
    }
    for (size_t i = 0; i < 60; i += 2) {
      CHECK(cache.remove("r" + std::to_string(i)));
    }
    for (size_t q = 0; q < 20; ++q) {
      const std::vector<float> query = random_vector(gen, kDim, 1.0f);
      for (const auto &hit : cache.vectorSearchScored(query, 10, 64)) {
        const size_t id = static_cast<size_t>(std::stoul(hit.first.substr(1)));
        CHECK(id % 2 != 0); // only the odd ids survive
      }
      assert_no_ghost(cache, query, 10);
    }
    std::printf("%-22s removed half, no ghost\n", "remove");
  }

  // ---------------------------------------------------------------
  // 5. Dimension mismatch must fall back to the exact scan, not return less.
  // ---------------------------------------------------------------
  {
    constexpr size_t kIndexedDim = 8;
    constexpr size_t kOtherDim = 12;

    Cache cache(128, 4);
    Cache::AnnConfig config;
    config.dim = kIndexedDim;
    CHECK(cache.enable_ann_index(config));

    for (size_t i = 0; i < 30; ++i) {
      cache.vectorPut("a" + std::to_string(i), random_vector(gen, kIndexedDim, 1.0f));
      cache.vectorPut("b" + std::to_string(i), random_vector(gen, kOtherDim, 1.0f));
    }

    const std::vector<float> other_query = random_vector(gen, kOtherDim, 1.0f);
    const auto approximate = cache.vectorSearchScored(other_query, 10, 64);
    const std::vector<std::string> exact = cache.vectorSearchExact(other_query, 10);
    std::printf("%-22s indexed_dim=8 query_dim=12 -> %zu results (exact=%zu)\n",
                "dimension-fallback",
                approximate.size(),
                exact.size());
    CHECK(approximate.size() == 10);
    CHECK(approximate.size() == exact.size());
  }

  // ---------------------------------------------------------------
  // 6. Disabling the index returns to the exact path.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    Cache cache(128, 4);
    Cache::AnnConfig config;
    config.dim = kDim;
    CHECK(cache.enable_ann_index(config));
    for (size_t i = 0; i < 40; ++i) {
      cache.vectorPut("d" + std::to_string(i), random_vector(gen, kDim, 1.0f));
    }
    cache.disable_ann_index();
    CHECK(!cache.ann_enabled());
    CHECK(cache.ann_stats().empty());

    const std::vector<float> query = random_vector(gen, kDim, 1.0f);
    const auto results = cache.vectorSearchScored(query, 10, 64);
    CHECK(results.size() == 10); // still correct, just brute force now
    std::printf("%-22s disabled, exact path returned %zu\n", "disable", results.size());
  }

  // ---------------------------------------------------------------
  // 7. Restart rebuild honours the configured key prefix.
  //
  // Without a prefix the startup scan can only judge by length, so a plain
  // blob of the right size is indexed once (documented gap, needs persisted
  // type metadata to close). With a prefix the rule becomes coherent: only
  // keys under that namespace are rebuilt.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    const std::string blob(kDim * sizeof(float), 'x');

    Cache cache(128, 4);
    for (size_t i = 0; i < 40; ++i) {
      cache.put("plain:" + std::to_string(i), blob);
      cache.put("emb:" + std::to_string(i), blob);
    }

    Cache::AnnConfig config;
    config.dim = kDim;
    config.key_prefix = "emb:";
    CHECK(cache.enable_ann_index(config));

    const auto stats = cache.ann_stats();
    CHECK(!stats.empty());
    std::printf("%-22s live=%zu (expected 40: only the prefixed keys)\n",
                "prefix-rebuild",
                stats[0].live);
    CHECK(stats[0].live == 40);

    // A new prefixed key may still enter through a plain put; an unprefixed one
    // may not.
    cache.put("emb:new", blob);
    cache.put("plain:new", blob);
    const auto after = cache.ann_stats();
    std::printf("%-22s live=%zu after one prefixed and one plain put\n",
                "prefix-write",
                after[0].live);
    CHECK(after[0].live == 41);
  }

  // ---------------------------------------------------------------
  // 8. Mixed writers and readers.
  //
  // The index protects reads with a shared lock and writes with the instance
  // lock, and ShardedCache re-checks candidates against the cache after
  // releasing it. The contract is "the key was present when the search
  // returned", not "it is still present when you look again": a remove can
  // always land inside that window, so the ghost assertion below is a ratio,
  // not an absolute.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 16;
    constexpr size_t kReadThreads = 2;
    constexpr size_t kWriteThreads = 2;
    constexpr size_t kOpsPerWriter = 300;

    Cache cache(512, 8);
    Cache::AnnConfig config;
    config.dim = kDim;
    CHECK(cache.enable_ann_index(config));

    std::vector<std::vector<float>> seeds;
    for (size_t i = 0; i < 200; ++i) {
      seeds.push_back(random_vector(gen, kDim, 1.0f));
      cache.vectorPut("seed" + std::to_string(i), seeds.back());
    }

    std::atomic<bool> stop {false};
    std::atomic<size_t> reads {0};
    std::atomic<size_t> writes {0};
    std::atomic<size_t> hits {0};
    std::atomic<size_t> vanished {0};
    std::vector<std::thread> readers;
    std::vector<std::thread> writers;

    for (size_t t = 0; t < kReadThreads; ++t) {
      readers.emplace_back([&, t]() {
        std::mt19937 local_gen(static_cast<unsigned>(t) * 104729u + 3u);
        std::uniform_int_distribution<size_t> pick(0, seeds.size() - 1);
        while (!stop.load()) {
          const auto &query = seeds[pick(local_gen)];
          for (const auto &hit : cache.vectorSearchScored(query, 5, 64)) {
            hits.fetch_add(1, std::memory_order_relaxed);
            const auto value = cache.vectorGet(hit.first);
            // The re-check inside vectorSearchScored runs outside the shard
            // lock, so a remove landing between it and this read makes the key
            // legitimately absent here. Count the window instead of asserting
            // on it; the ratio check below still catches a systematic ghost
            // (a removal path the index does not follow), which shows up
            // thousands of times per run rather than once.
            if (value.empty()) {
              vanished.fetch_add(1, std::memory_order_relaxed);
              continue;
            }
            CHECK(value.size() == kDim);

            // Only the immutable half admits an exact check. For a rewritten
            // key, the value read here may legitimately differ from the one
            // the search scored, so asserting equality would test the test.
            const size_t seed_index =
                hit.first.rfind("seed", 0) == 0
                    ? static_cast<size_t>(std::stoul(hit.first.substr(4)))
                    : 200; // non-seed keys: no assertion either way
            if (seed_index >= 100) {
              const float *current = value.data();
              double expected = 0.0;
              for (size_t d = 0; d < kDim; ++d) {
                const double delta = static_cast<double>(query[d]) - current[d];
                expected += delta * delta;
              }
              const double tolerance = 1e-3 * std::max(1.0, expected);
              CHECK(std::fabs(static_cast<double>(hit.second) - expected) <= tolerance);
            }
          }
          reads.fetch_add(1);
        }
      });
    }

    for (size_t t = 0; t < kWriteThreads; ++t) {
      writers.emplace_back([&, t]() {
        std::mt19937 local_gen(static_cast<unsigned>(t) * 7919u + 5u);
        std::normal_distribution<float> dist(0.0f, 1.0f);
        std::vector<float> vec(kDim);
        for (size_t i = 0; i < kOpsPerWriter; ++i) {
          for (float &value : vec) {
            value = dist(local_gen);
          }
          // Half vector writes, half plain values (which must not be indexed
          // but must not break anything either).
          if (i % 3 == 0) {
            // Rewrite only the lower half of the seeds. The upper half stays
            // immutable, which is what lets the readers assert an exact score
            // for it: comparing against a value that another thread is allowed
            // to replace cannot be sound.
            cache.vectorPut("seed" + std::to_string(local_gen() % 100), vec);
          } else if (i % 2 == 0) {
            cache.vectorPut("w" + std::to_string(t) + "-" + std::to_string(i), vec);
          } else {
            cache.put("p" + std::to_string(t) + "-" + std::to_string(i), "plain-value");
          }
          if (i % 50 == 0) {
            cache.remove("seed" + std::to_string(local_gen() % 200));
          }
          writes.fetch_add(1);
        }
      });
    }

    // Stop the readers once the writers are done.
    for (std::thread &writer : writers) {
      writer.join();
    }
    stop.store(true);
    for (std::thread &reader : readers) {
      reader.join();
    }

    std::printf(
        "%-22s %zu reads / %zu writes interleaved, %zu/%zu vanished "
        "after the re-check\n",
        "mixed-concurrency",
        reads.load(),
        writes.load(),
        vanished.load(),
        hits.load());
    CHECK(hits.load() > 0);
    // <= 0.1% of hits is the inherent window; a real ghost storm is orders of
    // magnitude above it.
    CHECK(vanished.load() * 1000 <= hits.load());
    const auto stats = cache.ann_stats();
    CHECK(!stats.empty());
    // Every indexed key must still be resident: the removal paths keep up.
    CHECK(stats[0].live <= cache.size());
  }

  // ---------------------------------------------------------------
  // 9. Enabling under write load must refuse, not publish a partial index.
  //
  // The rebuild snapshots the cache and then spends seconds building. A write
  // that lands inside that window is invisible to the build, so publishing the
  // result would leave a silently incomplete index. The contract is therefore
  // "enable while quiescent"; the implementation enforces it instead of
  // trusting callers.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 32;
    Cache cache(1024, 8);
    for (size_t i = 0; i < 4000; ++i) {
      cache.vectorPut("v" + std::to_string(i), random_vector(gen, kDim, 1.0f));
    }

    std::atomic<bool> stop {false};
    std::atomic<size_t> writes {0};
    std::thread writer([&]() {
      while (!stop.load()) {
        cache.put("noise", "one-byte-value");
        cache.remove("noise");
        writes.fetch_add(1);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
    });

    Cache::AnnConfig config;
    config.dim = kDim;
    const bool enabled = cache.enable_ann_index(config);

    stop.store(true);
    writer.join();

    std::printf("%-22s enable returned %s after %zu concurrent writes\n",
                "enable-race",
                enabled ? "true" : "false",
                writes.load());
    CHECK(!enabled);                  // refused, rather than silently partial
    CHECK(!cache.ann_enabled());      // nothing was published
    CHECK(cache.ann_stats().empty()); // and no half-built instance is visible
    // The cache still answers, through the exact path.
    CHECK(cache.vectorSearchScored(random_vector(gen, kDim, 1.0f), 5, 0).size() == 5);
  }

  // ---------------------------------------------------------------
  // 10. T14: ShardedCache must NOT hardcode graph "vec:" prefix.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    const std::string raw_vec_bytes =
        VectorOps::Serialize(std::vector<float>(kDim, 1.0f));

    Cache cache(128, 4);
    Cache::AnnConfig config;
    config.dim = kDim;
    CHECK(cache.enable_ann_index(config));
    // Only the single requested primary index exists (no hidden graph cosine index).
    CHECK(cache.ann_stats().size() == 1);

    // Plain put with "vec:" prefix must NOT be auto-indexed into the generic L2 index.
    cache.put("vec:node1", raw_vec_bytes);
    CHECK(cache.ann_stats()[0].live == 0);

    // Explicit vectorPut enters the primary index as expected.
    cache.vectorPut("typed:v1", std::vector<float>(kDim, 1.0f));
    CHECK(cache.ann_stats()[0].live == 1);

    // An upper layer can independently register a named cosine index for "vec:".
    Cache::AnnConfig graph_cfg;
    graph_cfg.dim = kDim;
    graph_cfg.key_prefix = "vec:";
    graph_cfg.metric = minkv::vector::AnnMetric::COSINE;
    CHECK(cache.enable_named_ann_index("graph:vec", graph_cfg));
    CHECK(cache.named_ann_enabled("graph:vec"));
    CHECK(cache.ann_stats().size() == 2);

    auto graph_hits =
        cache.search_named_ann_index("graph:vec", std::vector<float>(kDim, 1.0f), 5);
    CHECK(graph_hits.has_value() && graph_hits->size() == 1 &&
          graph_hits->front().first == "vec:node1");

    // Removing the key removes it from the named index too (no deleted keys returned).
    CHECK(cache.remove("vec:node1"));
    auto after_del =
        cache.search_named_ann_index("graph:vec", std::vector<float>(kDim, 1.0f), 5);
    CHECK(after_del.has_value() && after_del->empty());

    cache.disable_named_ann_index("graph:vec");
    CHECK(!cache.named_ann_enabled("graph:vec"));
    CHECK(cache.ann_stats().size() == 1);
    std::printf("%-22s sharded layer is prefix-agnostic\n", "t14-no-graph-prefix");
  }

  // ---------------------------------------------------------------
  // 11. T14: Same-length plain string vs prefixed exact/ANN parity & dim mismatch.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    Cache cache(256, 4);
    const std::vector<float> target(kDim, 1.0f);
    const std::string target_bytes = VectorOps::Serialize(target);

    // Same-length plain strings outside "emb:" namespace (identical bytes to target!).
    for (int i = 0; i < 20; ++i) {
      cache.put("plain:" + std::to_string(i), target_bytes);
    }
    // Prefixed vectors of dim 8 and dim 12.
    std::vector<std::pair<std::string, float>> ref_scores;
    for (int i = 0; i < 30; ++i) {
      std::vector<float> v(kDim, 1.0f + 0.1f * static_cast<float>(i));
      const std::string k = "emb:" + std::to_string(i);
      cache.vectorPut(k, v);
      ref_scores.emplace_back(k,
                              VectorOps::L2DistanceSquare(target.data(), v.data(), kDim));
    }
    for (int i = 0; i < 10; ++i) {
      cache.vectorPut("emb:d12:" + std::to_string(i), std::vector<float>(12, 0.5f));
    }
    std::sort(ref_scores.begin(), ref_scores.end(), [](const auto &a, const auto &b) {
      return a.second < b.second;
    });

    // Per-shard exact search with prefix matches reference scan and excludes "plain:*".
    const auto exact_keys = cache.vectorSearchExact(target, 5, "emb:");
    CHECK(exact_keys.size() == 5);
    for (size_t i = 0; i < 5; ++i) {
      CHECK(exact_keys[i] == ref_scores[i].first);
      CHECK(exact_keys[i].rfind("emb:", 0) == 0);
    }

    // Enable prefixed ANN index: both ANN and exact fallback exclude "plain:*".
    Cache::AnnConfig cfg;
    cfg.dim = kDim;
    cfg.key_prefix = "emb:";
    CHECK(cache.enable_ann_index(cfg));

    const auto ann_hits = cache.vectorSearchScored(target, 5, 64, false);
    const auto exact_hits = cache.vectorSearchScored(target, 5, 64, true);
    CHECK(ann_hits.size() == 5 && exact_hits.size() == 5);
    for (size_t i = 0; i < 5; ++i) {
      CHECK(ann_hits[i].first == ref_scores[i].first);
      CHECK(exact_hits[i].first == ref_scores[i].first);
    }

    // Dimension mismatch falls back to exact scan while still respecting "emb:".
    const auto dim12_hits = cache.vectorSearchScored(std::vector<float>(12, 0.5f), 5, 64);
    CHECK(dim12_hits.size() == 5);
    for (const auto &hit : dim12_hits) {
      CHECK(hit.first.rfind("emb:d12:", 0) == 0);
    }
    std::printf("%-22s exact/ANN match reference, plain blobs excluded\n",
                "t14-same-len-exact");
  }

  // ---------------------------------------------------------------
  // 12. T14: Recovery rebuilds raw-byte vectors & excludes expired/deleted keys.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    minkv_test::ScopedTempDir tmp("minkv_t14_recovery");
    const std::string data_dir = tmp.child("data");
    const std::vector<float> q(kDim, 2.0f);

    {
      Cache cache(128, 4);
      cache.enable_persistence(data_dir, 10);
      minkv::db::SimpleCheckpointManager<std::string, std::string>::CheckpointConfig
          cp_cfg;
      cp_cfg.data_dir = data_dir;
      minkv::db::SimpleCheckpointManager<std::string, std::string> cp(&cache, cp_cfg);

      // Persist raw-byte vectors + an expiring vector + a removed vector + plain blob.
      cache.put("emb:keep1", VectorOps::Serialize(std::vector<float>(kDim, 2.0f)));
      cache.put("emb:keep2", VectorOps::Serialize(std::vector<float>(kDim, 2.5f)));
      cache.put("emb:exp", VectorOps::Serialize(std::vector<float>(kDim, 2.0f)), 25);
      cache.put("emb:del", VectorOps::Serialize(std::vector<float>(kDim, 2.0f)));
      cache.put("plain:blob", VectorOps::Serialize(std::vector<float>(kDim, 2.0f)));
      CHECK(cache.remove("emb:del"));
      CHECK(cp.checkpoint_now());
      cache.disable_persistence();
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(40));

    {
      Cache recovered(128, 4);
      Cache::AnnConfig cfg;
      cfg.dim = kDim;
      cfg.key_prefix = "emb:";
      CHECK(recovered.enable_ann_index(cfg));

      recovered.enable_persistence(data_dir, 10);
      minkv::db::SimpleCheckpointManager<std::string, std::string>::CheckpointConfig
          cp_cfg;
      cp_cfg.data_dir = data_dir;
      minkv::db::SimpleCheckpointManager<std::string, std::string> cp(&recovered, cp_cfg);
      CHECK(cp.recover_from_disk());

      const auto hits = recovered.vectorSearchScored(q, 5, 64, false);
      CHECK(hits.size() == 2);
      CHECK(hits[0].first == "emb:keep1");
      CHECK(hits[1].first == "emb:keep2");
      CHECK(recovered.ann_stats().size() == 1 && recovered.ann_stats()[0].live == 2);
      recovered.disable_persistence();
    }
    std::printf("%-22s raw-byte recovery excludes expired/deleted/plain\n",
                "t14-recovery");
  }

  // ---------------------------------------------------------------
  // 13. T14: Concurrent index enable/disable with readers & writers.
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 8;
    Cache cache(256, 4);
    for (int i = 0; i < 64; ++i) {
      cache.vectorPut("c" + std::to_string(i), random_vector(gen, kDim, 1.0f));
    }

    std::atomic<bool> stop {false};
    std::thread toggler([&]() {
      Cache::AnnConfig cfg;
      cfg.dim = kDim;
      for (int i = 0; i < 20; ++i) {
        (void)cache.enable_ann_index(cfg);
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
        cache.disable_ann_index();
      }
      stop.store(true, std::memory_order_release);
    });

    std::thread writer([&]() {
      std::mt19937 lgen(777);
      int idx = 0;
      while (!stop.load(std::memory_order_acquire)) {
        const std::string k = "c" + std::to_string(idx % 64);
        if (idx % 5 == 0) {
          cache.remove(k);
        } else {
          cache.vectorPut(k, random_vector(lgen, kDim, 1.0f));
        }
        ++idx;
      }
    });

    std::thread reader([&]() {
      std::mt19937 lgen(999);
      while (!stop.load(std::memory_order_acquire)) {
        const auto q = random_vector(lgen, kDim, 1.0f);
        const auto res = cache.vectorSearchScored(q, 5, 32, false);
        CHECK(res.size() <= 5);
      }
    });

    toggler.join();
    writer.join();
    reader.join();

    // After quiescing, enable succeeds and returns zero deleted keys.
    Cache::AnnConfig cfg;
    cfg.dim = kDim;
    CHECK(cache.enable_ann_index(cfg));
    assert_no_ghost(cache, random_vector(gen, kDim, 1.0f), 10);
    std::printf("%-22s concurrent enable/disable safe\n", "t14-toggle-race");
  }

  // ---------------------------------------------------------------
  // 14. T02/V3.1-V3.2: Single notification per vectorPut / put / update_in_place.
  // ---------------------------------------------------------------
  {
    // V3.1: compact_ratio=0.99 prevents auto-compaction from hiding a duplicate upsert.
    {
      Cache cache(64, 4);
      Cache::AnnConfig primary_cfg;
      primary_cfg.dim = 2;
      primary_cfg.compact_ratio = 0.99;
      CHECK(cache.enable_ann_index(primary_cfg));

      Cache::AnnConfig named_cfg;
      named_cfg.dim = 2;
      named_cfg.key_prefix = "emb:";
      named_cfg.compact_ratio = 0.99;
      CHECK(cache.enable_named_ann_index("emb", named_cfg));

      cache.vectorPut("emb:k", {1.0f, 2.0f});
      const auto stats1 = cache.ann_stats();
      CHECK(stats1.size() == 2);
      const auto &p1 = stats1[0];
      const auto &n1 = stats1[1];
      std::printf("%-22s after first vectorPut: primary=(%zu,%zu) named=(%zu,%zu)\n",
                  "t02-single-notify",
                  p1.live,
                  p1.tombstones,
                  n1.live,
                  n1.tombstones);
      CHECK(p1.live == 1 && p1.tombstones == 0);
      CHECK(n1.live == 1 && n1.tombstones == 0);

      // V3.2: Overwriting the same key once adds exactly one tombstone per slot.
      cache.vectorPut("emb:k", {3.0f, 4.0f});
      const auto stats2 = cache.ann_stats();
      CHECK(stats2.size() == 2);
      const auto &p2 = stats2[0];
      const auto &n2 = stats2[1];
      CHECK(p2.live == 1 && p2.tombstones == 1);
      CHECK(n2.live == 1 && n2.tombstones == 1);
    }

    // V3.2: Plain put and update_in_place update only matching prefixed slot, never
    // unprefixed primary slot; non-matching keys enter neither.
    {
      Cache cache(64, 4);
      Cache::AnnConfig primary_cfg;
      primary_cfg.dim = 2;
      primary_cfg.compact_ratio = 0.99;
      CHECK(cache.enable_ann_index(primary_cfg));

      Cache::AnnConfig named_cfg;
      named_cfg.dim = 2;
      named_cfg.key_prefix = "emb:";
      named_cfg.compact_ratio = 0.99;
      CHECK(cache.enable_named_ann_index("emb", named_cfg));

      const std::string raw1 = VectorOps::Serialize({1.0f, 2.0f});
      const std::string raw2 = VectorOps::Serialize({3.0f, 4.0f});
      cache.put("emb:p", raw1);
      cache.update_in_place("emb:u",
                            [&](const std::optional<std::string> &) { return raw2; });
      cache.put("other:p", raw1);

      const auto stats = cache.ann_stats();
      CHECK(stats.size() == 2);
      const auto &p = stats[0];
      const auto &n = stats[1];
      CHECK(p.live == 0 && p.tombstones == 0);
      CHECK(n.live == 2 && n.tombstones == 0);
      std::printf("%-22s plain put/update_in_place routing verified\n",
                  "t02-plain-routing");
    }
  }

  // ---------------------------------------------------------------
  // 15. T02/V3.3: Concurrent same-key same-dim overwrite observation (no ghost guarantee).
  // ---------------------------------------------------------------
  {
    constexpr size_t kDim = 4;
    Cache cache(256, 4);
    Cache::AnnConfig cfg;
    cfg.dim = kDim;
    CHECK(cache.enable_ann_index(cfg));

    // Populate background vectors far from both endpoints so candidate recall is
    // observable.
    for (int i = 0; i < 64; ++i) {
      cache.vectorPut("bg:" + std::to_string(i),
                      {50.0f + static_cast<float>(i), 50.0f, 50.0f, 50.0f});
    }

    const std::vector<float> v_old {0.0f, 0.0f, 0.0f, 0.0f};
    const std::vector<float> v_new {100.0f, 100.0f, 100.0f, 100.0f};
    size_t recall_hits = 0;
    size_t recall_misses = 0;
    constexpr int kRounds = 40;

    for (int r = 0; r < kRounds; ++r) {
      std::atomic<bool> go {false};
      std::thread t1([&]() {
        while (!go.load(std::memory_order_acquire)) {
        }
        cache.vectorPut("hot:key", v_old);
      });
      std::thread t2([&]() {
        while (!go.load(std::memory_order_acquire)) {
        }
        cache.vectorPut("hot:key", v_new);
      });
      go.store(true, std::memory_order_release);
      t1.join();
      t2.join();

      const auto live_vec = cache.vectorGet("hot:key");
      CHECK(live_vec.size() == kDim);
      const auto exact = cache.vectorSearchScored(live_vec, 1, 64, true);
      const auto ann = cache.vectorSearchScored(live_vec, 1, 64, false);
      CHECK(!exact.empty() && exact.front().first == "hot:key");
      if (!ann.empty() && ann.front().first == "hot:key") {
        ++recall_hits;
      } else {
        ++recall_misses;
      }
    }

    // Delete and verify zero ghost nodes.
    CHECK(cache.remove("hot:key"));
    assert_no_ghost(cache, v_old, 5);
    assert_no_ghost(cache, v_new, 5);
    std::printf(
        "%-22s concurrent overwrite recall=%zu/%d (stale-publish misses=%zu; "
        "not guaranteed by dedup)\n",
        "t02-overwrite-obs",
        recall_hits,
        kRounds,
        recall_misses);
  }

  std::printf("=== all consistency tests passed ===\n");
  return 0;
}
