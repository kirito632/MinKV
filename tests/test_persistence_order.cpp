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
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <map>
#include <mutex>
#include <random>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "core/sharded_cache.h"
#include "persistence/checkpoint_manager.h"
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

std::string fresh_dir(int id) {
  static minkv_test::ScopedTempDir root("order");
  const std::string dir = root.child(std::to_string(id));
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
    CHECK(cache.current_lsn() >= 2);
    memory_state = cache.export_all_data();
  }
  // 校验 WAL 记录严格按 LSN 单调且恢复后与内存一致
  {
    minkv::db::WriteAheadLog wal(dir);
    std::vector<minkv::db::LogEntry> entries;
    CHECK(wal.read_after_snapshot_strict(0, entries));
    CHECK(entries.size() == 2);
    CHECK(entries[0].lsn != entries[1].lsn);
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

size_t count_snapshots(const std::string &dir) {
  const std::string snap_dir = dir + "/snapshots";
  if (!std::filesystem::exists(snap_dir)) {
    return 0;
  }
  size_t count = 0;
  for (const auto &entry : std::filesystem::directory_iterator(snap_dir)) {
    if (entry.is_regular_file() && entry.path().extension() == ".bin") {
      ++count;
    }
  }
  return count;
}

std::vector<std::string> list_wal_paths(const std::string &dir) {
  minkv::db::WriteAheadLog reader(dir);
  return reader.list_wal_files();
}

void case_t11_two_barrier_pause_export_and_new_file_sync() {
  const std::string dir = fresh_dir(5001);
  std::map<std::string, std::string> memory_state;

  {
    Cache cache(64, 4);
    cache.enable_persistence(dir, 5);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    Manager manager(&cache, cfg);

    cache.put("a1", "v1");
    cache.put("a2", "v2");
    cache.put("a3", "v3");
    const uint64_t expected_cut_lsn = cache.current_lsn();
    CHECK(expected_cut_lsn == 3);

    std::mutex mu;
    std::condition_variable cv;
    bool export_entered = false;
    bool allow_export = false;

    bool new_sync_entered = false;
    bool allow_new_sync = false;
    std::atomic<bool> block_next_sync {false};

    cache.set_checkpoint_before_export_hook_for_test([&]() {
      std::unique_lock<std::mutex> lk(mu);
      export_entered = true;
      cv.notify_all();
      cv.wait(lk, [&]() { return allow_export; });
    });

    minkv::base::GroupCommitManager::TestHooks hooks;
    hooks.sync_fn = [&](minkv::base::AppendFile &file) {
      if (block_next_sync.load(std::memory_order_acquire)) {
        std::unique_lock<std::mutex> lk(mu);
        new_sync_entered = true;
        cv.notify_all();
        cv.wait(lk, [&]() { return allow_new_sync; });
      }
      file.sync();
    };
    cache.set_gcm_test_hooks_for_test(hooks);

    std::future<bool> cp_future =
        std::async(std::launch::async, [&]() { return manager.checkpoint_now(); });

    {
      std::unique_lock<std::mutex> lk(mu);
      cv.wait(lk, [&]() { return export_entered; });
    }

    // 导出暂停期间写入 L 之后的新记录（并阻止新文件同步，先观察切分与未发布状态）
    block_next_sync.store(true, std::memory_order_release);
    cache.put("b1", "after_cut_1");
    cache.remove("a2");
    cache.put("b2", "after_cut_2");

    // 等待新文件同步钩子命中：说明旧文件已完成同步并轮转到 wal_2.log，新记录已写入
    // wal_2.log
    {
      std::unique_lock<std::mutex> lk(mu);
      cv.wait(lk, [&]() { return new_sync_entered; });
    }

    // 检查 wal_1.log 最大 LSN <= L，且新记录只进入 wal_2.log
    {
      minkv::db::WriteAheadLog scanner(dir);
      auto scan1 = scanner.scanFile(dir + "/wal_1.log");
      CHECK(scan1.status == minkv::db::WriteAheadLog::ParseStatus::kOk);
      uint64_t max_lsn_1 = 0;
      for (const auto &e : scan1.entries) {
        max_lsn_1 = std::max(max_lsn_1, e.lsn);
      }
      CHECK(max_lsn_1 <= expected_cut_lsn);
    }

    // 放行分片导出，但仍暂停新文件同步：快照不得发布，旧文件 wal_1.log 不得清理
    {
      std::lock_guard<std::mutex> lk(mu);
      allow_export = true;
    }
    cv.notify_all();
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    CHECK(cp_future.wait_for(std::chrono::milliseconds(0)) ==
          std::future_status::timeout);
    CHECK(count_snapshots(dir) == 0);
    CHECK(std::filesystem::exists(dir + "/wal_1.log"));

    // 放行新文件同步：检查点应完成，快照以 L 发布，且 wal_1.log 在本次即被清理
    {
      std::lock_guard<std::mutex> lk(mu);
      allow_new_sync = true;
    }
    cv.notify_all();
    CHECK(cp_future.get());
    CHECK(count_snapshots(dir) == 1);
    CHECK(!std::filesystem::exists(dir + "/wal_1.log"));
    CHECK(std::filesystem::exists(dir + "/wal_2.log"));

    // 验证 wal_2.log 只含 > L 的记录
    {
      minkv::db::WriteAheadLog scanner(dir);
      auto scan2 = scanner.scanFile(dir + "/wal_2.log");
      CHECK(scan2.status == minkv::db::WriteAheadLog::ParseStatus::kOk);
      CHECK(scan2.entries.size() == 3);
      for (const auto &e : scan2.entries) {
        CHECK(e.lsn > expected_cut_lsn);
      }
    }

    memory_state = cache.export_all_data();
    cache.set_checkpoint_before_export_hook_for_test(nullptr);
    cache.set_gcm_test_hooks_for_test({});
    cache.disable_persistence();
  }

  compare(dir, memory_state, "t11-two-barrier", 0);
  std::printf("case t11-two-barrier-pause       ok\n");
}

void case_t11_no_new_writes_during_checkpoint() {
  const std::string dir = fresh_dir(5002);
  std::map<std::string, std::string> memory_state;
  {
    Cache cache(64, 4);
    cache.enable_persistence(dir, 5);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    Manager manager(&cache, cfg);

    cache.put("only1", "v1");
    cache.put("only2", "v2");
    CHECK(manager.checkpoint_now());
    CHECK(count_snapshots(dir) == 1);
    CHECK(!std::filesystem::exists(dir + "/wal_1.log"));
    CHECK(std::filesystem::exists(dir + "/wal_2.log"));
    memory_state = cache.export_all_data();
    cache.disable_persistence();
  }
  compare(dir, memory_state, "t11-no-new-writes", 0);
  std::printf("case t11-no-new-writes           ok\n");
}

void case_t11_interleaved_clear_put_delete_eviction_during_checkpoint() {
  const std::string dir = fresh_dir(5003);
  std::map<std::string, std::string> memory_state;
  {
    // 4 分片、每分片小容量以同时触发跨分片淘汰、CLEAR、PUT、DELETE 与检查点交错
    Cache cache(3, 4);
    cache.enable_persistence(dir, 2);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    Manager manager(&cache, cfg);

    std::atomic<bool> stop {false};
    std::vector<std::thread> workers;
    for (int t = 0; t < 4; ++t) {
      workers.emplace_back([&, t]() {
        std::mt19937 gen(1337u * static_cast<unsigned>(t + 1));
        for (int i = 0; i < 400 && !stop.load(std::memory_order_acquire); ++i) {
          const std::string key = "k" + std::to_string(gen() % 20);
          const int op = i % 25;
          if (op == 0 && t == 0) {
            cache.clear();
          } else if (op % 5 == 0) {
            cache.remove(key);
          } else {
            cache.put(key, "val_" + std::to_string(t) + "_" + std::to_string(i));
          }
        }
      });
    }

    for (int cp = 0; cp < 4; ++cp) {
      CHECK(manager.checkpoint_now());
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }

    for (auto &w : workers) {
      w.join();
    }
    memory_state = cache.export_all_data();
    cache.disable_persistence();
  }
  compare(dir, memory_state, "t11-interleaved", 0);
  std::printf("case t11-interleaved-clear-evict ok\n");
}

void case_t11_rotation_failure_modes() {
  enum class FailKind { kOldSync, kNewOpen, kDirFsync, kMarkerEnqueue };
  const std::pair<FailKind, const char *> cases[] = {
      {FailKind::kOldSync, "old-sync-fail"},
      {FailKind::kNewOpen, "new-open-fail"},
      {FailKind::kDirFsync, "dir-fsync-fail"},
      {FailKind::kMarkerEnqueue, "marker-enqueue-fail"},
  };

  int id = 5010;
  for (const auto &[kind, label] : cases) {
    const std::string dir = fresh_dir(id++);
    std::map<std::string, std::string> expected;
    {
      Cache cache(64, 4);
      cache.enable_persistence(dir, 5);
      Manager::CheckpointConfig cfg;
      cfg.data_dir = dir;
      cfg.auto_cleanup = false;
      Manager manager(&cache, cfg);

      cache.put("stable_a", "1");
      cache.put("stable_b", "2");
      expected = cache.export_all_data();

      // 先确保已有数据落盘（如果是 kOldSync 失败则不提前 flush，或即使已 flush
      // 也要验证失败行为）
      if (kind != FailKind::kOldSync) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      }

      minkv::base::GroupCommitManager::TestHooks hooks;
      if (kind == FailKind::kOldSync) {
        hooks.rotate_sync_old_fn = [](minkv::base::AppendFile &) {
          throw std::runtime_error("injected old WAL sync failure");
        };
      } else if (kind == FailKind::kNewOpen) {
        hooks.rotate_open_new_fn =
            [](const std::string &) -> std::unique_ptr<minkv::base::AppendFile> {
          throw std::runtime_error("injected new WAL open failure");
        };
      } else if (kind == FailKind::kDirFsync) {
        hooks.rotate_fsync_dir_fn = [](const std::string &) {
          throw std::runtime_error("injected parent dir fsync failure");
        };
      } else if (kind == FailKind::kMarkerEnqueue) {
        cache.fail_next_rotation_enqueue_for_test();
      }
      cache.set_gcm_test_hooks_for_test(hooks);

      // 检查点必须失败，不得发布不完整快照，也不得清理未覆盖 WAL
      CHECK(!manager.checkpoint_now());
      CHECK(count_snapshots(dir) == 0);
      CHECK(std::filesystem::exists(dir + "/wal_1.log"));

      // 写线程故障后，后续持久化写必须被拒绝，不能降级为静默内存写入
      if (kind != FailKind::kMarkerEnqueue) {
        bool write_rejected = false;
        try {
          cache.put("must_reject", "x");
        } catch (const std::runtime_error &) {
          write_rejected = true;
        }
        CHECK(write_rejected);
        CHECK(!cache.get("must_reject").has_value());
      }

      // 关闭时允许 disable_persistence 报告写线程错误
      try {
        cache.disable_persistence();
      } catch (const std::runtime_error &) {
      }
    }

    // 除 kOldSync 外（数据已在前一步刷盘），重启后应完整恢复先前数据
    if (kind != FailKind::kOldSync) {
      compare(dir, expected, label, 0);
    }
    std::printf("case t11-%-23s ok\n", label);
  }
}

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
        CHECK(cache.current_lsn() > 0);
        memory_state = cache.export_all_data();
      }
      {
        minkv::db::WriteAheadLog wal(dir);
        std::vector<minkv::db::LogEntry> entries;
        CHECK(wal.read_after_snapshot_strict(0, entries));
        CHECK(!entries.empty());
      }
      compare(dir, memory_state, phase.name, round);
      std::printf("phase %-9s round %d: %zu live keys agree\n",
                  phase.name,
                  round,
                  memory_state.size());
    }
  }

  case_t11_two_barrier_pause_export_and_new_file_sync();
  case_t11_no_new_writes_during_checkpoint();
  case_t11_interleaved_clear_put_delete_eviction_during_checkpoint();
  case_t11_rotation_failure_modes();

  std::printf("=== memory and recovered state agree ===\n");
  return 0;
}
