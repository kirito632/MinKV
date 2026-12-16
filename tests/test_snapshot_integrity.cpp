/**
 * @file test_snapshot_integrity.cpp
 * @brief T02 regression tests: remove shard auto-disable and protect snapshot
 *        completeness & publish atomicity.
 */

#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <future>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "base/serializer.h"
#include "core/sharded_cache.h"
#include "persistence/checkpoint_manager.h"
#include "test_temp_dir.h"

// Snapshot creation and recovery must also execute under NDEBUG.
#define CHECK(cond)                                                                  \
  do {                                                                               \
    if (!(cond)) {                                                                   \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                  \
    }                                                                                \
  } while (false)

namespace {

using StrCache = minkv::db::ShardedCache<std::string, std::string>;
using StrManager = minkv::db::SimpleCheckpointManager<std::string, std::string>;

struct CustomUserError : public std::runtime_error {
  using std::runtime_error::runtime_error;
};

StrManager::CheckpointConfig make_config(const std::string &dir) {
  StrManager::CheckpointConfig cfg;
  cfg.data_dir = dir;
  cfg.auto_cleanup = false;
  return cfg;
}

size_t count_snapshot_bins(const std::string &dir) {
  const auto snap_dir = std::filesystem::path(dir) / "snapshots";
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

size_t count_tmp_files(const std::string &dir) {
  const auto snap_dir = std::filesystem::path(dir) / "snapshots";
  if (!std::filesystem::exists(snap_dir)) {
    return 0;
  }
  size_t count = 0;
  for (const auto &entry : std::filesystem::directory_iterator(snap_dir)) {
    if (entry.is_regular_file() && entry.path().extension() == ".tmp") {
      ++count;
    }
  }
  return count;
}

size_t count_wal_files(const std::string &dir) {
  size_t count = 0;
  for (const auto &entry : std::filesystem::directory_iterator(dir)) {
    if (entry.is_regular_file() && entry.path().extension() == ".log") {
      ++count;
    }
  }
  return count;
}

// 1. Single shard writes A, user update callback throws 5 times in a row.
//    Exception propagates as-is; shard is never disabled; get/size/export/
//    snapshot/restart/clear all stay consistent.
void case_callback_throws_never_disables_shard() {
  minkv_test::ScopedTempDir tmp("t02_callback_throws");
  const std::string dir = tmp.path();

  {
    StrCache cache(16, 1);
    cache.enable_persistence(dir, 10);
    StrManager mgr(&cache, make_config(dir));

    cache.put("A", "alpha");
    CHECK(cache.get("A").value() == "alpha");

    for (int i = 0; i < 5; ++i) {
      bool caught_exact = false;
      try {
        cache.update_in_place("A",
                              [i](const std::optional<std::string> &cur) -> std::string {
                                CHECK(cur.has_value() && *cur == "alpha");
                                throw CustomUserError("boom-" + std::to_string(i));
                              });
      } catch (const CustomUserError &e) {
        caught_exact = (std::string(e.what()) == "boom-" + std::to_string(i));
      }
      CHECK(caught_exact);
    }

    // 多次回调异常后缓存与分片仍保持完整可用（不再依赖已清退的空壳 HealthStatus）
    CHECK(cache.get("A").value() == "alpha");
    CHECK(cache.size() == 1);
    auto exported = cache.export_all_data();
    CHECK(exported.size() == 1);
    CHECK(exported.at("A") == "alpha");

    CHECK(mgr.checkpoint_now());
    CHECK(count_snapshot_bins(dir) == 1);
  }

  // Restart and verify A is still present, then clear it and verify deletion persists.
  {
    StrCache cache(16, 1);
    cache.enable_persistence(dir, 10);
    StrManager mgr(&cache, make_config(dir));
    CHECK(mgr.recover_from_disk());
    CHECK(cache.size() == 1);
    CHECK(cache.get("A").value() == "alpha");

    cache.clear();
    CHECK(cache.size() == 0);
    CHECK(!cache.get("A").has_value());
  }

  {
    StrCache cache(16, 1);
    cache.enable_persistence(dir, 10);
    StrManager mgr(&cache, make_config(dir));
    CHECK(mgr.recover_from_disk());
    CHECK(cache.size() == 0);
    CHECK(!cache.get("A").has_value());
  }

  std::printf("case callback-throws-never-disables-shard ok\n");
}

// Custom value type whose copy constructor can fail on demand during export.
struct ThrowingCopyValue {
  std::string payload;

  static std::atomic<int> fail_on_copy_countdown;

  ThrowingCopyValue() = default;

  explicit ThrowingCopyValue(std::string s) : payload(std::move(s)) {}

  ThrowingCopyValue(const ThrowingCopyValue &other) : payload(other.payload) {
    int prev = fail_on_copy_countdown.load(std::memory_order_acquire);
    while (prev > 0) {
      if (fail_on_copy_countdown.compare_exchange_weak(
              prev, prev - 1, std::memory_order_acq_rel)) {
        if (prev == 1) {
          throw std::runtime_error("injected copy failure during export");
        }
        break;
      }
    }
  }

  ThrowingCopyValue(ThrowingCopyValue &&) noexcept = default;
  ThrowingCopyValue &operator=(const ThrowingCopyValue &) = default;
  ThrowingCopyValue &operator=(ThrowingCopyValue &&) noexcept = default;

  bool operator==(const ThrowingCopyValue &other) const {
    return payload == other.payload;
  }
};

std::atomic<int> ThrowingCopyValue::fail_on_copy_countdown {0};

} // namespace

namespace minkv {
template <>
constexpr bool is_serializable_v<ThrowingCopyValue> = true;

template <>
struct Serializer<ThrowingCopyValue> {
  static std::string serialize(const ThrowingCopyValue &v) { return v.payload; }

  static ThrowingCopyValue deserialize(const std::string &s) {
    return ThrowingCopyValue(s);
  }
};
} // namespace minkv

namespace {

// 2. Shard export exception must propagate out of capture_checkpoint_cut()
//    and prevent checkpoint_now() from publishing a partial snapshot.
void case_export_exception_aborts_checkpoint() {
  minkv_test::ScopedTempDir tmp("t02_export_exception");
  const std::string dir = tmp.path();

  using ValCache = minkv::db::ShardedCache<std::string, ThrowingCopyValue>;
  using ValManager = minkv::db::SimpleCheckpointManager<std::string, ThrowingCopyValue>;

  {
    ValCache cache(16, 2);
    cache.enable_persistence(dir, 10);
    ValManager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    ValManager mgr(&cache, cfg);

    ThrowingCopyValue::fail_on_copy_countdown.store(0, std::memory_order_release);
    cache.put("k1", ThrowingCopyValue("v1"));
    cache.put("k2", ThrowingCopyValue("v2"));
    cache.put("k3", ThrowingCopyValue("v3"));

    // Arm copy failure on 2nd copy during snapshot_records() -> mid-export failure.
    ThrowingCopyValue::fail_on_copy_countdown.store(2, std::memory_order_release);
    bool cut_threw = false;
    try {
      (void)cache.capture_checkpoint_cut();
    } catch (const std::runtime_error &) {
      cut_threw = true;
    }
    CHECK(cut_threw);

    // Arm again for checkpoint_now(): must return false and write NO snapshot.
    ThrowingCopyValue::fail_on_copy_countdown.store(2, std::memory_order_release);
    CHECK(!mgr.checkpoint_now());
    CHECK(count_snapshot_bins(dir) == 0);
    CHECK(count_tmp_files(dir) == 0);
    CHECK(count_wal_files(dir) >= 1);

    // Disarm and verify normal checkpoint succeeds.
    ThrowingCopyValue::fail_on_copy_countdown.store(0, std::memory_order_release);
    CHECK(mgr.checkpoint_now());
    CHECK(count_snapshot_bins(dir) == 1);
  }

  {
    ValCache cache(16, 2);
    cache.enable_persistence(dir, 10);
    ValManager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    cfg.auto_cleanup = false;
    ValManager mgr(&cache, cfg);
    CHECK(mgr.recover_from_disk());
    CHECK(cache.size() == 3);
    CHECK(cache.get("k1")->payload == "v1");
    CHECK(cache.get("k2")->payload == "v2");
    CHECK(cache.get("k3")->payload == "v3");
  }

  std::printf("case export-exception-aborts-checkpoint ok\n");
}

enum class FailStage { kWrite, kFsyncFile, kCloseFile, kRenameFile, kFsyncDir };

void run_publish_failure_stage(FailStage stage, const char *label) {
  minkv_test::ScopedTempDir tmp(std::string("t02_fail_") + label);
  const std::string dir = tmp.path();

  {
    StrCache cache(64, 2);
    cache.enable_persistence(dir, 10);
    StrManager mgr(&cache, make_config(dir));

    cache.put("k1", "v1");
    CHECK(mgr.checkpoint_now());
    CHECK(count_snapshot_bins(dir) == 1);

    cache.put("k2", "v2");
    cache.put("k3", "v3");

    StrManager::SnapshotFileOps ops;
    switch (stage) {
      case FailStage::kWrite:
        ops.write_all = [](int, const struct iovec *, int) {
          return false;
        };
        break;
      case FailStage::kFsyncFile:
        ops.fsync_file = [](int) {
          return -1;
        };
        break;
      case FailStage::kCloseFile:
        ops.close_file = [](int fd) {
          ::close(fd);
          return -1;
        };
        break;
      case FailStage::kRenameFile:
        ops.rename_file = [](const char *, const char *) {
          return -1;
        };
        break;
      case FailStage::kFsyncDir:
        ops.fsync_dir = [](const std::string &) {
          return false;
        };
        break;
    }

    const size_t wal_before = count_wal_files(dir);
    mgr.set_snapshot_file_ops_for_test(std::move(ops));
    CHECK(!mgr.checkpoint_now());
    CHECK(count_tmp_files(dir) == 0);

    // WAL files needed for recovery must not have been cleaned up.
    CHECK(count_wal_files(dir) >= wal_before);

    if (stage == FailStage::kFsyncDir) {
      // Rename already happened, so the new complete snapshot is on disk.
      CHECK(count_snapshot_bins(dir) == 2);
    } else {
      // Failure before rename: only the previous complete snapshot exists.
      CHECK(count_snapshot_bins(dir) == 1);
    }

    // Subsequent write after failed checkpoint must also be recoverable.
    cache.put("k4", "v4");
  }

  // Restart and verify all synced data is recovered cleanly.
  {
    StrCache cache(64, 2);
    cache.enable_persistence(dir, 10);
    StrManager mgr(&cache, make_config(dir));
    CHECK(mgr.recover_from_disk());
    CHECK(cache.size() == 4);
    CHECK(cache.get("k1").value() == "v1");
    CHECK(cache.get("k2").value() == "v2");
    CHECK(cache.get("k3").value() == "v3");
    CHECK(cache.get("k4").value() == "v4");
  }

  std::printf("case publish-failure-%-12s ok\n", label);
}

// 4. Concurrent checkpoint_now() calls must be serialized.
void case_concurrent_checkpoint_serialized() {
  minkv_test::ScopedTempDir tmp("t02_serial_checkpoint");
  const std::string dir = tmp.path();

  StrCache cache(64, 2);
  cache.enable_persistence(dir, 10);
  StrManager mgr(&cache, make_config(dir));
  cache.put("s1", "v1");

  std::atomic<int> active_writers {0};
  std::atomic<int> max_concurrent_writers {0};
  std::promise<void> first_entered;
  auto first_entered_future = first_entered.get_future();
  std::promise<void> release_first;
  auto release_first_future = release_first.get_future().share();
  std::atomic<bool> paused_once {false};

  StrManager::SnapshotFileOps ops;
  ops.fsync_dir = [&](const std::string &dir_path) {
    int now = active_writers.fetch_add(1, std::memory_order_acq_rel) + 1;
    int prev_max = max_concurrent_writers.load(std::memory_order_relaxed);
    while (now > prev_max &&
           !max_concurrent_writers.compare_exchange_weak(prev_max, now)) {
    }
    if (!paused_once.exchange(true, std::memory_order_acq_rel)) {
      first_entered.set_value();
      release_first_future.wait();
    }
    active_writers.fetch_sub(1, std::memory_order_acq_rel);
    (void)dir_path;
    return true;
  };
  mgr.set_snapshot_file_ops_for_test(std::move(ops));

  bool ok1 = false;
  bool ok2 = false;
  std::thread t1([&]() { ok1 = mgr.checkpoint_now(); });
  first_entered_future.wait();

  std::thread t2([&]() { ok2 = mgr.checkpoint_now(); });
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  CHECK(max_concurrent_writers.load() == 1);
  release_first.set_value();

  t1.join();
  t2.join();
  CHECK(ok1 && ok2);
  CHECK(max_concurrent_writers.load() == 1);

  std::printf("case concurrent-checkpoint-serialized ok\n");
}

// 迁自 src/tests/lsn_recovery_test.cpp：遗留 .tmp 快照不得干扰恢复。
void case_ignore_incomplete_snapshot_tmp() {
  minkv_test::ScopedTempDir tmp("t04_ignore_snap_tmp");
  const std::string dir = tmp.path();

  {
    StrCache cache(64, 2);
    cache.enable_persistence(dir, 10);
    StrManager mgr(&cache, make_config(dir));

    for (int i = 0; i < 5; ++i) {
      cache.put("base_" + std::to_string(i), "v" + std::to_string(i));
    }
    CHECK(mgr.checkpoint_now());

    for (int i = 0; i < 5; ++i) {
      cache.put("delta_" + std::to_string(i), "v" + std::to_string(i));
    }

    const std::string snap_dir = dir + "/snapshots";
    std::string latest_snapshot;
    for (const auto &entry : std::filesystem::directory_iterator(snap_dir)) {
      if (entry.is_regular_file() && entry.path().extension() == ".bin") {
        latest_snapshot = entry.path().string();
      }
    }
    CHECK(!latest_snapshot.empty());
    std::filesystem::copy_file(latest_snapshot,
                               snap_dir + "/snapshot_999999.bin.tmp",
                               std::filesystem::copy_options::overwrite_existing);
    cache.disable_persistence();
  }

  {
    StrCache cache(64, 2);
    cache.enable_persistence(dir, 10);
    StrManager mgr(&cache, make_config(dir));
    CHECK(mgr.recover_from_disk());
    for (int i = 0; i < 5; ++i) {
      CHECK(cache.get("base_" + std::to_string(i)).value() == "v" + std::to_string(i));
      CHECK(cache.get("delta_" + std::to_string(i)).value() == "v" + std::to_string(i));
    }
    cache.disable_persistence();
  }

  std::printf("case ignore-incomplete-snapshot-tmp ok\n");
}

// 迁自 src/tests/lsn_recovery_test.cpp：兼容旧非补零快照文件名按数字 LSN 排序。
void case_snapshot_lsn_numeric_order() {
  minkv_test::ScopedTempDir tmp("t04_snap_numeric_lsn");
  const std::string dir = tmp.path();

  {
    StrCache cache(64, 2);
    cache.enable_persistence(dir, 10);
    auto cfg = make_config(dir);
    cfg.auto_cleanup = false;
    cfg.keep_snapshot_count = 1;
    StrManager mgr(&cache, cfg);

    for (int i = 0; i < 9; ++i) {
      cache.put("k" + std::to_string(i), "v" + std::to_string(i));
    }
    CHECK(mgr.checkpoint_now());
    const std::string snap_dir = dir + "/snapshots";
    std::filesystem::rename(mgr.get_stats().last_snapshot_file,
                            snap_dir + "/snapshot_9.bin");

    cache.put("k9", "v9");
    CHECK(mgr.checkpoint_now());
    std::filesystem::rename(mgr.get_stats().last_snapshot_file,
                            snap_dir + "/snapshot_10.bin");

    mgr.cleanup_old_snapshots();
    cache.disable_persistence();
  }

  // 删除全部 WAL，强制仅依赖最新快照恢复
  for (const auto &entry : std::filesystem::directory_iterator(dir)) {
    if (!entry.is_regular_file()) {
      continue;
    }
    const std::string name = entry.path().filename().string();
    if (name.rfind("wal_", 0) == 0 && name.size() > 4 &&
        name.substr(name.size() - 4) == ".log") {
      std::filesystem::remove(entry.path());
    }
  }

  {
    StrCache cache(64, 2);
    cache.enable_persistence(dir, 10);
    StrManager mgr(&cache, make_config(dir));
    CHECK(mgr.recover_from_disk());
    CHECK(cache.get("k9").value() == "v9");
    cache.disable_persistence();
  }

  std::printf("case snapshot-lsn-numeric-order   ok\n");
}

} // namespace

int main() {
  case_callback_throws_never_disables_shard();
  case_export_exception_aborts_checkpoint();
  run_publish_failure_stage(FailStage::kWrite, "write");
  run_publish_failure_stage(FailStage::kFsyncFile, "fsync_file");
  run_publish_failure_stage(FailStage::kCloseFile, "close_file");
  run_publish_failure_stage(FailStage::kRenameFile, "rename_file");
  run_publish_failure_stage(FailStage::kFsyncDir, "fsync_dir");
  case_concurrent_checkpoint_serialized();
  case_ignore_incomplete_snapshot_tmp();
  case_snapshot_lsn_numeric_order();
  std::printf("test_snapshot_integrity: ALL PASSED\n");
  return 0;
}
