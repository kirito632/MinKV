/**
 * @file test_persistence_lifecycle.cpp
 * @brief T05 regression tests: MinKV persistence directory & session lifecycle.
 */

#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <stdexcept>
#include <string>
#include <thread>

#include "core/minkv.h"
#include "core/ttl_clock.h"
#include "test_temp_dir.h"

#define CHECK(cond)                                                                  \
  do {                                                                               \
    if (!(cond)) {                                                                   \
      std::fprintf(stderr, "CHECK failed: %s (%s:%d)\n", #cond, __FILE__, __LINE__); \
      std::abort();                                                                  \
    }                                                                                \
  } while (false)

namespace {

using KV = minkv::StringKV;

std::string fresh_dir(const char *name) {
  static minkv_test::ScopedTempDir root("lifecycle");
  const std::string dir = root.child(name);
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  return dir;
}

template <typename Ex, typename Fn>
void expect_throw(Fn &&fn) {
  bool caught = false;
  try {
    fn();
  } catch (const Ex &) {
    caught = true;
  }
  CHECK(caught);
}

std::map<std::string, uintmax_t> snapshot_dir_tree(const std::string &dir) {
  std::map<std::string, uintmax_t> result;
  std::error_code ec;
  if (!std::filesystem::exists(dir, ec)) {
    return result;
  }
  for (const auto &entry : std::filesystem::recursive_directory_iterator(dir, ec)) {
    if (ec) {
      break;
    }
    const std::string rel = std::filesystem::relative(entry.path(), dir, ec).string();
    uintmax_t sz = 0;
    if (entry.is_regular_file(ec)) {
      sz = entry.file_size(ec);
    }
    result[rel] = sz;
  }
  return result;
}

void case_unenabled_invalid_and_idempotent() {
  const std::string d1 = fresh_dir("basic_d1");
  const std::string d2 = fresh_dir("basic_d2");

  auto kv = KV::create(16, 2);
  CHECK(!kv->isPersistenceEnabled());
  CHECK(!kv->hasCheckpointManagerForTest());

  // 未启用时恢复或建快照必须抛 std::logic_error
  expect_throw<std::logic_error>([&]() { kv->recoverFromDisk(); });
  expect_throw<std::logic_error>([&]() { kv->createSnapshot(); });
  // 未启用时 disable 是安全空操作
  kv->disablePersistence();

  // 非法参数抛 std::invalid_argument
  expect_throw<std::invalid_argument>([&]() { kv->enablePersistence("", 10); });
  expect_throw<std::invalid_argument>([&]() { kv->enablePersistence(d1, -1); });
  CHECK(!kv->isPersistenceEnabled());

  // 正常启用
  kv->enablePersistence(d1, 20);
  CHECK(kv->isPersistenceEnabled());
  CHECK(kv->hasCheckpointManagerForTest());

  // 相同配置重复启用无副作用
  kv->enablePersistence(d1, 20);
  kv->enablePersistence(d1 + "/", 20);
  CHECK(kv->isPersistenceEnabled());

  // 活动会话变更目录或间隔抛 std::logic_error，且保留原会话
  expect_throw<std::logic_error>([&]() { kv->enablePersistence(d2, 20); });
  expect_throw<std::logic_error>([&]() { kv->enablePersistence(d1, 50); });
  CHECK(kv->isPersistenceEnabled());
  CHECK(!std::filesystem::exists(d2));

  kv->put("a", "1");
  kv->disablePersistence();
  CHECK(!kv->isPersistenceEnabled());
  CHECK(!kv->hasCheckpointManagerForTest());

  std::printf("case unenabled-invalid-idempotent ok\n");
}

void case_init_failure_and_retry() {
  const std::string blocker = fresh_dir("blocker_file");
  const std::string good_dir = fresh_dir("retry_good");

  // 用普通文件占据目标路径，制造 create_directories 失败
  {
    std::ofstream out(blocker, std::ios::binary | std::ios::trunc);
    out << "not a directory";
    CHECK(out.good());
  }

  auto kv = KV::create(16, 2);
  expect_throw<std::runtime_error>([&]() { kv->enablePersistence(blocker, 10); });
  CHECK(!kv->isPersistenceEnabled());
  CHECK(!kv->hasCheckpointManagerForTest());

  // 失败后重试合法目录应成功
  kv->enablePersistence(good_dir, 10);
  CHECK(kv->isPersistenceEnabled());
  kv->put("ok", "yes");
  kv->createSnapshot();
  kv->disablePersistence();

  auto reopened = KV::create(16, 2);
  reopened->enablePersistence(good_dir, 10);
  reopened->recoverFromDisk();
  CHECK(reopened->get("ok").value() == "yes");

  std::printf("case init-failure-and-retry       ok\n");
}

void case_unrecovered_history_blocks_writes_and_snapshots() {
  const std::string dir = fresh_dir("unrecovered_history");
  {
    auto writer = KV::create(4, 1);
    writer->enablePersistence(dir, 10);
    writer->put("k1", "v1");
    writer->put("k2", "v2");
    writer->put("k3", "v3");
    writer->disablePersistence();
  }

  // 容量不足导致恢复失败：必须传播 std::runtime_error，且继续禁止业务写与快照
  {
    auto small = KV::create(2, 1);
    small->enablePersistence(dir, 10);
    expect_throw<std::logic_error>([&]() { small->put("x", "y"); });
    expect_throw<std::logic_error>([&]() { small->remove("k1"); });
    expect_throw<std::logic_error>([&]() { small->clear(); });
    expect_throw<std::logic_error>([&]() { small->createSnapshot(); });

    expect_throw<std::runtime_error>([&]() { small->recoverFromDisk(); });
    // 恢复失败后依然阻止写入，防止 LSN 重用
    expect_throw<std::logic_error>([&]() { small->put("x", "y"); });
    small->disablePersistence();
  }

  // 正常容量打开有历史目录：恢复前拒绝写和快照，恢复后放行
  {
    auto kv = KV::create(8, 1);
    kv->enablePersistence(dir, 10);
    expect_throw<std::logic_error>([&]() { kv->put("k4", "v4"); });
    expect_throw<std::logic_error>([&]() { kv->createSnapshot(); });

    kv->recoverFromDisk();
    CHECK(kv->get("k1").value() == "v1");
    CHECK(kv->get("k2").value() == "v2");
    CHECK(kv->get("k3").value() == "v3");

    kv->put("k4", "v4");
    kv->createSnapshot();
    kv->disablePersistence();
  }

  // 再次重启验证恢复后的写入与快照完整落盘
  {
    auto check = KV::create(8, 1);
    check->enablePersistence(dir, 10);
    check->recoverFromDisk();
    CHECK(check->size() == 4);
    CHECK(check->get("k4").value() == "v4");
  }

  std::printf("case unrecovered-history-guard    ok\n");
}

void case_empty_and_nonempty_directory_switch() {
  const std::string d1 = fresh_dir("switch_d1");
  const std::string d2 = fresh_dir("switch_d2");
  const std::string d3 = fresh_dir("switch_d3");

  // 空实例启用 D1 -> 关闭 -> 启用 D2 -> 写 B -> 建快照 -> 从 D2 恢复，D1 不变
  {
    auto kv = KV::create(16, 2);
    kv->enablePersistence(d1, 10);
    kv->disablePersistence();
    CHECK(!kv->hasCheckpointManagerForTest());

    const auto d1_before = snapshot_dir_tree(d1);

    kv->enablePersistence(d2, 10);
    kv->put("B", "only-in-d2");
    kv->createSnapshot();
    kv->disablePersistence();

    const auto d1_after = snapshot_dir_tree(d1);
    CHECK(d1_before == d1_after);
  }

  // 验收：B 仅由 D2 恢复，D1 恢复后为空
  {
    auto from_d2 = KV::create(16, 2);
    from_d2->enablePersistence(d2, 10);
    from_d2->recoverFromDisk();
    CHECK(from_d2->size() == 1);
    CHECK(from_d2->get("B").value() == "only-in-d2");
  }
  {
    auto from_d1 = KV::create(16, 2);
    from_d1->enablePersistence(d1, 10);
    from_d1->recoverFromDisk();
    CHECK(from_d1->size() == 0);
    CHECK(!from_d1->get("B").has_value());
  }

  // 非空切换应抛 std::logic_error，保留原状态且不创建/污染目标目录 D3
  {
    auto kv = KV::create(16, 2);
    kv->enablePersistence(d1, 10);
    kv->put("A", "stay-in-memory");
    kv->disablePersistence();

    expect_throw<std::logic_error>([&]() { kv->enablePersistence(d3, 10); });
    CHECK(!kv->isPersistenceEnabled());
    CHECK(!kv->hasCheckpointManagerForTest());
    CHECK(kv->size() == 1);
    CHECK(kv->get("A").value() == "stay-in-memory");
    CHECK(!std::filesystem::exists(d3));
  }

  std::printf("case empty-and-nonempty-switch    ok\n");
}

void case_snapshot_failure_and_close_interleaving() {
  const std::string dir = fresh_dir("interleave");
  auto kv = KV::create(16, 2);
  kv->enablePersistence(dir, 10);
  kv->put("k", "v");

  // 1. 快照 fsync 失败必须由调用方观察到 std::runtime_error
  minkv::db::SimpleCheckpointManager<std::string, std::string>::SnapshotFileOps fail_ops;
  fail_ops.fsync_file = [](int) {
    return -1;
  };
  kv->setSnapshotFileOpsForTest(fail_ops);
  expect_throw<std::runtime_error>([&]() { kv->createSnapshot(); });

  // 2. 检查点与关闭交错：在快照 fsync 处暂停，另一线程并发调用 disablePersistence
  std::promise<void> entered_fsync;
  std::promise<void> allow_finish;
  auto allow_future = allow_finish.get_future().share();

  minkv::db::SimpleCheckpointManager<std::string, std::string>::SnapshotFileOps pause_ops;
  pause_ops.fsync_file = [&](int fd) {
    entered_fsync.set_value();
    allow_future.wait();
    return ::fsync(fd);
  };
  kv->setSnapshotFileOpsForTest(pause_ops);

  std::atomic<bool> snapshot_ok {false};
  std::thread snap_thread([&]() {
    kv->createSnapshot();
    snapshot_ok.store(true, std::memory_order_release);
  });

  entered_fsync.get_future().wait();

  std::atomic<bool> disable_done {false};
  std::thread close_thread([&]() {
    kv->disablePersistence();
    disable_done.store(true, std::memory_order_release);
  });

  // 关闭线程必须等待检查点结束，不会在快照进行中销毁管理器
  std::this_thread::sleep_for(std::chrono::milliseconds(30));
  CHECK(!disable_done.load(std::memory_order_acquire));

  allow_finish.set_value();
  snap_thread.join();
  close_thread.join();

  CHECK(snapshot_ok.load(std::memory_order_acquire));
  CHECK(disable_done.load(std::memory_order_acquire));
  CHECK(!kv->isPersistenceEnabled());
  CHECK(!kv->hasCheckpointManagerForTest());
  expect_throw<std::logic_error>([&]() { kv->createSnapshot(); });

  std::printf("case snapshot-close-interleaving  ok\n");
}

void case_explicit_disable_throws_destructor_noexcept() {
  const std::string dir = fresh_dir("close_error");

  // 显式关闭传播错误，但仍完成清理与管理器释放
  {
    auto kv = KV::create(16, 2);
    kv->enablePersistence(dir, 10);
    kv->put("a", "1");
    kv->failNextDisableFlushForTest();
    expect_throw<std::runtime_error>([&]() { kv->disablePersistence(); });
    CHECK(!kv->isPersistenceEnabled());
    CHECK(!kv->hasCheckpointManagerForTest());
  }

  // 析构期间发生刷盘失败不得抛异常（noexcept）
  {
    auto kv = KV::create(16, 2);
    kv->enablePersistence(dir, 10);
    kv->recoverFromDisk();
    kv->put("b", "2");
    kv->failNextDisableFlushForTest();
    // 离开作用域触发 ~MinKV()，绝不能 std::terminate
  }

  std::printf("case close-error-and-dtor-noexcept ok\n");
}

// =========================================================================
// T02 / V1: Recovery admission, idempotency, concurrency isolation & retry
// =========================================================================

struct RecoveryWallPauseState {
  std::promise<void> *entered {nullptr};
  std::shared_future<void> allow;
};

RecoveryWallPauseState *g_wall_pause_state = nullptr;
thread_local bool g_wall_pause_armed = false;

minkv::db::ttl::WallTimePoint paused_replay_wall_now() {
  if (g_wall_pause_armed && g_wall_pause_state != nullptr) {
    g_wall_pause_armed = false;
    g_wall_pause_state->entered->set_value();
    g_wall_pause_state->allow.wait();
  }
  return minkv::db::ttl::WallClock::now();
}

void case_v1_reject_recovery_after_mutation() {
  using Cache = minkv::db::ShardedCache<std::string, std::string>;
  using Manager = minkv::db::SimpleCheckpointManager<std::string, std::string>;

  // 1. MinKV facade: write A on empty dir -> reject recovery in unflushed,
  //    flushed/re-enabled, and snapshotted states; A and LSN stay intact.
  {
    const std::string dir = fresh_dir("v1_facade_mutated");
    {
      auto kv = KV::create(16, 1);
      kv->enablePersistence(dir, 10);
      kv->put("A", "va");

      // Unflushed
      expect_throw<std::logic_error>([&]() { kv->recoverFromDisk(); });
      CHECK(kv->get("A").value() == "va");

      // Idempotent re-enable must not reset accepted-mutation flag
      kv->enablePersistence(dir, 10);
      expect_throw<std::logic_error>([&]() { kv->recoverFromDisk(); });

      // After snapshot
      kv->createSnapshot();
      expect_throw<std::logic_error>([&]() { kv->recoverFromDisk(); });
      CHECK(kv->get("A").value() == "va");

      kv->put("B", "vb");
      kv->disablePersistence();
    }
    // Reopen and verify A and B both recovered
    {
      auto kv = KV::create(16, 1);
      kv->enablePersistence(dir, 10);
      kv->recoverFromDisk();
      CHECK(kv->get("A").value() == "va");
      CHECK(kv->get("B").value() == "vb");
      kv->disablePersistence();
    }
  }

  // 2. Direct ShardedCache + Manager: check LSN unchanged on rejected recovery,
  //    and subsequent B gets strictly larger LSN.
  {
    const std::string dir = fresh_dir("v1_mgr_mutated");
    {
      Cache cache(16, 1);
      cache.enable_persistence(dir, 10);
      Manager::CheckpointConfig cfg;
      cfg.data_dir = dir;
      Manager mgr(&cache, cfg);

      cache.put("A", "va");
      const uint64_t lsn_after_a = cache.current_lsn();

      // Unflushed
      CHECK(!mgr.recover_from_disk());
      CHECK(mgr.last_recovery_error_kind() ==
            Manager::RecoveryErrorKind::kAdmissionRejected);
      CHECK(cache.current_lsn() == lsn_after_a);
      CHECK(cache.get("A").value() == "va");

      // Flushed via checkpoint_now (also covers snapshotted state)
      CHECK(mgr.checkpoint_now());
      CHECK(!mgr.recover_from_disk());
      CHECK(mgr.last_recovery_error_kind() ==
            Manager::RecoveryErrorKind::kAdmissionRejected);
      CHECK(cache.current_lsn() == lsn_after_a);

      cache.put("B", "vb");
      CHECK(cache.current_lsn() > lsn_after_a);
      cache.disable_persistence();
    }
    {
      Cache cache(16, 1);
      cache.enable_persistence(dir, 10);
      Manager::CheckpointConfig cfg;
      cfg.data_dir = dir;
      Manager mgr(&cache, cfg);
      CHECK(mgr.recover_from_disk());
      CHECK(cache.get("A").value() == "va");
      CHECK(cache.get("B").value() == "vb");
      cache.disable_persistence();
    }
  }

  // 3. First mutation variants: delete miss, clear, update_in_place, vectorPut.
  {
    // Delete miss
    const std::string dir_del = fresh_dir("v1_first_del_miss");
    auto kv = KV::create(16, 1);
    kv->enablePersistence(dir_del, 10);
    CHECK(!kv->remove("missing_key"));
    expect_throw<std::logic_error>([&]() { kv->recoverFromDisk(); });
    kv->disablePersistence();
  }
  {
    // clear()
    const std::string dir_clr = fresh_dir("v1_first_clear");
    auto kv = KV::create(16, 1);
    kv->enablePersistence(dir_clr, 10);
    kv->clear();
    expect_throw<std::logic_error>([&]() { kv->recoverFromDisk(); });
    kv->disablePersistence();
  }
  {
    // update_in_place()
    const std::string dir_upd = fresh_dir("v1_first_update");
    Cache cache(16, 1);
    cache.enable_persistence(dir_upd, 10);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir_upd;
    Manager mgr(&cache, cfg);
    cache.update_in_place(
        "u", [](const std::optional<std::string> &) { return std::string("vu"); });
    CHECK(!mgr.recover_from_disk());
    CHECK(mgr.last_recovery_error_kind() ==
          Manager::RecoveryErrorKind::kAdmissionRejected);
    cache.disable_persistence();
  }
  {
    // vectorPut()
    const std::string dir_vec = fresh_dir("v1_first_vec");
    auto kv = KV::create(16, 1);
    kv->enablePersistence(dir_vec, 10);
    kv->vectorPut("v", {1.0f, 2.0f});
    expect_throw<std::logic_error>([&]() { kv->recoverFromDisk(); });
    kv->disablePersistence();
  }

  std::printf("case v1-reject-after-mutation     ok\n");
}

void case_v1_noop_idempotency_and_enqueue_fail() {
  using Cache = minkv::db::ShardedCache<std::string, std::string>;
  using Manager = minkv::db::SimpleCheckpointManager<std::string, std::string>;

  // 1. Non-empty cache binding empty dir -> recoverFromDisk rejected; memory intact.
  {
    const std::string dir = fresh_dir("v1_nonempty_empty_dir");
    auto kv = KV::create(16, 2);
    kv->put("mem", "stay");
    kv->enablePersistence(dir, 10);
    expect_throw<std::logic_error>([&]() { kv->recoverFromDisk(); });
    CHECK(kv->get("mem").value() == "stay");
    kv->disablePersistence();
  }

  // 2. Empty cache binding empty dir -> recoverFromDisk succeeds (no-op).
  {
    const std::string dir = fresh_dir("v1_empty_empty_dir");
    auto kv = KV::create(16, 2);
    kv->enablePersistence(dir, 10);
    kv->recoverFromDisk();
    kv->recoverFromDisk();
    CHECK(kv->size() == 0);
    kv->disablePersistence();
  }

  // 3. Historical recovery succeeds -> repeated recoverFromDisk is idempotent even
  //    with non-empty memory, keeping content and LSN unchanged; then write + same-config
  //    re-enable still rejects recovery.
  {
    const std::string dir = fresh_dir("v1_idempotent_after_recover");
    {
      auto w = KV::create(16, 1);
      w->enablePersistence(dir, 10);
      w->put("k1", "v1");
      w->disablePersistence();
    }
    Cache cache(16, 1);
    cache.enable_persistence(dir, 10);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    Manager mgr(&cache, cfg);

    CHECK(mgr.recover_from_disk());
    CHECK(cache.get("k1").value() == "v1");
    const uint64_t lsn1 = cache.current_lsn();

    // Repeated recovery with non-empty memory and no subsequent writes -> idempotent
    CHECK(mgr.recover_from_disk());
    CHECK(cache.get("k1").value() == "v1");
    CHECK(cache.current_lsn() == lsn1);

    // Enqueue failure must NOT mark has_accepted_mutation_; subsequent idempotent
    // recovery succeeds without resetting LSN.
    cache.fail_next_wal_enqueue_for_test();
    expect_throw<std::runtime_error>([&]() { cache.put("fail_k", "v"); });
    CHECK(!cache.get("fail_k").has_value());
    const uint64_t lsn_after_fail = cache.current_lsn();
    CHECK(mgr.recover_from_disk());
    CHECK(cache.current_lsn() == lsn_after_fail);

    // Now accept a real write, re-enable with same config, and verify recovery rejected
    cache.put("k2", "v2");
    cache.enable_persistence(dir, 10);
    CHECK(!mgr.recover_from_disk());
    CHECK(mgr.last_recovery_error_kind() ==
          Manager::RecoveryErrorKind::kAdmissionRejected);
    cache.disable_persistence();
  }

  std::printf("case v1-noop-idempotent-enqueue   ok\n");
}

void case_v1_concurrent_isolation_windows() {
  using Cache = minkv::db::ShardedCache<std::string, std::string>;
  using Manager = minkv::db::SimpleCheckpointManager<std::string, std::string>;

  // Window 1: Recovery paused at replay_wall_now (persistence_mutex_ NOT held,
  // recovering_=true).
  {
    const std::string dir = fresh_dir("v1_window_no_pmux");
    const std::string other_dir = fresh_dir("v1_window_other");
    {
      auto w = KV::create(16, 1);
      w->enablePersistence(dir, 10);
      w->put("A", "va");
      w->disablePersistence();
    }

    Cache cache(16, 1);
    cache.enable_persistence(dir, 10);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    Manager mgr(&cache, cfg);

    const auto tree_before = snapshot_dir_tree(dir);

    std::promise<void> entered;
    std::promise<void> allow;
    RecoveryWallPauseState state;
    state.entered = &entered;
    state.allow = allow.get_future().share();
    g_wall_pause_state = &state;

    std::atomic<bool> recover_ok {false};
    minkv::db::ttl::ScopedClockOverride clock_override(nullptr, &paused_replay_wall_now);

    std::thread rec_thread([&]() {
      g_wall_pause_armed = true;
      recover_ok.store(mgr.recover_from_disk(), std::memory_order_release);
      g_wall_pause_armed = false;
    });

    entered.get_future().wait();

    // All writes, direct checkpoint cut, disable, and enable/switch must be rejected!
    expect_throw<std::logic_error>([&]() { cache.put("B", "vb"); });
    expect_throw<std::logic_error>([&]() { cache.remove("A"); });
    expect_throw<std::logic_error>([&]() { cache.clear(); });
    expect_throw<std::logic_error>([&]() { (void)cache.capture_checkpoint_cut(); });
    expect_throw<std::logic_error>([&]() { cache.disable_persistence(); });
    expect_throw<std::logic_error>([&]() { cache.enable_persistence(dir, 10); });
    expect_throw<std::logic_error>([&]() { cache.enable_persistence(other_dir, 10); });

    // No new WAL file or rotation happened during blocked attempts
    CHECK(snapshot_dir_tree(dir) == tree_before);
    CHECK(!std::filesystem::exists(other_dir));

    allow.set_value();
    rec_thread.join();
    g_wall_pause_state = nullptr;

    CHECK(recover_ok.load(std::memory_order_acquire));
    CHECK(cache.get("A").value() == "va");
    cache.disable_persistence();
  }

  // Window 2: Recovery paused inside tail repair fsync (persistence_mutex_ held).
  // Verify same-manager checkpoint_now serializes behind checkpoint_mutex_, and
  // same-facade createSnapshot / disablePersistence serialize behind lifecycle_mutex_.
  {
    const std::string dir = fresh_dir("v1_window_with_pmux");
    {
      auto w = KV::create(16, 1);
      w->enablePersistence(dir, 10);
      w->put("A", "va");
      w->disablePersistence();
    }
    // Append 2 truncated garbage bytes to active WAL
    {
      std::ofstream out(dir + "/wal_1.log", std::ios::binary | std::ios::app);
      out.write("\x11\x22", 2);
      CHECK(out.good());
    }

    Cache cache(16, 1);
    cache.enable_persistence(dir, 10);
    Manager::CheckpointConfig cfg;
    cfg.data_dir = dir;
    Manager mgr(&cache, cfg);

    std::promise<void> entered_fsync;
    std::promise<void> allow_fsync;
    auto allow_future = allow_fsync.get_future().share();
    cache.set_wal_tail_repair_fsync_for_test([&](int fd) {
      entered_fsync.set_value();
      allow_future.wait();
      return ::fsync(fd);
    });

    std::atomic<bool> rec_ok {false};
    std::thread rec_thread(
        [&]() { rec_ok.store(mgr.recover_from_disk(), std::memory_order_release); });
    entered_fsync.get_future().wait();

    std::atomic<bool> ckpt_done {false};
    std::atomic<bool> ckpt_ok {false};
    std::thread ckpt_thread([&]() {
      ckpt_ok.store(mgr.checkpoint_now(), std::memory_order_release);
      ckpt_done.store(true, std::memory_order_release);
    });

    std::this_thread::sleep_for(std::chrono::milliseconds(30));
    CHECK(!ckpt_done.load(std::memory_order_acquire));

    allow_fsync.set_value();
    rec_thread.join();
    ckpt_thread.join();

    CHECK(rec_ok.load(std::memory_order_acquire));
    CHECK(ckpt_done.load(std::memory_order_acquire));
    CHECK(ckpt_ok.load(std::memory_order_acquire));
    CHECK(cache.get("A").value() == "va");
    cache.disable_persistence();
  }

  std::printf("case v1-concurrent-isolation      ok\n");
}

void case_v1_snapshot_corrupt_failure_and_retry() {
  const std::string dir = fresh_dir("v1_corrupt_snap_retry");
  {
    auto w = KV::create(16, 1);
    w->enablePersistence(dir, 10);
    w->put("k", "v");
    w->createSnapshot();
    w->disablePersistence();
  }

  // Find snapshot file and corrupt it, keeping a backup
  std::string snap_path;
  for (const auto &entry : std::filesystem::directory_iterator(dir + "/snapshots")) {
    if (entry.is_regular_file()) {
      snap_path = entry.path().string();
      break;
    }
  }
  CHECK(!snap_path.empty());
  std::string backup;
  {
    std::ifstream in(snap_path, std::ios::binary);
    backup.assign((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  }
  {
    std::ofstream out(snap_path, std::ios::binary | std::ios::trunc);
    out << "CORRUPT_SNAPSHOT";
    CHECK(out.good());
  }

  auto kv = KV::create(16, 1);
  kv->enablePersistence(dir, 10);
  expect_throw<std::runtime_error>([&]() { kv->recoverFromDisk(); });
  // Still blocked from writing after failed recovery
  expect_throw<std::logic_error>([&]() { kv->put("x", "y"); });

  // Restore snapshot and retry on same instance
  {
    std::ofstream out(snap_path, std::ios::binary | std::ios::trunc);
    out.write(backup.data(), static_cast<std::streamsize>(backup.size()));
    CHECK(out.good());
  }
  kv->recoverFromDisk();
  CHECK(kv->get("k").value() == "v");
  kv->disablePersistence();

  std::printf("case v1-corrupt-snap-and-retry    ok\n");
}

} // namespace

int main() {
  setvbuf(stdout, nullptr, _IONBF, 0);
  std::printf("=== Persistence lifecycle (T05) ===\n");
  case_unenabled_invalid_and_idempotent();
  case_init_failure_and_retry();
  case_unrecovered_history_blocks_writes_and_snapshots();
  case_empty_and_nonempty_directory_switch();
  case_snapshot_failure_and_close_interleaving();
  case_explicit_disable_throws_destructor_noexcept();
  case_v1_reject_recovery_after_mutation();
  case_v1_noop_idempotency_and_enqueue_fail();
  case_v1_concurrent_isolation_windows();
  case_v1_snapshot_corrupt_failure_and_retry();
  std::printf("=== all persistence lifecycle tests passed ===\n");
  return 0;
}
