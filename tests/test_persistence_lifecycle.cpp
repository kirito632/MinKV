/**
 * @file test_persistence_lifecycle.cpp
 * @brief T05 regression tests: MinKV persistence directory & session lifecycle.
 */

#include <unistd.h>

#include <atomic>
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
  fail_ops.fsync_file = [](int) { return -1; };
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
  std::printf("=== all persistence lifecycle tests passed ===\n");
  return 0;
}
