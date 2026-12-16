#include <atomic>
#include <cassert>
#include <chrono>
#include <fstream>
#include <future>
#include <iostream>
#include <random>
#include <stdexcept>
#include <thread>
#include <vector>

#include "base/append_file.h"
#include "persistence/group_commit.h"
#include "test_temp_dir.h"

using namespace minkv::base;

void test_basic_group_commit() {
  std::cout << "=== Group Commit 基础测试 ===" << std::endl;

  minkv_test::ScopedTempDir tmp("group_commit_basic");
  GroupCommitManager manager(tmp.child("test_group_commit.log"));
  auto zero_stats = manager.getStats();
  assert(zero_stats.totalCommits == 0);
  assert(zero_stats.totalBatches == 0);
  assert(zero_stats.totalBytes == 0);
  assert(zero_stats.avgBatchSize == 0.0);
  manager.start();

  // 测试同步提交
  bool result1 = manager.commitSync("Test data 1\n");
  bool result2 = manager.commitSync("Test data 2\n");
  bool result3 = manager.commitSync("Test data 3\n");

  std::cout << "同步提交结果: " << result1 << ", " << result2 << ", " << result3
            << std::endl;

  // 测试异步提交
  std::atomic<int> asyncResults {0};

  for (int i = 0; i < 10; ++i) {
    std::string data = "Async data " + std::to_string(i) + "\n";
    manager.commitAsync(data, [&asyncResults](bool success) {
      if (success) {
        asyncResults++;
      }
    });
  }

  // 等待异步操作完成
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  manager.stop();

  std::cout << "异步提交成功数: " << asyncResults.load() << "/10" << std::endl;

  auto stats = manager.getStats();
  assert(stats.totalCommits == 13);
  assert(stats.totalBatches > 0);
  assert(stats.totalBytes > 0);
  assert(stats.avgBatchSize == static_cast<double>(stats.totalCommits) /
                                   static_cast<double>(stats.totalBatches));
  std::cout << "统计信息:" << std::endl;
  std::cout << "  总提交数: " << stats.totalCommits << std::endl;
  std::cout << "  总批次数: " << stats.totalBatches << std::endl;
  std::cout << "  总字节数: " << stats.totalBytes << std::endl;
  std::cout << "  平均批次大小: " << stats.avgBatchSize << std::endl;
}

void test_performance_comparison() {
  std::cout << "=== 性能对比测试 ===" << std::endl;

  const int test_count = 1000;
  const std::string test_data = "Performance test data line with some content\n";

  minkv_test::ScopedTempDir tmp("group_commit_perf");

  // 测试直接写入性能
  auto start_time = std::chrono::high_resolution_clock::now();

  {
    AppendFile direct_file(tmp.child("test_direct.log"));
    for (int i = 0; i < test_count; ++i) {
      direct_file.append(test_data.c_str(), test_data.size());
      direct_file.sync(); // 每次都同步
    }
  }

  auto direct_time = std::chrono::high_resolution_clock::now();

  // 测试Group Commit性能
  {
    GroupCommitManager manager(tmp.child("test_group.log"));
    manager.start();

    for (int i = 0; i < test_count; ++i) {
      manager.commitSync(test_data);
    }

    manager.stop();
  }

  auto group_time = std::chrono::high_resolution_clock::now();

  auto direct_duration =
      std::chrono::duration_cast<std::chrono::milliseconds>(direct_time - start_time);
  auto group_duration =
      std::chrono::duration_cast<std::chrono::milliseconds>(group_time - direct_time);

  std::cout << "性能对比结果 (" << test_count << " 次写入):" << std::endl;
  std::cout << "  直接写入耗时: " << direct_duration.count() << "ms" << std::endl;
  std::cout << "  Group Commit耗时: " << group_duration.count() << "ms" << std::endl;

  if (group_duration.count() > 0) {
    double speedup =
        static_cast<double>(direct_duration.count()) / group_duration.count();
    std::cout << "  性能提升: " << speedup << "x" << std::endl;
  }
}

void test_concurrent_group_commit() {
  std::cout << "=== 并发Group Commit测试 ===" << std::endl;

  const int thread_count = 4;
  const int commits_per_thread = 500;

  minkv_test::ScopedTempDir tmp("group_commit_concurrent");
  GroupCommitManager manager(tmp.child("test_concurrent.log"));
  manager.start();

  std::vector<std::thread> threads;
  std::atomic<int> total_success {0};

  auto start_time = std::chrono::high_resolution_clock::now();

  for (int i = 0; i < thread_count; ++i) {
    threads.emplace_back([i, commits_per_thread, &manager, &total_success]() {
      for (int j = 0; j < commits_per_thread; ++j) {
        std::string data =
            "Thread-" + std::to_string(i) + " Commit-" + std::to_string(j) + "\n";

        manager.commitAsync(data, [&total_success](bool success) {
          if (success) {
            total_success++;
          }
        });
      }
    });
  }

  for (auto& t : threads) {
    t.join();
  }

  // 等待所有提交完成
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  auto end_time = std::chrono::high_resolution_clock::now();
  auto duration =
      std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

  manager.stop();

  auto stats = manager.getStats();

  int total_commits = thread_count * commits_per_thread;
  double qps = static_cast<double>(total_commits) / duration.count() * 1000;

  std::cout << "并发测试结果:" << std::endl;
  std::cout << "  线程数: " << thread_count << std::endl;
  std::cout << "  总提交数: " << total_commits << std::endl;
  std::cout << "  成功提交数: " << total_success.load() << std::endl;
  std::cout << "  耗时: " << duration.count() << "ms" << std::endl;
  std::cout << "  QPS: " << static_cast<int>(qps) << std::endl;
  std::cout << "  实际批次数: " << stats.totalBatches << std::endl;
  std::cout << "  平均批次大小: " << stats.avgBatchSize << std::endl;
}

void test_repeated_start_stop() {
  std::cout << "=== 重复启动/停止测试 ===" << std::endl;

  minkv_test::ScopedTempDir tmp("group_commit_repeat");
  GroupCommitManager manager(tmp.child("test_repeat_start_stop.log"));
  manager.start();
  manager.start();

  std::atomic<int> success_count {0};
  manager.commitAsync("repeat start data\n", [&success_count](bool success) {
    if (success) {
      success_count++;
    }
  });

  manager.stop();
  manager.stop();

  manager.start();
  manager.start();
  manager.stop();

  std::cout << "重复启动/停止测试完成，成功回调数: " << success_count.load() << std::endl;
}

void test_batch_optimization() {
  std::cout << "=== 批次优化测试 ===" << std::endl;

  // 测试不同批次大小的性能
  std::vector<size_t> batch_sizes = {1024, 4096, 8192, 16384};
  const int test_commits = 1000;
  const std::string test_data = "Batch optimization test data\n";

  minkv_test::ScopedTempDir tmp("group_commit_batch");
  for (size_t batch_size : batch_sizes) {
    GroupCommitManager manager(
        tmp.child("test_batch_" + std::to_string(batch_size) + ".log"),
        batch_size,
        std::chrono::milliseconds(50));
    manager.start();

    auto start_time = std::chrono::high_resolution_clock::now();

    for (int i = 0; i < test_commits; ++i) {
      manager.commitSync(test_data);
    }

    auto end_time = std::chrono::high_resolution_clock::now();
    auto duration =
        std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);

    manager.stop();

    auto stats = manager.getStats();
    double qps = static_cast<double>(test_commits) / duration.count() * 1000;

    std::cout << "批次大小 " << batch_size << " 字节:" << std::endl;
    std::cout << "  耗时: " << duration.count() << "ms" << std::endl;
    std::cout << "  QPS: " << static_cast<int>(qps) << std::endl;
    std::cout << "  批次数: " << stats.totalBatches << std::endl;
    std::cout << "  平均批次大小: " << stats.avgBatchSize << std::endl;
    std::cout << std::endl;
  }
}

void test_batch_threshold_triggers_before_deadline() {
  std::cout << "=== 批次字节阈值提前触发测试 ===" << std::endl;

  minkv_test::ScopedTempDir tmp("group_commit_threshold");
  const std::string path = tmp.child("threshold.log");
  // 使用很长的定时截止时间（3000ms），验证达到 4096B 阈值时立即触发写入
  GroupCommitManager manager(path, 4096, std::chrono::milliseconds(3000));
  manager.start();
  assert(manager.isWorkerReady());

  // 1) 单次提交正好 4096 字节
  {
    std::promise<bool> done;
    auto fut = done.get_future();
    auto t0 = std::chrono::steady_clock::now();
    assert(manager.commitAsync(std::string(4096, 'A'),
                               [&done](bool ok) { done.set_value(ok); }));
    assert(fut.wait_for(std::chrono::milliseconds(500)) == std::future_status::ready);
    assert(fut.get());
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0);
    assert(elapsed.count() < 1000);
  }

  // 2) 分两次提交 4095 + 1 字节
  {
    std::promise<bool> done1;
    std::promise<bool> done2;
    auto fut1 = done1.get_future();
    auto fut2 = done2.get_future();
    auto t0 = std::chrono::steady_clock::now();
    assert(manager.commitAsync(std::string(4095, 'B'),
                               [&done1](bool ok) { done1.set_value(ok); }));
    assert(manager.commitAsync(std::string(1, 'C'),
                               [&done2](bool ok) { done2.set_value(ok); }));
    assert(fut1.wait_for(std::chrono::milliseconds(500)) == std::future_status::ready);
    assert(fut2.wait_for(std::chrono::milliseconds(500)) == std::future_status::ready);
    assert(fut1.get());
    assert(fut2.get());
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - t0);
    assert(elapsed.count() < 1000);
  }

  manager.stop();
  std::ifstream in(path, std::ios::binary | std::ios::ate);
  assert(in.is_open());
  assert(in.tellg() == 8192);
}

void test_inflight_batch_pause_and_flush_barrier() {
  std::cout << "=== 在途批次暂停与 flush 屏障测试 ===" << std::endl;

  minkv_test::ScopedTempDir tmp("group_commit_inflight");
  const std::string path = tmp.child("inflight.log");
  GroupCommitManager manager(path, 4096, std::chrono::milliseconds(500));

  std::promise<void> batch1_entered;
  auto batch1_entered_fut = batch1_entered.get_future();
  std::promise<void> batch1_release;
  auto batch1_release_fut = batch1_release.get_future().share();
  std::atomic<int> hook_calls {0};

  GroupCommitManager::TestHooks hooks;
  hooks.before_write = [&](size_t /*reqs*/, size_t /*bytes*/) {
    if (hook_calls.fetch_add(1) == 0) {
      batch1_entered.set_value();
      batch1_release_fut.wait();
    }
  };
  manager.setTestHooksForTest(hooks);
  manager.start();

  std::atomic<int> cb1_calls {0};
  std::atomic<int> cb2_calls {0};
  assert(manager.commitAsync("batch1-record\n", [&cb1_calls](bool ok) {
    assert(ok);
    cb1_calls.fetch_add(1);
  }));
  const auto seq1 = manager.captureSequence();
  assert(seq1 >= 1);

  // 在另一线程触发 flush()，它会唤醒写线程出队 batch1 并停在 before_write
  std::promise<void> flush_done;
  auto flush_done_fut = flush_done.get_future();
  std::thread flusher([&]() {
    manager.flush();
    flush_done.set_value();
  });

  // 确认 batch1 已出队且进入写路径
  assert(batch1_entered_fut.wait_for(std::chrono::seconds(2)) ==
         std::future_status::ready);

  // 在途批次尚未写完时，flush() 不得提前返回
  assert(flush_done_fut.wait_for(std::chrono::milliseconds(50)) ==
         std::future_status::timeout);

  // 同时新请求仍可无阻塞入队（写 I/O 不持有队列锁）
  assert(manager.commitAsync("batch2-during-pause\n", [&cb2_calls](bool ok) {
    assert(ok);
    cb2_calls.fetch_add(1);
  }));
  const auto seq2 = manager.captureSequence();
  assert(seq2 > seq1);

  // 放行在途批次
  batch1_release.set_value();
  assert(flush_done_fut.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
  flusher.join();
  assert(cb1_calls.load() == 1);

  // 等待第二批也持久化
  manager.waitUntilDurable(seq2);
  assert(cb2_calls.load() == 1);

  manager.stop();
}

void test_callbacks_reentrancy_exception_self_wait_and_stop_race() {
  std::cout << "=== 回调重入/异常隔离/自等待拒绝/停止竞争测试 ===" << std::endl;

  minkv_test::ScopedTempDir tmp("group_commit_callbacks");
  GroupCommitManager manager(
      tmp.child("callbacks.log"), 4096, std::chrono::milliseconds(50));
  manager.start();

  // 1) 回调异步重入 + 锁外回调
  {
    std::promise<bool> nested_done;
    auto nested_fut = nested_done.get_future();
    std::atomic<int> outer_calls {0};
    assert(manager.commitAsync("outer\n", [&](bool ok) {
      assert(ok);
      outer_calls.fetch_add(1);
      // 如果回调持有 mutex_，这里会死锁
      bool accepted =
          manager.commitAsync("nested\n", [&](bool ok2) { nested_done.set_value(ok2); });
      assert(accepted);
    }));
    manager.flush();
    assert(outer_calls.load() == 1);
    assert(nested_fut.wait_for(std::chrono::seconds(2)) == std::future_status::ready);
    assert(nested_fut.get());
  }

  // 2) 回调抛错隔离，不中断同批后续回调和后台线程
  {
    std::atomic<int> sibling_ok {0};
    assert(manager.commitAsync(
        "thrower\n", [](bool) { throw std::runtime_error("user callback boom"); }));
    assert(manager.commitAsync("sibling\n", [&sibling_ok](bool ok) {
      if (ok)
        sibling_ok.fetch_add(1);
    }));
    manager.flush();
    assert(sibling_ok.load() == 1);
    assert(manager.commitSync("after-callback-throw\n"));
  }

  // 3) 写线程请求自等待（flush / waitUntilDurable / commitSync / stop）均抛 logic_error
  {
    std::atomic<int> rejected_count {0};
    assert(manager.commitAsync("self-wait\n", [&](bool ok) {
      assert(ok);
      try {
        manager.flush();
      } catch (const std::logic_error&) {
        rejected_count.fetch_add(1);
      }
      try {
        manager.waitUntilDurable(manager.captureSequence());
      } catch (const std::logic_error&) {
        rejected_count.fetch_add(1);
      }
      try {
        (void)manager.commitSync("forbidden\n");
      } catch (const std::logic_error&) {
        rejected_count.fetch_add(1);
      }
      try {
        manager.stop();
      } catch (const std::logic_error&) {
        rejected_count.fetch_add(1);
      }
    }));
    manager.flush();
    assert(rejected_count.load() == 4);
    assert(manager.commitSync("still-alive\n"));
  }

  // 4) 停止竞争：并发提交 + 并发 stop()，每个请求只完成一次
  {
    constexpr int kProducers = 4;
    constexpr int kPerProducer = 200;
    std::vector<std::atomic<int>> completions(kProducers * kPerProducer);
    std::vector<std::atomic<int>> results(kProducers * kPerProducer);
    std::vector<std::atomic<bool>> accepted_flags(kProducers * kPerProducer);
    for (auto& c : completions)
      c.store(0);
    for (auto& r : results)
      r.store(-1);
    for (auto& a : accepted_flags)
      a.store(false);

    std::atomic<int> started {0};
    std::vector<std::thread> producers;
    for (int t = 0; t < kProducers; ++t) {
      producers.emplace_back([&, t]() {
        started.fetch_add(1);
        for (int i = 0; i < kPerProducer; ++i) {
          const int idx = t * kPerProducer + i;
          bool acc = manager.commitAsync("race-" + std::to_string(idx) + "\n",
                                         [&, idx](bool ok) {
                                           completions[idx].fetch_add(1);
                                           results[idx].store(ok ? 1 : 0);
                                         });
          accepted_flags[idx].store(acc);
        }
      });
    }

    while (started.load() < kProducers) {
      std::this_thread::yield();
    }
    manager.stop();

    for (auto& th : producers) {
      th.join();
    }

    for (int idx = 0; idx < kProducers * kPerProducer; ++idx) {
      assert(completions[idx].load() == 1);
      if (accepted_flags[idx].load()) {
        assert(results[idx].load() == 1);
      } else {
        assert(results[idx].load() == 0);
      }
    }
  }
}

void test_io_failure_injection() {
  std::cout << "=== append / fsync 失败注入测试 ===" << std::endl;

  auto run_case = [](bool fail_append) {
    minkv_test::ScopedTempDir tmp(fail_append ? "gcm_fail_append" : "gcm_fail_sync");
    GroupCommitManager manager(
        tmp.child("fail.log"), 4096, std::chrono::milliseconds(500));
    GroupCommitManager::TestHooks hooks;
    if (fail_append) {
      hooks.append_fn = [](AppendFile&, const char*, size_t) {
        throw std::runtime_error("injected append failure");
      };
    } else {
      hooks.sync_fn = [](AppendFile&) {
        throw std::runtime_error("injected fsync failure");
      };
    }
    manager.setTestHooksForTest(hooks);
    manager.start();

    std::atomic<int> cb_calls {0};
    std::atomic<int> cb_success {0};
    assert(manager.commitAsync("async-entry\n", [&](bool ok) {
      cb_calls.fetch_add(1);
      if (ok)
        cb_success.fetch_add(1);
    }));
    const auto seq = manager.captureSequence();

    // commitSync 观察到 false
    assert(!manager.commitSync("sync-entry\n"));

    // waitUntilDurable 观察到异常
    bool wait_threw = false;
    try {
      manager.waitUntilDurable(seq);
    } catch (const std::runtime_error&) {
      wait_threw = true;
    }
    assert(wait_threw);

    // 异步回调收到 false 且只调用一次
    assert(cb_calls.load() == 1);
    assert(cb_success.load() == 0);

    // 后续持久化写被拒绝
    std::atomic<int> rejected_cb {0};
    assert(!manager.commitAsync("after-fail\n", [&](bool ok) {
      assert(!ok);
      rejected_cb.fetch_add(1);
    }));
    assert(rejected_cb.load() == 1);
    assert(!manager.commitSync("after-fail-sync\n"));

    // flush() 传播错误
    bool flush_threw = false;
    try {
      manager.flush();
    } catch (const std::runtime_error&) {
      flush_threw = true;
    }
    assert(flush_threw);

    // 显式 stop() 传播错误
    bool stop_threw = false;
    try {
      manager.stop();
    } catch (const std::runtime_error&) {
      stop_threw = true;
    }
    assert(stop_threw);
  };

  run_case(true);
  run_case(false);
}

int main() {
  std::cout << "MinKV Group Commit 系统测试开始" << std::endl;
  std::cout << std::endl;

  test_basic_group_commit();
  std::cout << std::endl;

  test_batch_threshold_triggers_before_deadline();
  std::cout << std::endl;

  test_inflight_batch_pause_and_flush_barrier();
  std::cout << std::endl;

  test_callbacks_reentrancy_exception_self_wait_and_stop_race();
  std::cout << std::endl;

  test_io_failure_injection();
  std::cout << std::endl;

  test_performance_comparison();
  std::cout << std::endl;

  test_concurrent_group_commit();
  std::cout << std::endl;

  test_repeated_start_stop();
  std::cout << std::endl;

  test_batch_optimization();

  std::cout << "所有测试完成！" << std::endl;

  return 0;
}
