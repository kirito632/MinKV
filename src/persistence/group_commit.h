#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <thread>
#include <vector>

#include "../base/append_file.h"

namespace minkv {
namespace base {

/**
 * @brief Group Commit 批量提交管理器
 *
 * 将多个写入操作批量提交到磁盘，大幅减少 fsync() 系统调用次数，提升 I/O 性能。
 *
 * 设计特点：
 * - 双重触发机制：批量大小阈值 + 时间间隔阈值
 * - 异步处理：前端提交不阻塞，后台线程负责实际 I/O
 * - 批次统一回调：同一批次共享一次 append + fsync 的成功/失败结果
 * - 回调机制：支持异步和同步两种提交方式
 *
 * 当前实现采用 sync-each-batch 持久化策略：每个后台批次都会写入 WAL 文件并
 * 调用 fsync。GroupCommitManager 直接持有 AppendFile，因此它既负责聚合，也负责
 * 当前热路径的实际 append/fsync。
 *
 * @note 批次统一回调不等于事务级原子提交。如果底层 write 在部分写入后失败，
 *       文件中可能已经包含该批次的前缀数据。
 *
 * 这是 MySQL InnoDB、PostgreSQL 等数据库系统的核心技术，
 * 在 MinKV 中用于 WAL 日志的高性能写入。
 *
 * @note 线程安全，支持多线程并发提交
 */
class GroupCommitManager {
public:
  using QueueSequence = uint64_t;

  /**
   * @brief 提交完成回调函数类型
   * @param success true表示提交成功，false表示失败
   */
  using CommitCallback = std::function<void(bool success)>;

  /**
   * @brief 测试注入钩子（用于暂停在途批次、注入 append/fsync 失败及轮转故障）
   */
  struct TestHooks {
    std::function<void(size_t batch_requests, size_t batch_bytes)> before_write;
    std::function<void(AppendFile&, const char*, size_t)> append_fn;
    std::function<void(AppendFile&)> sync_fn;
    std::function<void(AppendFile&)> rotate_sync_old_fn;
    std::function<std::unique_ptr<AppendFile>(const std::string&)> rotate_open_new_fn;
    std::function<void(const std::string&)> rotate_fsync_dir_fn;
  };

  /**
   * @brief 提交请求结构体
   *
   * 封装单个提交请求或 WAL 轮转标记的所有信息，包括数据、回调和队列序号
   */
  struct CommitRequest {
    std::string data;                                ///< 要提交的数据
    CommitCallback callback;                         ///< 完成回调函数
    std::chrono::steady_clock::time_point timestamp; ///< 请求时间戳，用于延迟统计
    QueueSequence sequence;                          ///< 单调递增的队列序号
    bool isRotation {false};                         ///< 是否为 WAL 轮转标记
    std::string nextPath;                            ///< 轮转目标文件路径
    std::shared_ptr<std::promise<void>> rotationPromise; ///< 轮转完成通知

    CommitRequest(std::string d, CommitCallback cb, QueueSequence seq)
        : data(std::move(d)),
          callback(std::move(cb)),
          timestamp(std::chrono::steady_clock::now()),
          sequence(seq) {}

    static CommitRequest makeRotation(std::string path,
                                      std::shared_ptr<std::promise<void>> promise,
                                      QueueSequence seq) {
      CommitRequest req("", nullptr, seq);
      req.isRotation = true;
      req.nextPath = std::move(path);
      req.rotationPromise = std::move(promise);
      return req;
    }
  };

  /**
   * @brief 构造Group Commit管理器
   * @param filename 目标文件名
   * @param batchSize 批量大小阈值，默认4KB
   * @param syncInterval 后台批处理等待间隔，默认10ms
   *
   * 双重触发机制：
   * - batchSize 用于判断当前积累的数据是否足够形成一个批次
   * - syncInterval 控制后台线程检查并处理 pending 队列的等待间隔
   *
   * 当前等待逻辑以 syncInterval 为主要唤醒节奏；请求入队时的 notify 不保证
   * 立即执行 I/O。syncInterval 不是 Redis-style everysec fsync 策略，而是 GCM
   * 的批处理等待参数。实际 fsync 发生在每个成功处理的 batch 内。
   */
  explicit GroupCommitManager(const std::string &filename,
                              size_t batchSize = 4096, ///< 4KB批量大小，平衡内存和I/O效率
                              std::chrono::milliseconds syncInterval =
                                  std::chrono::milliseconds(10)); ///< 10ms最大延迟

  /**
   * @brief 析构函数，确保资源正确释放
   *
   * 析构时自动停止后台线程，处理剩余请求
   */
  ~GroupCommitManager();

  // 禁止拷贝和赋值，确保资源管理的唯一性
  GroupCommitManager(const GroupCommitManager &) = delete;
  GroupCommitManager &operator=(const GroupCommitManager &) = delete;

  /**
   * @brief 异步提交数据
   * @param data 要提交的数据
   * @param callback 完成回调函数，可选
   *
   * 前端线程调用此接口提交数据，立即返回不阻塞。
   * @return true 表示数据已进入待处理队列，false 表示管理器已停止。
   *         入队成功不代表已经 append/fsync 到磁盘，实际 I/O 由后台线程批量处理。
   */
  bool commitAsync(std::string data, CommitCallback callback = nullptr);

  /**
   * @brief 同步提交数据（阻塞等待完成）
   * @param data 要提交的数据
   * @return true表示提交成功，false表示失败
   *
   * 内部使用 promise/future 机制实现同步等待
   * 适用于需要确认提交结果的场景
   */
  bool commitSync(const std::string &data);

  /**
   * @brief 强制刷新所有已接受的数据（包括在途批次）
   *
   * 等价于 waitUntilDurable(captureSequence())。
   * 仅由后台单写线程执行 I/O；若后台已失败或本次刷新失败，抛出 std::runtime_error。
   * 在后台写线程上调用会抛出 std::logic_error。
   */
  void flush();

  /**
   * @brief 捕获当前已入队的最高队列序号
   */
  QueueSequence captureSequence() const;

  /**
   * @brief 等待连续持久化进度覆盖指定队列序号
   * @throws std::logic_error 在写线程上同步等待自身
   * @throws std::runtime_error 后台写入/同步失败或管理器在达到该序号前已停止
   */
  void waitUntilDurable(QueueSequence sequence);

  /**
   * @brief 向 FIFO 队列投递 WAL 轮转标记（不得跨轮转标记合批）
   *
   * 写线程先同步旧文件，再打开 next_path 并同步父目录，完成后切换到新文件继续消费。
   * 队列关闭或已故障时抛出 std::runtime_error；轮转执行期间 I/O 失败通过 future 报告
   * 并停止接受后续持久化写。
   */
  std::future<void> enqueueRotation(const std::string& next_path);

  /**
   * @brief 启动后台同步线程
   *
   * 重复调用安全，线程已运行时直接返回；返回时后台工作线程已进入等待循环。
   */
  void start();

  /**
   * @brief 停止后台同步线程
   *
   * 先关闭入口，再排空所有已接受请求并 join 后台线程；重复调用安全。
   * 若后台写入/同步发生过失败，显式 stop() 会抛出 std::runtime_error。
   */
  void stop();

  /**
   * @brief 设置测试钩子（线程安全，供单测注入故障或暂停在途批次）
   */
  void setTestHooksForTest(TestHooks hooks);

  /**
   * @brief 返回后台工作线程是否已就绪
   */
  bool isWorkerReady() const;

  /**
   * @brief 性能统计信息结构体
   *
   * 提供详细的性能指标，用于监控和调优
   */
  struct Stats {
    uint64_t totalCommits;                ///< 总提交请求数
    uint64_t totalBatches;                ///< 总批次数
    uint64_t totalBytes;                  ///< 总字节数
    double avgBatchSize;                  ///< 平均批次大小
    std::chrono::milliseconds avgLatency; ///< 平均延迟
  };

  /**
   * @brief 获取性能统计信息
   * @return 当前的性能统计数据
   *
   * 用于性能分析和系统调优
   */
  Stats getStats() const;

private:
  void syncThreadFunc();
  bool writeBatch(const std::vector<CommitRequest>& batch, size_t batchBytes,
                  std::string& error_out);
  bool executeRotation(const std::string& next_path, std::string& error_out);
  static void fsyncParentDirectory(const std::string& filepath);
  bool readyToFlushLocked() const;
  bool isOnWriterThreadLocked() const;
  static void invokeCallbackSafely(const CommitCallback& callback, bool success);

  std::unique_ptr<AppendFile> file_;             ///< 文件写入器，仅由后台写线程访问
  const size_t batchSize_;                       ///< 批量大小阈值
  const std::chrono::milliseconds syncInterval_; ///< 后台批处理等待间隔

  std::thread syncThread_;    ///< 后台同步线程
  std::mutex lifecycleMutex_; ///< 保护后台线程启动/停止生命周期

  // 保护共享队列与同步状态（单写线程 + 多生产者）
  mutable std::mutex mutex_;
  std::condition_variable cond_;        ///< 唤醒后台写线程
  std::condition_variable durableCond_; ///< 唤醒等待持久化的调用线程
  std::condition_variable readyCond_;   ///< 通知 start() 工作线程已就绪
  std::queue<CommitRequest> pendingRequests_;

  bool accepting_;                  ///< 是否接受新写入
  bool stopping_;                   ///< 是否请求停止
  bool workerRunning_;              ///< 工作线程是否活跃
  bool workerReady_;                ///< 工作线程是否已进入主循环
  std::thread::id workerThreadId_;  ///< 当前后台写线程 ID（仅在 mutex_ 下读写）
  bool failed_;                     ///< 是否发生过不可恢复的写入/同步失败
  std::string lastError_;           ///< 首次失败的错误描述

  QueueSequence enqueuedSeq_;         ///< 最近一次已接受请求的队列序号
  QueueSequence durableSeq_;          ///< 连续已同步且回调完成的最高队列序号
  QueueSequence completedSeq_;        ///< 连续已结束（成功或失败且回调完成）的最高序号
  QueueSequence requestedDurableSeq_; ///< 同步等待者要求立即刷盘的最高序号

  // 当前批次状态信息（mutex_ 保护）
  size_t currentBatchSize_;
  size_t pendingRotations_;
  bool hasBatchDeadline_;
  std::chrono::steady_clock::time_point batchDeadline_;

  // 测试钩子（testHooksMutex_ 保护，调用前拷贝，不在锁内执行）
  mutable std::mutex testHooksMutex_;
  TestHooks testHooks_;

  // 性能统计数据，使用独立的锁避免影响主路径性能
  mutable std::mutex statsMutex_;
  uint64_t totalCommits_;
  uint64_t totalBatches_;
  uint64_t totalBytes_;
  std::chrono::steady_clock::time_point lastSyncTime_;
};

} // namespace base
} // namespace minkv
