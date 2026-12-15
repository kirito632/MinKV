#include "group_commit.h"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <stdexcept>
#include <utility>

#include "../base/async_logger.h"

namespace minkv {
namespace base {

GroupCommitManager::GroupCommitManager(const std::string& filename, size_t batchSize,
                                       std::chrono::milliseconds syncInterval)
    : batchSize_(batchSize),
      syncInterval_(syncInterval),
      accepting_(false),
      stopping_(false),
      workerRunning_(false),
      workerReady_(false),
      failed_(false),
      enqueuedSeq_(0),
      durableSeq_(0),
      completedSeq_(0),
      requestedDurableSeq_(0),
      currentBatchSize_(0),
      pendingRotations_(0),
      hasBatchDeadline_(false),
      totalCommits_(0),
      totalBatches_(0),
      totalBytes_(0) {
  try {
    file_ = std::make_unique<AppendFile>(filename);
    lastSyncTime_ = std::chrono::steady_clock::now();
  } catch (const std::exception& e) {
    throw std::runtime_error("Failed to create GroupCommitManager: " +
                             std::string(e.what()));
  }
}

GroupCommitManager::~GroupCommitManager() {
  try {
    stop();
  } catch (...) {
  }
}

void GroupCommitManager::start() {
  std::lock_guard<std::mutex> lifecycle_lock(lifecycleMutex_);

  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (failed_) {
      throw std::runtime_error("GroupCommitManager failed: " + lastError_);
    }
    if (workerRunning_) {
      return;
    }
    stopping_ = false;
    accepting_ = true;
    workerRunning_ = true;
    workerReady_ = false;
  }

  if (syncThread_.joinable()) {
    syncThread_.join();
  }

  try {
    syncThread_ = std::thread(&GroupCommitManager::syncThreadFunc, this);
  } catch (...) {
    std::lock_guard<std::mutex> lock(mutex_);
    accepting_ = false;
    stopping_ = false;
    workerRunning_ = false;
    workerReady_ = false;
    throw;
  }

  std::unique_lock<std::mutex> lock(mutex_);
  readyCond_.wait(lock, [this] { return workerReady_ || !workerRunning_; });
}

void GroupCommitManager::stop() {
  std::lock_guard<std::mutex> lifecycle_lock(lifecycleMutex_);

  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (isOnWriterThreadLocked()) {
      throw std::logic_error("GroupCommitManager: cannot stop from writer thread");
    }
    accepting_ = false;
    stopping_ = true;
    cond_.notify_all();
  }

  if (syncThread_.joinable()) {
    syncThread_.join();
  }

  std::lock_guard<std::mutex> lock(mutex_);
  workerRunning_ = false;
  workerReady_ = false;
  workerThreadId_ = std::thread::id();
  durableCond_.notify_all();
  if (failed_) {
    throw std::runtime_error("GroupCommitManager failed: " + lastError_);
  }
}

bool GroupCommitManager::commitAsync(std::string data, CommitCallback callback) {
  bool accepted = false;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (accepting_ && !failed_) {
      const size_t data_size = data.size();
      const bool was_empty = pendingRequests_.empty();
      const size_t prev_batch_size = currentBatchSize_;
      const QueueSequence seq = ++enqueuedSeq_;

      pendingRequests_.emplace(std::move(data), std::move(callback), seq);
      currentBatchSize_ += data_size;

      if (was_empty) {
        batchDeadline_ = std::chrono::steady_clock::now() + syncInterval_;
        hasBatchDeadline_ = true;
      }

      if (was_empty || (prev_batch_size < batchSize_ && currentBatchSize_ >= batchSize_) ||
          syncInterval_ <= std::chrono::milliseconds(0)) {
        cond_.notify_one();
      }
      accepted = true;
    }
  }

  if (!accepted) {
    invokeCallbackSafely(callback, false);
    return false;
  }

  return true;
}

bool GroupCommitManager::commitSync(const std::string& data) {
  std::unique_lock<std::mutex> lock(mutex_);
  if (isOnWriterThreadLocked()) {
    throw std::logic_error(
        "GroupCommitManager: cannot call commitSync on writer thread");
  }
  if (!accepting_ || failed_) {
    return false;
  }

  const size_t data_size = data.size();
  const bool was_empty = pendingRequests_.empty();
  const QueueSequence seq = ++enqueuedSeq_;

  pendingRequests_.emplace(data, nullptr, seq);
  currentBatchSize_ += data_size;

  if (was_empty) {
    batchDeadline_ = std::chrono::steady_clock::now() + syncInterval_;
    hasBatchDeadline_ = true;
  }

  if (seq > requestedDurableSeq_) {
    requestedDurableSeq_ = seq;
  }
  cond_.notify_one();

  durableCond_.wait(lock, [this, seq] {
    return durableSeq_ >= seq || (failed_ && completedSeq_ >= seq) ||
           (!workerRunning_ && pendingRequests_.empty());
  });

  return !failed_ && durableSeq_ >= seq;
}

GroupCommitManager::QueueSequence GroupCommitManager::captureSequence() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return enqueuedSeq_;
}

void GroupCommitManager::waitUntilDurable(QueueSequence sequence) {
  std::unique_lock<std::mutex> lock(mutex_);
  if (isOnWriterThreadLocked()) {
    throw std::logic_error("GroupCommitManager: cannot wait on writer thread");
  }
  if (failed_) {
    throw std::runtime_error("GroupCommitManager failed: " + lastError_);
  }
  if (sequence == 0 || durableSeq_ >= sequence) {
    return;
  }

  if (sequence > requestedDurableSeq_) {
    requestedDurableSeq_ = sequence;
    cond_.notify_one();
  }

  durableCond_.wait(lock, [this, sequence] {
    return durableSeq_ >= sequence || (failed_ && completedSeq_ >= sequence) ||
           (!workerRunning_ && pendingRequests_.empty());
  });

  if (failed_) {
    throw std::runtime_error("GroupCommitManager failed: " + lastError_);
  }
  if (durableSeq_ < sequence) {
    throw std::runtime_error(
        "GroupCommitManager stopped before sequence became durable");
  }
}

void GroupCommitManager::flush() { waitUntilDurable(captureSequence()); }

std::future<void> GroupCommitManager::enqueueRotation(const std::string& next_path) {
  if (next_path.empty()) {
    throw std::invalid_argument("GroupCommitManager: next_path must not be empty");
  }

  std::lock_guard<std::mutex> lock(mutex_);
  if (isOnWriterThreadLocked()) {
    throw std::logic_error(
        "GroupCommitManager: cannot enqueueRotation on writer thread");
  }
  if (!accepting_ || failed_) {
    throw std::runtime_error(
        "GroupCommitManager cannot enqueue rotation: " +
        (lastError_.empty() ? "not accepting writes" : lastError_));
  }

  auto promise = std::make_shared<std::promise<void>>();
  auto fut = promise->get_future();
  const QueueSequence seq = ++enqueuedSeq_;
  pendingRequests_.push(CommitRequest::makeRotation(next_path, std::move(promise), seq));
  ++pendingRotations_;
  if (seq > requestedDurableSeq_) {
    requestedDurableSeq_ = seq;
  }
  cond_.notify_one();
  return fut;
}

void GroupCommitManager::fsyncParentDirectory(const std::string& filepath) {
  std::filesystem::path parent = std::filesystem::path(filepath).parent_path();
  const std::string dir_path = parent.empty() ? "." : parent.string();
  int dir_fd = ::open(dir_path.c_str(), O_RDONLY | O_DIRECTORY);
  if (dir_fd < 0) {
    throw std::runtime_error("open parent dir failed (" + dir_path +
                             "): " + std::strerror(errno));
  }
  const int rc = ::fsync(dir_fd);
  const int saved_errno = errno;
  ::close(dir_fd);
  if (rc != 0) {
    throw std::runtime_error("fsync parent dir failed (" + dir_path +
                             "): " + std::strerror(saved_errno));
  }
}

bool GroupCommitManager::executeRotation(const std::string& next_path,
                                         std::string& error_out) {
  TestHooks hooks;
  {
    std::lock_guard<std::mutex> lock(testHooksMutex_);
    hooks = testHooks_;
  }

  try {
    // 1. 同步旧 WAL 文件，确保切点 L 及之前的所有记录可靠落盘
    if (file_) {
      if (hooks.rotate_sync_old_fn) {
        hooks.rotate_sync_old_fn(*file_);
      } else {
        file_->sync();
      }
    }

    // 2. 打开新 WAL 文件
    std::unique_ptr<AppendFile> new_file;
    if (hooks.rotate_open_new_fn) {
      new_file = hooks.rotate_open_new_fn(next_path);
      if (!new_file) {
        throw std::runtime_error("rotate_open_new_fn returned null file");
      }
    } else {
      new_file = std::make_unique<AppendFile>(next_path);
    }

    // 3. 同步父目录，确保新 WAL 目录项持久化
    std::filesystem::path parent = std::filesystem::path(next_path).parent_path();
    const std::string dir_path = parent.empty() ? "." : parent.string();
    if (hooks.rotate_fsync_dir_fn) {
      hooks.rotate_fsync_dir_fn(dir_path);
    } else {
      fsyncParentDirectory(next_path);
    }

    // 4. 仅在全部成功后切换到新文件
    file_ = std::move(new_file);
    return true;
  } catch (const std::exception& e) {
    error_out = std::string("WAL rotation failed: ") + e.what();
    LOG_ERROR << error_out;
    return false;
  } catch (...) {
    error_out = "WAL rotation failed: unknown error";
    LOG_ERROR << error_out;
    return false;
  }
}

void GroupCommitManager::setTestHooksForTest(TestHooks hooks) {
  std::lock_guard<std::mutex> lock(testHooksMutex_);
  testHooks_ = std::move(hooks);
}

bool GroupCommitManager::isWorkerReady() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return workerReady_;
}

bool GroupCommitManager::isOnWriterThreadLocked() const {
  return workerRunning_ && workerThreadId_ != std::thread::id() &&
         std::this_thread::get_id() == workerThreadId_;
}

bool GroupCommitManager::readyToFlushLocked() const {
  if (pendingRequests_.empty()) {
    return false;
  }
  if (stopping_ || failed_ || pendingRotations_ > 0) {
    return true;
  }
  if (currentBatchSize_ >= batchSize_) {
    return true;
  }
  if (requestedDurableSeq_ > durableSeq_) {
    return true;
  }
  if (!hasBatchDeadline_ || std::chrono::steady_clock::now() >= batchDeadline_) {
    return true;
  }
  return false;
}

void GroupCommitManager::invokeCallbackSafely(const CommitCallback& callback,
                                              bool success) {
  if (!callback) {
    return;
  }
  try {
    callback(success);
  } catch (const std::exception& e) {
    LOG_ERROR << "GroupCommitManager callback threw exception: " << e.what();
  } catch (...) {
    LOG_ERROR << "GroupCommitManager callback threw unknown exception";
  }
}

bool GroupCommitManager::writeBatch(const std::vector<CommitRequest>& batch,
                                    size_t batchBytes, std::string& error_out) {
  TestHooks hooks;
  {
    std::lock_guard<std::mutex> lock(testHooksMutex_);
    hooks = testHooks_;
  }

  auto do_append = [&](const char* data, size_t len) {
    if (len == 0) {
      return;
    }
    if (hooks.append_fn) {
      hooks.append_fn(*file_, data, len);
    } else {
      file_->append(data, len);
    }
  };

  auto do_sync = [&]() {
    if (hooks.sync_fn) {
      hooks.sync_fn(*file_);
    } else {
      file_->sync();
    }
  };

  try {
    if (batch.size() == 1) {
      const auto& data = batch.front().data;
      do_append(data.data(), data.size());
    } else {
      std::string buffer;
      buffer.reserve(batchBytes);
      for (const auto& request : batch) {
        buffer.append(request.data);
      }
      do_append(buffer.data(), buffer.size());
    }

    do_sync();
    return true;
  } catch (const std::exception& e) {
    error_out = e.what();
    LOG_ERROR << "Group commit failed: " << error_out;
    return false;
  } catch (...) {
    error_out = "unknown I/O error";
    LOG_ERROR << "Group commit failed: " << error_out;
    return false;
  }
}

void GroupCommitManager::syncThreadFunc() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    workerThreadId_ = std::this_thread::get_id();
    workerReady_ = true;
    readyCond_.notify_all();
  }

  while (true) {
    std::vector<CommitRequest> batch;
    size_t batchBytes = 0;
    QueueSequence batchMaxSeq = 0;
    bool alreadyFailed = false;
    bool isRotation = false;
    std::string rotationNextPath;
    std::shared_ptr<std::promise<void>> rotationPromise;
    std::string existingError;

    {
      std::unique_lock<std::mutex> lock(mutex_);

      while (pendingRequests_.empty() && !stopping_) {
        cond_.wait(lock);
      }

      if (pendingRequests_.empty() && stopping_) {
        break;
      }

      while (!readyToFlushLocked()) {
        if (hasBatchDeadline_) {
          cond_.wait_until(lock, batchDeadline_,
                           [this] { return readyToFlushLocked(); });
        } else {
          cond_.wait(lock, [this] { return readyToFlushLocked(); });
        }
      }

      alreadyFailed = failed_;
      existingError = lastError_;

      if (pendingRequests_.front().isRotation) {
        CommitRequest rotReq = std::move(pendingRequests_.front());
        pendingRequests_.pop();
        if (pendingRotations_ > 0) {
          --pendingRotations_;
        }
        isRotation = true;
        batchMaxSeq = rotReq.sequence;
        rotationNextPath = std::move(rotReq.nextPath);
        rotationPromise = std::move(rotReq.rotationPromise);
        if (!pendingRequests_.empty() && !pendingRequests_.front().isRotation) {
          batchDeadline_ = std::chrono::steady_clock::now() + syncInterval_;
          hasBatchDeadline_ = true;
        } else {
          hasBatchDeadline_ = false;
        }
      } else {
        batch.reserve(pendingRequests_.size());
        // 绝不跨轮转标记合批：遇到 isRotation 立即停止本批出队
        while (!pendingRequests_.empty() && !pendingRequests_.front().isRotation) {
          batch.push_back(std::move(pendingRequests_.front()));
          batchBytes += batch.back().data.size();
          batchMaxSeq = batch.back().sequence;
          pendingRequests_.pop();
        }
        if (currentBatchSize_ >= batchBytes) {
          currentBatchSize_ -= batchBytes;
        } else {
          currentBatchSize_ = 0;
        }
        if (pendingRequests_.empty() || pendingRequests_.front().isRotation) {
          hasBatchDeadline_ = false;
        } else {
          batchDeadline_ = std::chrono::steady_clock::now() + syncInterval_;
          hasBatchDeadline_ = true;
        }
      }
    }

    if (isRotation) {
      bool success = false;
      std::string error_msg = existingError;
      if (!alreadyFailed) {
        success = executeRotation(rotationNextPath, error_msg);
      }

      if (!success) {
        std::string final_err;
        {
          std::lock_guard<std::mutex> lock(mutex_);
          failed_ = true;
          accepting_ = false;
          if (lastError_.empty()) {
            lastError_ = error_msg.empty() ? "WAL rotation failed" : error_msg;
          }
          final_err = lastError_;
        }
        if (rotationPromise) {
          rotationPromise->set_exception(
              std::make_exception_ptr(std::runtime_error(final_err)));
        }
      } else {
        if (rotationPromise) {
          rotationPromise->set_value();
        }
      }

      {
        std::lock_guard<std::mutex> lock(mutex_);
        if (success && batchMaxSeq > durableSeq_) {
          durableSeq_ = batchMaxSeq;
        }
        if (batchMaxSeq > completedSeq_) {
          completedSeq_ = batchMaxSeq;
        }
        durableCond_.notify_all();
      }
      continue;
    }

    if (batch.empty()) {
      continue;
    }

    TestHooks hooks;
    {
      std::lock_guard<std::mutex> lock(testHooksMutex_);
      hooks = testHooks_;
    }

    if (!alreadyFailed && hooks.before_write) {
      hooks.before_write(batch.size(), batchBytes);
    }

    bool success = false;
    std::string error_msg;
    if (!alreadyFailed) {
      success = writeBatch(batch, batchBytes, error_msg);
    }

    if (success) {
      std::lock_guard<std::mutex> statsLock(statsMutex_);
      totalCommits_ += batch.size();
      totalBatches_++;
      totalBytes_ += batchBytes;
      lastSyncTime_ = std::chrono::steady_clock::now();
    }

    if (!success) {
      // 失败先关闭入口并记录错误，防止回调重入继续接受写入
      std::lock_guard<std::mutex> lock(mutex_);
      failed_ = true;
      accepting_ = false;
      if (lastError_.empty()) {
        lastError_ = error_msg.empty() ? "Group commit I/O failed" : error_msg;
      }
    }

    // 锁外执行回调，完成后再推进 durableSeq_/completedSeq_ 并唤醒等待者，
    // 确保 flush()/waitUntilDurable()/commitSync() 返回时本批回调也已全部完成。
    for (const auto& req : batch) {
      invokeCallbackSafely(req.callback, success);
    }

    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (success && batchMaxSeq > durableSeq_) {
        durableSeq_ = batchMaxSeq;
      }
      if (batchMaxSeq > completedSeq_) {
        completedSeq_ = batchMaxSeq;
      }
      durableCond_.notify_all();
    }
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    workerRunning_ = false;
    workerReady_ = false;
    workerThreadId_ = std::thread::id();
    durableCond_.notify_all();
  }
}

GroupCommitManager::Stats GroupCommitManager::getStats() const {
  std::lock_guard<std::mutex> lock(statsMutex_);

  Stats stats;
  stats.totalCommits = totalCommits_;
  stats.totalBatches = totalBatches_;
  stats.totalBytes = totalBytes_;

  if (totalBatches_ > 0) {
    stats.avgBatchSize = static_cast<double>(totalCommits_) / totalBatches_;
  } else {
    stats.avgBatchSize = 0.0;
  }

  stats.avgLatency = syncInterval_;
  return stats;
}

}  // namespace base
}  // namespace minkv
