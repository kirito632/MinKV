#include "async_logger.h"

#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <shared_mutex>
#include <sstream>
#include <utility>

#include "append_file.h"

namespace minkv {
namespace base {

namespace {

struct GlobalLoggerState {
  std::shared_mutex logger_mutex;
  std::unique_ptr<AsyncLogger> file_logger;

  std::mutex sink_mutex;
  AsyncLogger::LogSink custom_sink;

  std::mutex stderr_mutex;

  ~GlobalLoggerState() {
    // Ensure process-exit drain and flush of any active global file logger.
    AsyncLogger::disableFileLogging();
  }
};

GlobalLoggerState &global_state() {
  static GlobalLoggerState state;
  return state;
}

} // namespace

std::atomic<LogLevel> AsyncLogger::logLevel_ {LogLevel::INFO};
std::atomic<LogLevel> AsyncLogger::stderrLogLevel_ {LogLevel::WARN};
std::atomic<bool> AsyncLogger::fileLoggingEnabled_ {false};
std::atomic<bool> AsyncLogger::customSinkEnabled_ {false};

AsyncLogger::AsyncLogger(const std::string &basename, size_t rollSize)
    : basename_(basename),
      rollSize_(rollSize),
      running_(false) {
  // Deliberately defer FixedBuffer allocation until start() or append()
  // so disabled/stopped loggers consume 0 buffer bytes.
}

AsyncLogger::~AsyncLogger() {
  stop();
}

void AsyncLogger::start() {
  std::lock_guard<std::mutex> lock(lifecycleMutex_);

  if (running_.load(std::memory_order_acquire)) {
    return;
  }

  if (thread_.joinable()) {
    thread_.join();
  }

  {
    std::lock_guard<std::mutex> buf_lock(mutex_);
    if (!currentBuffer_) {
      currentBuffer_ = std::make_unique<Buffer>();
    }
    if (!nextBuffer_) {
      nextBuffer_ = std::make_unique<Buffer>();
    }
    workerReady_ = false;
    workerActive_ = true;
    syncRequested_.store(false, std::memory_order_release);
  }

  running_.store(true, std::memory_order_release);
  try {
    thread_ = std::thread(&AsyncLogger::threadFunc, this);
  } catch (...) {
    running_.store(false, std::memory_order_release);
    std::lock_guard<std::mutex> buf_lock(mutex_);
    workerActive_ = false;
    currentBuffer_.reset();
    nextBuffer_.reset();
    throw;
  }

  // Wait until background thread has opened the log file (or exited on error)
  // so immediate append() + stop() cannot race ahead of thread startup.
  std::unique_lock<std::mutex> ready_lock(mutex_);
  readyCond_.wait(ready_lock, [this]() { return workerReady_ || !workerActive_; });
}

void AsyncLogger::stop() {
  std::lock_guard<std::mutex> lock(lifecycleMutex_);

  const bool was_running = running_.exchange(false, std::memory_order_acq_rel);
  if (was_running || thread_.joinable()) {
    {
      std::lock_guard<std::mutex> buf_lock(mutex_);
      cond_.notify_all();
    }
    if (thread_.joinable()) {
      thread_.join();
    }
  }

  // Release buffers once the worker has fully drained and exited.
  {
    std::lock_guard<std::mutex> buf_lock(mutex_);
    currentBuffer_.reset();
    nextBuffer_.reset();
    buffers_.clear();
    workerActive_ = false;
    flushDoneCond_.notify_all();
  }
}

void AsyncLogger::append(const char *logline, size_t len) {
  if (!logline || len == 0) {
    return;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  size_t offset = 0;
  bool should_notify = false;

  while (offset < len) {
    if (!currentBuffer_) {
      currentBuffer_ = std::make_unique<Buffer>();
    }

    const size_t remaining = len - offset;
    if (currentBuffer_->avail() >= remaining) {
      currentBuffer_->append(logline + offset, remaining);
      offset += remaining;
    } else {
      if (!currentBuffer_->empty()) {
        buffers_.push_back(std::move(currentBuffer_));
        if (nextBuffer_) {
          currentBuffer_ = std::move(nextBuffer_);
        } else {
          currentBuffer_ = std::make_unique<Buffer>();
        }
        should_notify = true;
      }
      const size_t chunk = std::min(remaining, currentBuffer_->avail());
      currentBuffer_->append(logline + offset, chunk);
      offset += chunk;
      if (offset < len) {
        buffers_.push_back(std::move(currentBuffer_));
        currentBuffer_ = std::make_unique<Buffer>();
        should_notify = true;
      }
    }
  }

  if (should_notify) {
    cond_.notify_one();
  }
}

void AsyncLogger::flush() {
  std::unique_lock<std::mutex> lock(mutex_);
  if (!workerActive_) {
    return;
  }
  const uint64_t target = ++flushRequestSeq_;
  cond_.notify_one();
  flushDoneCond_.wait(lock, [this, target]() {
    return !workerActive_ || flushCompletedSeq_ >= target;
  });
}

void AsyncLogger::sync() {
  syncRequested_.store(true, std::memory_order_release);
  std::lock_guard<std::mutex> lock(mutex_);
  cond_.notify_one();
}

size_t AsyncLogger::allocatedBufferBytes() const {
  size_t bytes = backendBufferBytes_.load(std::memory_order_acquire);
  std::lock_guard<std::mutex> lock(mutex_);
  if (currentBuffer_) {
    bytes += sizeof(Buffer);
  }
  if (nextBuffer_) {
    bytes += sizeof(Buffer);
  }
  bytes += buffers_.size() * sizeof(Buffer);
  return bytes;
}

void AsyncLogger::threadFunc() {
  auto update_backend_bytes = [&](const BufferPtr &b1,
                                  const BufferPtr &b2,
                                  const BufferVector &to_write) {
    size_t count = to_write.size() + (b1 ? 1 : 0) + (b2 ? 1 : 0);
    backendBufferBytes_.store(count * sizeof(Buffer), std::memory_order_release);
  };

  std::string filename = basename_ + ".log";
  std::unique_ptr<AppendFile> output;

  try {
    output = std::make_unique<AppendFile>(filename);
  } catch (const std::exception &e) {
    std::cerr << "Failed to create log file: " << e.what() << std::endl;
    std::lock_guard<std::mutex> lock(mutex_);
    workerActive_ = false;
    readyCond_.notify_all();
    flushDoneCond_.notify_all();
    return;
  }

  BufferPtr newBuffer1 = std::make_unique<Buffer>();
  BufferPtr newBuffer2 = std::make_unique<Buffer>();
  BufferVector buffersToWrite;
  buffersToWrite.reserve(16);
  update_backend_bytes(newBuffer1, newBuffer2, buffersToWrite);

  {
    std::lock_guard<std::mutex> lock(mutex_);
    workerReady_ = true;
    readyCond_.notify_all();
  }

  auto lastSync = std::chrono::steady_clock::now();
  constexpr auto kSyncInterval = std::chrono::seconds(3);

  while (true) {
    uint64_t seen_flush_seq = 0;
    {
      std::unique_lock<std::mutex> lock(mutex_);
      if (buffers_.empty() && running_.load(std::memory_order_acquire) &&
          flushRequestSeq_ == flushCompletedSeq_ &&
          !syncRequested_.load(std::memory_order_acquire)) {
        cond_.wait_for(lock, std::chrono::seconds(3), [this]() {
          return !running_.load(std::memory_order_acquire) || !buffers_.empty() ||
                 flushRequestSeq_ != flushCompletedSeq_ ||
                 syncRequested_.load(std::memory_order_acquire);
        });
      }

      seen_flush_seq = flushRequestSeq_;
      const bool has_current = currentBuffer_ && !currentBuffer_->empty();
      const bool is_running = running_.load(std::memory_order_acquire);

      if (!is_running && buffers_.empty() && !has_current) {
        flushCompletedSeq_ = std::max(flushCompletedSeq_, seen_flush_seq);
        flushDoneCond_.notify_all();
        break;
      }

      if (has_current) {
        buffers_.push_back(std::move(currentBuffer_));
        if (is_running) {
          currentBuffer_ = newBuffer1 ? std::exchange(newBuffer1, nullptr)
                                      : std::make_unique<Buffer>();
        }
      }

      buffersToWrite.swap(buffers_);
      if (is_running && !nextBuffer_ && newBuffer2) {
        nextBuffer_ = std::exchange(newBuffer2, nullptr);
      }
      update_backend_bytes(newBuffer1, newBuffer2, buffersToWrite);
    }

    for (const auto &buffer : buffersToWrite) {
      if (buffer && !buffer->empty()) {
        try {
          output->append(buffer->data(), buffer->length());
        } catch (const std::exception &e) {
          std::cerr << "Log write failed: " << e.what() << std::endl;
        }
      }
    }

    auto now = std::chrono::steady_clock::now();
    const bool needSync = syncRequested_.exchange(false, std::memory_order_acquire);
    if (needSync || now - lastSync >= kSyncInterval) {
      try {
        output->sync();
      } catch (const std::exception &e) {
        std::cerr << "Sync failed: " << e.what() << std::endl;
      }
      lastSync = now;
    }

    if (buffersToWrite.size() > 2) {
      buffersToWrite.resize(2);
    }

    if (!buffersToWrite.empty() && !newBuffer1) {
      newBuffer1 = std::move(buffersToWrite.back());
      buffersToWrite.pop_back();
      newBuffer1->reset();
    }

    if (!buffersToWrite.empty() && !newBuffer2) {
      newBuffer2 = std::move(buffersToWrite.back());
      buffersToWrite.pop_back();
      newBuffer2->reset();
    }

    buffersToWrite.clear();
    update_backend_bytes(newBuffer1, newBuffer2, buffersToWrite);

    if (seen_flush_seq > 0) {
      std::lock_guard<std::mutex> lock(mutex_);
      flushCompletedSeq_ = std::max(flushCompletedSeq_, seen_flush_seq);
      flushDoneCond_.notify_all();
    }
  }

  if (output) {
    try {
      output->sync();
    } catch (const std::exception &e) {
      std::cerr << "Final sync failed: " << e.what() << std::endl;
    }
  }

  newBuffer1.reset();
  newBuffer2.reset();
  buffersToWrite.clear();
  backendBufferBytes_.store(0, std::memory_order_release);

  {
    std::lock_guard<std::mutex> lock(mutex_);
    workerActive_ = false;
    flushDoneCond_.notify_all();
  }
}

void AsyncLogger::enableFileLogging(const std::string &basename, size_t rollSize) {
  auto &state = global_state();
  std::unique_lock<std::shared_mutex> lock(state.logger_mutex);
  if (state.file_logger) {
    fileLoggingEnabled_.store(false, std::memory_order_release);
    state.file_logger->stop();
    state.file_logger.reset();
  }
  auto logger = std::make_unique<AsyncLogger>(basename, rollSize);
  logger->start();
  state.file_logger = std::move(logger);
  fileLoggingEnabled_.store(true, std::memory_order_release);
}

void AsyncLogger::disableFileLogging() {
  auto &state = global_state();
  std::unique_lock<std::shared_mutex> lock(state.logger_mutex);
  fileLoggingEnabled_.store(false, std::memory_order_release);
  if (state.file_logger) {
    state.file_logger->stop();
    state.file_logger.reset();
  }
}

bool AsyncLogger::isFileLoggingEnabled() noexcept {
  return fileLoggingEnabled_.load(std::memory_order_acquire);
}

size_t AsyncLogger::globalAllocatedBufferBytes() {
  auto &state = global_state();
  std::shared_lock<std::shared_mutex> lock(state.logger_mutex);
  return state.file_logger ? state.file_logger->allocatedBufferBytes() : 0;
}

AsyncLogger &AsyncLogger::instance() {
  auto &state = global_state();
  {
    std::shared_lock<std::shared_mutex> rlock(state.logger_mutex);
    if (state.file_logger) {
      return *state.file_logger;
    }
  }
  std::unique_lock<std::shared_mutex> wlock(state.logger_mutex);
  if (!state.file_logger) {
    auto logger = std::make_unique<AsyncLogger>("minkv");
    logger->start();
    state.file_logger = std::move(logger);
    fileLoggingEnabled_.store(true, std::memory_order_release);
  }
  return *state.file_logger;
}

void AsyncLogger::setLogLevel(LogLevel level) {
  logLevel_.store(level, std::memory_order_release);
}

LogLevel AsyncLogger::getLogLevel() {
  return logLevel_.load(std::memory_order_acquire);
}

void AsyncLogger::setStderrLogLevel(LogLevel level) {
  stderrLogLevel_.store(level, std::memory_order_release);
}

LogLevel AsyncLogger::getStderrLogLevel() {
  return stderrLogLevel_.load(std::memory_order_acquire);
}

void AsyncLogger::setCustomSink(LogSink sink) {
  auto &state = global_state();
  std::lock_guard<std::mutex> lock(state.sink_mutex);
  const bool enabled = static_cast<bool>(sink);
  state.custom_sink = std::move(sink);
  customSinkEnabled_.store(enabled, std::memory_order_release);
}

bool AsyncLogger::shouldLog(LogLevel level) noexcept {
  if (level == LogLevel::FATAL) {
    return true;
  }
  if (level < logLevel_.load(std::memory_order_relaxed)) {
    return false;
  }
  if (fileLoggingEnabled_.load(std::memory_order_acquire) ||
      customSinkEnabled_.load(std::memory_order_acquire)) {
    return true;
  }
  return level >= stderrLogLevel_.load(std::memory_order_relaxed);
}

void AsyncLogger::submitFormattedLog(LogLevel level, const std::string &line) noexcept {
  try {
    auto &state = global_state();
    bool delivered_to_sink = false;

    if (customSinkEnabled_.load(std::memory_order_acquire)) {
      LogSink sink_copy;
      {
        std::lock_guard<std::mutex> lock(state.sink_mutex);
        sink_copy = state.custom_sink;
      }
      if (sink_copy) {
        sink_copy(level, line);
        delivered_to_sink = true;
      }
    }

    if (fileLoggingEnabled_.load(std::memory_order_acquire)) {
      std::shared_lock<std::shared_mutex> lock(state.logger_mutex);
      if (state.file_logger) {
        state.file_logger->append(line.data(), line.size());
        if (level >= LogLevel::ERROR) {
          state.file_logger->sync();
        }
        return;
      }
    }

    if (!delivered_to_sink &&
        (level == LogLevel::FATAL ||
         level >= stderrLogLevel_.load(std::memory_order_relaxed))) {
      std::lock_guard<std::mutex> lock(state.stderr_mutex);
      std::fwrite(line.data(), 1, line.size(), stderr);
      std::fflush(stderr);
    }
  } catch (...) {
    // Logging must never terminate callers or destructors.
  }
}

LogStream::LogStream(LogLevel level, const char *file, int line) : level_(level) {
  formatHeader(level, file, line);
}

LogStream::~LogStream() noexcept {
  try {
    buffer_ += '\n';
    AsyncLogger::submitFormattedLog(level_, buffer_);
  } catch (...) {
  }
}

void LogStream::formatHeader(LogLevel level, const char *file, int line) {
  auto now = std::chrono::system_clock::now();
  std::time_t timestamp = std::chrono::system_clock::to_time_t(now);
  auto ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()) %
      1000;

  std::tm local_time {};
#if defined(_WIN32)
  localtime_s(&local_time, &timestamp);
#else
  localtime_r(&timestamp, &local_time);
#endif

  std::ostringstream oss;
  oss << std::put_time(&local_time, "%Y-%m-%d %H:%M:%S");
  oss << '.' << std::setfill('0') << std::setw(3) << ms.count();

  const char *levelStr[] = {"DEBUG", "INFO ", "WARN ", "ERROR", "FATAL"};

  const char *basename = strrchr(file, '/');
  if (basename) {
    basename++;
  } else {
    basename = file;
  }

  buffer_ = "[" + oss.str() + "] [" + levelStr[static_cast<int>(level)] + "] [" +
            basename + ":" + std::to_string(line) + "] ";
}

LogStream &LogStream::operator<<(const char *str) {
  if (str) {
    buffer_ += str;
  }
  return *this;
}

LogStream &LogStream::operator<<(const std::string &str) {
  buffer_ += str;
  return *this;
}

LogStream &LogStream::operator<<(int val) {
  buffer_ += std::to_string(val);
  return *this;
}

LogStream &LogStream::operator<<(long val) {
  buffer_ += std::to_string(val);
  return *this;
}

LogStream &LogStream::operator<<(long long val) {
  buffer_ += std::to_string(val);
  return *this;
}

LogStream &LogStream::operator<<(unsigned int val) {
  buffer_ += std::to_string(val);
  return *this;
}

LogStream &LogStream::operator<<(unsigned long val) {
  buffer_ += std::to_string(val);
  return *this;
}

LogStream &LogStream::operator<<(unsigned long long val) {
  buffer_ += std::to_string(val);
  return *this;
}

LogStream &LogStream::operator<<(float val) {
  buffer_ += std::to_string(val);
  return *this;
}

LogStream &LogStream::operator<<(double val) {
  buffer_ += std::to_string(val);
  return *this;
}

LogStream &LogStream::operator<<(bool val) {
  buffer_ += (val ? "true" : "false");
  return *this;
}

LogStream &LogStream::operator<<(char c) {
  buffer_ += c;
  return *this;
}

} // namespace base
} // namespace minkv
