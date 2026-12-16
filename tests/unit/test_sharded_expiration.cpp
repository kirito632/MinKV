#include <cassert>
#include <chrono>
#include <future>
#include <iostream>
#include <thread>

#include "../../src/core/sharded_cache.h"

using namespace minkv::db;

static void test_busy_shard_is_skipped() {
  using namespace std::chrono_literals;
  ShardedCache<std::string, std::string> cache(16, 1);
  std::promise<void> locked, release;
  auto resume = release.get_future();
  std::thread writer([&] {
    cache.update_in_place("busy", [&](const auto&) {
      locked.set_value();
      resume.wait();
      return std::string("ready");
    });
  });
  locked.get_future().wait();
  cache.startExpirationService(5s, 1);
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  while (!cache.getExpirationStats().total_checks &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
  }
  const auto stats = cache.getExpirationStats();
  release.set_value();
  writer.join();
  cache.stopExpirationService();
  assert(stats.total_skipped == 1 && stats.total_expired == 0);
  assert(cache.get("busy") == "ready");
}

int main() {
  test_busy_shard_is_skipped();
  std::cout << "Starting Sharded Expiration Regression Test..." << std::endl;

  ShardedCache<std::string, std::string> cache(128, 1);

  for (int i = 0; i < 25; ++i) {
    cache.put("expired_" + std::to_string(i), "value", 20);
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  cache.startExpirationService(std::chrono::milliseconds(10), 5);
  std::this_thread::sleep_for(std::chrono::milliseconds(40));
  cache.stopExpirationService();

  size_t remaining_after_background = cache.size();
  assert(remaining_after_background > 0);
  assert(remaining_after_background < 25);

  size_t removed_by_manual = cache.manualExpiration();
  assert(removed_by_manual == remaining_after_background);
  assert(cache.size() == 0);

  std::cout << "[Pass] Background expiration stayed bounded and manual cleanup removed "
               "the remainder"
            << std::endl;
  return 0;
}
