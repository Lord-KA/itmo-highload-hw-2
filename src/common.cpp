#include "resilience/common.hpp"

#include <condition_variable>
#include <mutex>

namespace resilience::detail {
namespace {

} // namespace

Clock::time_point deadline_after(Clock::time_point now, std::chrono::milliseconds delay) {
    const auto remaining =
        std::chrono::duration_cast<std::chrono::milliseconds>(Clock::time_point::max() - now);
    if (delay >= remaining) {
        return Clock::time_point::max();
    }
    return now + delay;
}

void wait_until(Clock::time_point deadline, std::stop_token stop) {
    std::mutex mutex;
    std::unique_lock lock(mutex);
    std::condition_variable_any wake;
    wake.wait_until(lock, stop, deadline, [] { return false; });
}

} // namespace resilience::detail
