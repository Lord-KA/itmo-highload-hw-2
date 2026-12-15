#include "resilience/detail/attempt.hpp"

#include <condition_variable>
#include <exception>
#include <future>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>

namespace resilience::detail {
namespace {

struct Completion {
    std::optional<Response> response;
    Clock::time_point completed_at;
};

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

AttemptResult send_until(IEndpoint& endpoint, Clock::time_point deadline, std::stop_token stop) {
    if (stop.stop_requested()) {
        return AttemptFailure::cancelled;
    }
    if (Clock::now() >= deadline) {
        return AttemptFailure::timeout;
    }

    std::promise<Completion> promise;
    auto future = promise.get_future();
    // Every exit joins the worker, keeping its lifetime within this call.
    std::jthread worker(
        [&endpoint, deadline, stop, promise = std::move(promise)](
            std::stop_token worker_stop) mutable {
            try {
                if (stop.stop_requested() || worker_stop.stop_requested() ||
                    Clock::now() >= deadline) {
                    promise.set_value({std::nullopt, Clock::now()});
                    return;
                }
                auto response = endpoint.send(worker_stop);
                promise.set_value({std::move(response), Clock::now()});
            } catch (...) {
                promise.set_exception(std::current_exception());
            }
        });
    // Destroy the callback before the worker so it cannot reference a dead worker.
    std::stop_callback forward_stop(stop, [&worker] { worker.request_stop(); });

    if (future.wait_until(deadline) != std::future_status::ready) {
        worker.request_stop();
        return stop.stop_requested() ? AttemptFailure::cancelled : AttemptFailure::timeout;
    }

    auto completion = future.get();
    if (stop.stop_requested()) {
        return AttemptFailure::cancelled;
    }
    // The result may have arrived after the deadline before the caller resumed.
    if (completion.completed_at >= deadline) {
        return AttemptFailure::timeout;
    }
    if (!completion.response) {
        throw std::logic_error("endpoint cancelled without a stop request");
    }
    return std::move(*completion.response);
}

} // namespace resilience::detail
