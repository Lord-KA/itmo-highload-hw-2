#include "resilience/retry_attempt.hpp"
#include "resilience/common.hpp"

#include <algorithm>
#include <condition_variable>
#include <exception>
#include <future>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>
#include <variant>

namespace resilience {

namespace {

struct Completion {
    std::optional<Response> response;
    detail::Clock::time_point completed_at;
};

// Runs one endpoint call and joins its worker before returning.
Result send_until(IEndpoint& endpoint, detail::Clock::time_point deadline,
                  std::stop_token stop) {
    if (stop.stop_requested()) {
        return Cancelled{};
    }
    if (detail::Clock::now() >= deadline) {
        return RequestFailed{Timeout{}};
    }

    std::promise<Completion> promise;
    auto future = promise.get_future();
    std::jthread worker(
        [&endpoint, deadline, stop, promise = std::move(promise)](
            std::stop_token worker_stop) mutable {
            try {
                if (stop.stop_requested() || worker_stop.stop_requested() ||
                    detail::Clock::now() >= deadline) {
                    promise.set_value({std::nullopt, detail::Clock::now()});
                    return;
                }
                auto response = endpoint.send(worker_stop);
                promise.set_value({std::move(response), detail::Clock::now()});
            } catch (...) {
                promise.set_exception(std::current_exception());
            }
        });
    std::stop_callback forward_stop(stop, [&worker] { worker.request_stop(); });

    if (future.wait_until(deadline) != std::future_status::ready) {
        worker.request_stop();
        if (stop.stop_requested()) {
            return Cancelled{};
        }
        return RequestFailed{Timeout{}};
    }

    auto completion = future.get();
    if (stop.stop_requested()) {
        return Cancelled{};
    }
    if (completion.completed_at >= deadline) {
        return RequestFailed{Timeout{}};
    }
    if (!completion.response) {
        throw std::logic_error("endpoint cancelled without a stop request");
    }
    const int status = completion.response->status;
    if (status >= 200 && status < 300) {
        return std::move(*completion.response);
    }
    if (status >= 400 && status < 600) {
        return RequestFailed{HttpError{status}};
    }
    throw std::invalid_argument("endpoint returned an unsupported status");
}

} // namespace

detail::Clock::time_point make_request_deadline(const RetryOptions& options) {
    if (options.max_attempts == 0) {
        throw std::invalid_argument("max_attempts must be positive");
    }
    if (options.latency_budget.count() <= 0 ||
        options.subrequest_latency_budget.count() <= 0) {
        throw std::invalid_argument("latency budgets must be positive");
    }
    return detail::deadline_after(detail::Clock::now(), options.latency_budget);
}

namespace {

bool consume_error(std::size_t& remaining) {
    if (remaining > 0) {
        --remaining;
    }
    return remaining == 0;
}

} // namespace

Result execute_attempt(IEndpoint& endpoint, RetryOptions& remaining,
                       detail::Clock::time_point request_deadline,
                       std::stop_token stop) {
    if (stop.stop_requested()) {
        return Cancelled{};
    }
    const auto now = detail::Clock::now();
    if (now >= request_deadline) {
        return RequestFailed{Stopped{}, false};
    }
    if (remaining.max_attempts == 0) {
        return RequestFailed{Stopped{}, false};
    }
    if (remaining.latency_budget.count() <= 0 ||
        remaining.subrequest_latency_budget.count() <= 0) {
        throw std::invalid_argument("latency budgets must be positive");
    }

    const auto deadline = std::min(
        request_deadline, detail::deadline_after(now, remaining.subrequest_latency_budget));
    --remaining.max_attempts;
    auto result = send_until(endpoint, deadline, stop);
    // send_until accepted this response before cleanup. A later stop request
    // or deadline must not discard an already accepted successful response.
    if (!std::holds_alternative<RequestFailed>(result)) {
        return result;
    }
    if (stop.stop_requested()) {
        return Cancelled{};
    }

    auto& failure = std::get<RequestFailed>(result);
    bool exhausted = false;
    if (std::holds_alternative<Timeout>(failure.cause)) {
        exhausted = consume_error(remaining.timeouts);
    } else {
        const auto status = std::get<HttpError>(failure.cause).status;
        exhausted = consume_error(status < 500 ? remaining.fast_errors : remaining.failures);
    }
    failure.retryable = !exhausted && remaining.max_attempts > 0 &&
                        detail::Clock::now() < request_deadline;
    return result;
}

} // namespace resilience
