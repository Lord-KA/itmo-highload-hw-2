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

enum class AttemptFailure {
    timeout,
    cancelled,
};

using AttemptResult = std::variant<Response, AttemptFailure>;

struct Completion {
    std::optional<Response> response;
    detail::Clock::time_point completed_at;
};

// Runs one endpoint call and joins its worker before returning.
AttemptResult send_until(IEndpoint& endpoint, detail::Clock::time_point deadline,
                         std::stop_token stop) {
    if (stop.stop_requested()) {
        return AttemptFailure::cancelled;
    }
    if (detail::Clock::now() >= deadline) {
        return AttemptFailure::timeout;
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
        return stop.stop_requested() ? AttemptFailure::cancelled : AttemptFailure::timeout;
    }

    auto completion = future.get();
    if (stop.stop_requested()) {
        return AttemptFailure::cancelled;
    }
    if (completion.completed_at >= deadline) {
        return AttemptFailure::timeout;
    }
    if (!completion.response) {
        throw std::logic_error("endpoint cancelled without a stop request");
    }
    return std::move(*completion.response);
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

RetryStepResult execute_attempt(IEndpoint& endpoint, RetryOptions& remaining,
                                detail::Clock::time_point request_deadline,
                                std::stop_token stop) {
    if (stop.stop_requested()) {
        return Result{Cancelled{}};
    }
    const auto now = detail::Clock::now();
    if (now >= request_deadline) {
        return Result{RequestFailed{}};
    }
    if (remaining.max_attempts == 0) {
        return Result{RequestFailed{}};
    }

    const auto deadline = std::min(
        request_deadline, detail::deadline_after(now, remaining.subrequest_latency_budget));
    --remaining.max_attempts;
    std::optional<Response> response;
    auto attempt = send_until(endpoint, deadline, stop);
    if (auto* reply = std::get_if<Response>(&attempt)) {
        response = std::move(*reply);
    } else {
        if (std::get<AttemptFailure>(attempt) == AttemptFailure::cancelled) {
            return Result{Cancelled{}};
        }
    }
    // send_until accepted this response before cleanup. A later stop request
    // or deadline must not discard an already accepted successful response.
    if (response && response->status >= 200 && response->status < 300) {
        return Result{std::move(*response)};
    }
    if (stop.stop_requested()) {
        return Result{Cancelled{}};
    }
    if (detail::Clock::now() >= request_deadline) {
        return Result{RequestFailed{}};
    }

    bool needs_backoff = false;
    if (!response) {
        if (consume_error(remaining.timeouts)) {
            return Result{RequestFailed{}};
        }
        needs_backoff = true;
    } else {
        const int status = response->status;
        if (status >= 400 && status < 500) {
            if (consume_error(remaining.fast_errors)) {
                return Result{RequestFailed{}};
            }
        } else if (status >= 500 && status < 600) {
            if (consume_error(remaining.failures)) {
                return Result{RequestFailed{}};
            }
            needs_backoff = true;
        } else {
            throw std::invalid_argument("endpoint returned an unsupported status");
        }
    }

    if (remaining.max_attempts == 0) {
        return Result{RequestFailed{}};
    }
    return RetryAgain{needs_backoff};
}

} // namespace resilience
