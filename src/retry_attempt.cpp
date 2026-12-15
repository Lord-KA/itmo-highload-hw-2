#include "resilience/retry_attempt.hpp"
#include "resilience/detail/attempt.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace resilience {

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
                                std::size_t& attempts, std::optional<Response>& last_response,
                                std::stop_token stop) {
    const auto error = [&](ExhaustedBudget exhausted) -> RetryStepResult {
        return Result{RetryError{exhausted, attempts, std::move(last_response)}};
    };

    if (stop.stop_requested()) {
        return Result{Cancelled{attempts}};
    }
    const auto now = detail::Clock::now();
    if (now >= request_deadline) {
        return error(ExhaustedBudget::latency);
    }
    if (remaining.max_attempts == 0) {
        return error(ExhaustedBudget::attempts);
    }

    const auto deadline = std::min(
        request_deadline, detail::deadline_after(now, remaining.subrequest_latency_budget));
    --remaining.max_attempts;
    ++attempts;
    auto attempt = detail::send_until(endpoint, deadline, stop);
    if (auto* response = std::get_if<Response>(&attempt)) {
        last_response = std::move(*response);
    } else {
        last_response.reset();
        if (std::get<detail::AttemptFailure>(attempt) == detail::AttemptFailure::cancelled) {
            return Result{Cancelled{attempts}};
        }
    }
    // send_until accepted this response before cleanup. A later stop request
    // or deadline must not discard an already accepted successful response.
    if (last_response && last_response->status >= 200 && last_response->status < 300) {
        return Result{std::move(*last_response)};
    }
    if (stop.stop_requested()) {
        return Result{Cancelled{attempts}};
    }
    if (detail::Clock::now() >= request_deadline) {
        return error(ExhaustedBudget::latency);
    }

    bool needs_backoff = false;
    if (!last_response) {
        if (consume_error(remaining.timeouts)) {
            return error(ExhaustedBudget::timeouts);
        }
        needs_backoff = true;
    } else {
        const int status = last_response->status;
        if (status >= 400 && status < 500) {
            if (consume_error(remaining.fast_errors)) {
                return error(ExhaustedBudget::fast_errors);
            }
        } else if (status >= 500 && status < 600) {
            if (consume_error(remaining.failures)) {
                return error(ExhaustedBudget::failures);
            }
            needs_backoff = true;
        } else {
            throw std::invalid_argument("endpoint returned an unsupported status");
        }
    }

    if (remaining.max_attempts == 0) {
        return error(ExhaustedBudget::attempts);
    }
    return RetryAgain{needs_backoff};
}

} // namespace resilience
