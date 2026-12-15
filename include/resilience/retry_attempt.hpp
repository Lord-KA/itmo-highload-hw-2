#pragma once

#include "resilience/endpoint.hpp"

#include <chrono>
#include <cstddef>
#include <optional>
#include <stop_token>
#include <variant>

namespace resilience {

struct RetryOptions {
    // Must be positive and includes the initial attempt. Set to 1 for default.
    std::size_t max_attempts = 3;

    // Stop when the corresponding error count reaches its limit.
    // A zero limit stops on the first error of that kind as well.
    std::size_t fast_errors = 3;
    std::size_t failures = 3;
    std::size_t timeouts = 3;

    // Both latency budgets must be positive.
    std::chrono::milliseconds latency_budget{1000};
    std::chrono::milliseconds subrequest_latency_budget{100};
};

enum class ExhaustedBudget {
    attempts,
    fast_errors,
    failures,
    timeouts,
    latency,
};

struct RetryError {
    ExhaustedBudget budget;
    std::size_t attempts;
    // Response from the last attempt; absent if it timed out or none ran.
    std::optional<Response> last_response;
};

struct Cancelled {
    std::size_t attempts;
};

struct AllReplicasFailed {
    std::size_t attempts;
    std::optional<Response> last_response;
};

using Result = std::variant<Response, RetryError, Cancelled, AllReplicasFailed>;

struct RetryAgain {
    bool needs_backoff;
};

// Either a final result or permission for the strategy to make another attempt.
using RetryStepResult = std::variant<Result, RetryAgain>;

// Validates initial options and starts one overall deadline per logical request.
std::chrono::steady_clock::time_point make_request_deadline(const RetryOptions& options);

// Pass a mutable options copy and share all state across sequential attempts.
// Consumes max_attempts and the matching error counter; timing fields stay fixed.
// Stop on Result; only RetryAgain permits another attempt.
RetryStepResult execute_attempt(IEndpoint& endpoint, RetryOptions& remaining,
                                std::chrono::steady_clock::time_point request_deadline,
                                std::size_t& attempts, std::optional<Response>& last_response,
                                std::stop_token stop = {});

} // namespace resilience
