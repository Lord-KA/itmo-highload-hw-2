#pragma once

#include "resilience/endpoint.hpp"

#include <chrono>
#include <cstddef>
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

struct HttpError {
    int status;
};
struct Timeout {};
struct Stopped {};
struct Cancelled {};

struct RequestFailed {
    std::variant<HttpError, Timeout, Stopped> cause = Stopped{};
    bool retryable = false;
};

// Response always means a successful 2xx outcome.
using Result = std::variant<Response, RequestFailed, Cancelled>;

// Validates initial options and starts one overall deadline per logical request.
std::chrono::steady_clock::time_point make_request_deadline(const RetryOptions& options);

// Pass a mutable options copy and share all state across sequential attempts.
// Consumes max_attempts and the matching error counter; timing fields stay fixed.
// Only RequestFailed with retryable == true permits another attempt.
Result execute_attempt(IEndpoint& endpoint, RetryOptions& remaining,
                       std::chrono::steady_clock::time_point request_deadline,
                       std::stop_token stop = {});

} // namespace resilience
