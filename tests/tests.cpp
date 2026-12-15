#include "resilience/default_client.hpp"
#include "resilience/exponential_backoff_client.hpp"
#include "resilience/hedging_client.hpp"
#include "resilience/retry_client.hpp"
#include "resilience/round_robin_client.hpp"
#include "resilience/scripted_endpoint.hpp"
#include "resilience/weighted_round_robin_client.hpp"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

namespace {

using namespace std::chrono_literals;
using namespace resilience;
using Clock = std::chrono::steady_clock;

void require(bool condition, std::string_view message) {
    if (!condition) {
        throw std::runtime_error(std::string(message));
    }
}

template <typename Exception, typename Function>
void require_throws(Function function) {
    try {
        function();
    } catch (const Exception&) {
        return;
    }
    throw std::runtime_error("expected exception was not thrown");
}

const RequestFailed& require_failure(const Result& result, bool retryable = false) {
    const auto* failure = std::get_if<RequestFailed>(&result);
    require(failure != nullptr, "expected request failure");
    require(failure->retryable == retryable, "incorrect failure retryability");
    return *failure;
}

void require_error(const Result& result) {
    require_failure(result);
}

void require_http_error(const Result& result, int status, bool retryable = false) {
    const auto& failure = require_failure(result, retryable);
    const auto* error = std::get_if<HttpError>(&failure.cause);
    require(error && error->status == status, "failed HTTP status was not preserved");
}

void require_timeout(const Result& result, bool retryable = false) {
    const auto& failure = require_failure(result, retryable);
    require(std::holds_alternative<Timeout>(failure.cause), "timeout cause was not preserved");
}

void require_stopped(const Result& result) {
    const auto& failure = require_failure(result);
    require(std::holds_alternative<Stopped>(failure.cause), "expected generic terminal failure");
}

// Used only for sequential attempts; timestamps are read after execute joins them.
class RecordingEndpoint final : public IEndpoint {
public:
    explicit RecordingEndpoint(std::vector<Step> steps)
        : endpoint_(std::move(steps)) {}

    std::optional<Response> send(std::stop_token stop) override {
        starts_.push_back(Clock::now());
        return endpoint_.send(stop);
    }

    const std::vector<Clock::time_point>& starts() const {
        return starts_;
    }

private:
    ScriptedEndpoint endpoint_;
    std::vector<Clock::time_point> starts_;
};

class OrderedEndpoint final : public IEndpoint {
public:
    OrderedEndpoint(int id, std::vector<int>& order, std::vector<Step> steps)
        : id_(id), order_(order), endpoint_(std::move(steps)) {}

    std::optional<Response> send(std::stop_token stop) override {
        order_.push_back(id_);
        return endpoint_.send(stop);
    }

private:
    const int id_;
    std::vector<int>& order_;
    ScriptedEndpoint endpoint_;
};

void endpoint_preserves_responses() {
    ScriptedEndpoint endpoint({
        {0ms, {204, "success"}},
        {0ms, {404, "missing"}},
        {0ms, {503, "unavailable"}},
    });
    const auto success = endpoint.send({});
    const auto fast_error = endpoint.send({});
    const auto failure = endpoint.send({});
    require(success && success->status == 204 && success->body == "success",
            "2xx response was not preserved");
    require(fast_error && fast_error->status == 404 && fast_error->body == "missing",
            "4xx response was not preserved");
    require(failure && failure->status == 503 && failure->body == "unavailable",
            "5xx response was not preserved");
    require(endpoint.calls() == 3, "script did not advance");
}

void endpoint_delays_response() {
    ScriptedEndpoint endpoint({{10ms, {200, "delayed"}}});
    const auto start = Clock::now();
    const auto response = endpoint.send({});
    require(response && response->body == "delayed", "missing delayed response");
    require(Clock::now() - start >= 10ms, "endpoint responded before its delay");
}

void endpoint_cancels_hanging_call() {
    ScriptedEndpoint endpoint({{std::nullopt, {}}});
    std::promise<std::optional<Response>> promise;
    auto future = promise.get_future();
    std::jthread worker([&](std::stop_token stop) {
        promise.set_value(endpoint.send(stop));
    });
    worker.request_stop();
    require(future.wait_for(1s) == std::future_status::ready,
            "hanging endpoint did not honor cancellation");
    require(!future.get(), "cancelled endpoint returned a response");
    require(endpoint.calls() == 1, "cancellation consumed the wrong number of steps");
}

void endpoint_rejects_bad_scripts() {
    require_throws<std::invalid_argument>([] { ScriptedEndpoint endpoint({}); });
    require_throws<std::invalid_argument>([] {
        ScriptedEndpoint endpoint({{-1ms, {200, ""}}});
    });
    require_throws<std::invalid_argument>([] {
        ScriptedEndpoint endpoint({{0ms, {302, ""}}});
    });

    ScriptedEndpoint endpoint({{0ms, {200, ""}}});
    endpoint.send({});
    require_throws<std::out_of_range>([&] { endpoint.send({}); });
}

void default_returns_first_success() {
    ScriptedEndpoint endpoint({{0ms, {201, "payload"}}, {0ms, {500, "unused"}}});
    RetryOptions options;
    options.max_attempts = 5;

    DefaultClient client;
    const IClient& base = client;
    const auto result = base.execute(endpoint, options);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->status == 201 && response->body == "payload",
            "successful payload was not returned");
    require(endpoint.calls() == 1, "default strategy sent more than one request");
}

void timely_success_survives_slow_worker_cleanup() {
    class EndpointWithSlowCleanup final : public IEndpoint {
    public:
        std::optional<Response> send(std::stop_token) override {
            struct Cleanup {
                ~Cleanup() {
                    std::this_thread::sleep_for(150ms);
                }
            };
            // Thread-local destructors run after the worker publishes its result.
            thread_local Cleanup cleanup;
            return Response{200, "on time"};
        }
    } endpoint;

    RetryOptions options;
    options.max_attempts = 1;
    options.latency_budget = 100ms;
    options.subrequest_latency_budget = 100ms;

    const auto start = Clock::now();
    const auto result = RetryClient{}.execute(endpoint, options);
    require(Clock::now() - start >= options.latency_budget,
            "worker cleanup did not cross the total deadline");
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "on time",
            "timely success was discarded after worker cleanup");
}

void default_does_not_retry_errors() {
    for (const int status : {400, 500}) {
        ScriptedEndpoint endpoint({{0ms, {status, "error"}}, {0ms, {200, "unused"}}});
        RetryOptions options;
        options.max_attempts = 5;

        const auto result = DefaultClient{}.execute(endpoint, options);
        require_http_error(result, status);
        require(endpoint.calls() == 1, "default strategy retried an error");
        require(options.max_attempts == 5, "default strategy changed the caller's options");
    }
}

void default_enforces_total_deadline() {
    ScriptedEndpoint endpoint({{std::nullopt, {}}});
    RetryOptions options;
    options.max_attempts = 1;
    options.latency_budget = 30ms;
    options.subrequest_latency_budget = 1s;

    const auto start = Clock::now();
    const auto result = DefaultClient{}.execute(endpoint, options);
    const auto elapsed = Clock::now() - start;
    require_timeout(result);
    require(elapsed >= 30ms && elapsed < 1s, "total deadline was not enforced");
}

void default_cancels_slow_response() {
    ScriptedEndpoint endpoint({{5s, {200, "too late"}}});
    RetryOptions options;
    options.max_attempts = 1;
    options.subrequest_latency_budget = 10ms;

    const auto start = Clock::now();
    const auto result = DefaultClient{}.execute(endpoint, options);
    const auto elapsed = Clock::now() - start;
    require_timeout(result);
    require(elapsed >= 10ms && elapsed < 1s, "slow request was not cancelled promptly");
}

void default_honors_external_cancellation() {
    class SignallingEndpoint final : public IEndpoint {
    public:
        std::promise<void> started;
        ScriptedEndpoint endpoint{{{std::nullopt, {}}}};

        std::optional<Response> send(std::stop_token stop) override {
            started.set_value();
            return endpoint.send(stop);
        }
    } endpoint;
    auto started = endpoint.started.get_future();
    RetryOptions options;
    options.latency_budget = 5s;
    options.subrequest_latency_budget = 5s;
    std::promise<Result> promise;
    auto future = promise.get_future();
    std::jthread caller([&](std::stop_token stop) {
        promise.set_value(DefaultClient{}.execute(endpoint, options, stop));
    });
    require(started.wait_for(1s) == std::future_status::ready, "default request never started");
    caller.request_stop();
    require(future.wait_for(1s) == std::future_status::ready,
            "default request did not honor cancellation");
    require(std::holds_alternative<Cancelled>(future.get()), "expected cancellation");
    require(endpoint.endpoint.calls() == 1, "default request retried after cancellation");
}

void retries_recover_from_mixed_errors() {
    ScriptedEndpoint endpoint({
        {0ms, {503, "failure"}},
        {0ms, {429, "fast error"}},
        {0ms, {200, "recovered"}},
    });
    RetryOptions options;
    options.fast_errors = 2;
    options.failures = 2;

    const auto result = RetryClient{}.execute(endpoint, options);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "recovered", "retries did not recover");
    require(endpoint.calls() == 3, "error budgets were not counted independently");
}

void retries_stop_at_response_error_budgets() {
    for (const int status : {400, 500}) {
        ScriptedEndpoint endpoint({
            {0ms, {status, "first"}},
            {0ms, {status, "second"}},
            {0ms, {200, "unused"}},
        });
        RetryOptions options;
        options.fast_errors = 2;
        options.failures = 2;

        const auto result = RetryClient{}.execute(endpoint, options);
        require_http_error(result, status);
        require(endpoint.calls() == 2, "request sent after error budget exhaustion");
    }
}

void retries_recover_after_timeout() {
    ScriptedEndpoint endpoint({{std::nullopt, {}}, {0ms, {200, "recovered"}}});
    RetryOptions options;
    options.subrequest_latency_budget = 10ms;
    options.timeouts = 2;

    const auto start = Clock::now();
    const auto result = RetryClient{}.execute(endpoint, options);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "recovered", "timeout was not retried");
    require(endpoint.calls() == 2, "wrong number of attempts after timeout");
    require(Clock::now() - start >= 10ms, "subrequest timed out too early");
}

void retries_stop_at_timeout_budget() {
    ScriptedEndpoint endpoint({
        {std::nullopt, {}},
        {std::nullopt, {}},
        {0ms, {200, "unused"}},
    });
    RetryOptions options;
    options.subrequest_latency_budget = 10ms;
    options.timeouts = 2;

    const auto result = RetryClient{}.execute(endpoint, options);
    require_timeout(result);
    require(endpoint.calls() == 2, "timeout budget was exceeded");
}

void retries_stop_at_attempt_budget() {
    ScriptedEndpoint endpoint({
        {0ms, {400, "first"}},
        {0ms, {500, "second"}},
        {0ms, {200, "unused"}},
    });
    RetryOptions options;
    options.max_attempts = 2;

    const auto result = RetryClient{}.execute(endpoint, options);
    require_http_error(result, 500);
    require(endpoint.calls() == 2, "attempt limit did not include the first call");
}

void retries_share_total_deadline() {
    ScriptedEndpoint endpoint({
        {std::nullopt, {}},
        {std::nullopt, {}},
        {std::nullopt, {}},
        {std::nullopt, {}},
    });
    RetryOptions options;
    options.max_attempts = 4;
    options.timeouts = 4;
    options.latency_budget = 45ms;
    options.subrequest_latency_budget = 30ms;

    const auto start = Clock::now();
    const auto result = RetryClient{}.execute(endpoint, options);
    const auto elapsed = Clock::now() - start;
    require_timeout(result);
    require(endpoint.calls() >= 1 && endpoint.calls() <= 2,
            "new attempt started after the total deadline");
    require(elapsed >= 45ms && elapsed < 1s, "total deadline was reset between retries");
}

void retries_reject_zero_attempt_budget() {
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    RetryOptions options;
    options.max_attempts = 0;
    require_throws<std::invalid_argument>([&] { RetryClient{}.execute(endpoint, options); });
    require_throws<std::invalid_argument>([&] { DefaultClient{}.execute(endpoint, options); });
    require(endpoint.calls() == 0, "invalid attempt budget sent a request");
}

void zero_error_budgets_stop_on_first_error() {
    for (const int status : {400, 500}) {
        ScriptedEndpoint endpoint({{0ms, {status, "error"}}, {0ms, {200, "unused"}}});
        RetryOptions options;
        options.fast_errors = 0;
        options.failures = 0;

        require_http_error(RetryClient{}.execute(endpoint, options), status);
        require(endpoint.calls() == 1, "zero error budget allowed a retry");
    }

    ScriptedEndpoint endpoint({{std::nullopt, {}}, {0ms, {200, "unused"}}});
    RetryOptions options;
    options.timeouts = 0;
    options.subrequest_latency_budget = 10ms;
    require_timeout(RetryClient{}.execute(endpoint, options));
    require(endpoint.calls() == 1, "zero timeout budget allowed a retry");
}

void retries_reject_invalid_latencies() {
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    RetryOptions options;
    for (const auto invalid : {0ms, -1ms}) {
        options.latency_budget = invalid;
        require_throws<std::invalid_argument>([&] {
            RetryClient{}.execute(endpoint, options);
        });
        require_throws<std::invalid_argument>([&] {
            DefaultClient{}.execute(endpoint, options);
        });
    }

    options.latency_budget = 1s;
    for (const auto invalid : {0ms, -1ms}) {
        options.subrequest_latency_budget = invalid;
        require_throws<std::invalid_argument>([&] {
            RetryClient{}.execute(endpoint, options);
        });
        require_throws<std::invalid_argument>([&] {
            DefaultClient{}.execute(endpoint, options);
        });
    }
    require(endpoint.calls() == 0, "invalid options sent a request");
}

void retries_propagate_endpoint_exceptions() {
    ScriptedEndpoint endpoint({{0ms, {500, "retry"}}});
    require_throws<std::out_of_range>([&] {
        RetryClient{}.execute(endpoint, RetryOptions{});
    });
    require(endpoint.calls() == 2, "unexpected exception was retried");
}

void clients_honor_preexisting_cancellation() {
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    std::stop_source source;
    source.request_stop();
    RetryClient retry;
    ExponentialBackoffClient backoff;
    DefaultClient default_client;
    const IClient* clients[] = {&retry, &backoff, &default_client};
    for (const auto* client : clients) {
        const auto result = client->execute(endpoint, RetryOptions{}, source.get_token());
        const auto* cancelled = std::get_if<Cancelled>(&result);
        require(cancelled != nullptr, "pre-cancelled client started work");
    }
    require(endpoint.calls() == 0, "pre-cancelled client called the endpoint");
}

void backoff_grows_after_failures_and_timeouts() {
    RecordingEndpoint endpoint({
        {0ms, {503, "failure"}},
        {0ms, {429, "fast error"}},
        {std::nullopt, {}},
        {0ms, {500, "another failure"}},
        {0ms, {200, "recovered"}},
    });
    RetryOptions options;
    options.max_attempts = 5;
    options.latency_budget = 230ms;
    options.subrequest_latency_budget = 10ms;
    ExponentialBackoffClient client({20ms, 500ms});

    const auto result = client.execute(endpoint, options);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "recovered", "backoff did not recover");
    const auto& starts = endpoint.starts();
    require(starts.size() == 5, "wrong number of backoff attempts");
    require(starts[1] - starts[0] >= 20ms, "first backoff delay was skipped");
    require(starts[3] - starts[2] >= 50ms, "timeout did not advance backoff to 40ms");
    require(starts[4] - starts[3] >= 80ms, "backoff did not grow to 80ms");
    // Advancing the schedule on 4xx would exceed the 230ms total budget.
}

void backoff_caps_delays() {
    RecordingEndpoint endpoint({
        {0ms, {500, "failure"}},
        {0ms, {500, "failure"}},
        {0ms, {500, "failure"}},
        {0ms, {500, "failure"}},
        {0ms, {200, "recovered"}},
    });
    RetryOptions options;
    options.max_attempts = 5;
    options.failures = 5;
    options.latency_budget = 400ms;
    ExponentialBackoffClient client({40ms, 50ms});

    const auto result = client.execute(endpoint, options);
    require(std::holds_alternative<Response>(result), "capped retries exceeded total budget");
    const auto& starts = endpoint.starts();
    require(starts.size() == 5, "capped backoff did not reach success");
    require(starts[1] - starts[0] >= 40ms, "initial delay was skipped");
    for (std::size_t i = 2; i < starts.size(); ++i) {
        require(starts[i] - starts[i - 1] >= 50ms, "capped delay was skipped");
    }
    // Uncapped delays would total 600ms and could not succeed within 400ms.
}

void backoff_retries_fast_errors_immediately() {
    ScriptedEndpoint endpoint({{0ms, {429, "fast error"}}, {0ms, {200, "recovered"}}});
    ExponentialBackoffClient client({5s, 5s});

    const auto result = client.execute(endpoint, RetryOptions{});
    require(std::holds_alternative<Response>(result), "4xx incorrectly triggered backoff");
    require(endpoint.calls() == 2, "4xx was not retried");
}

void backoff_checks_budgets_before_waiting() {
    ExponentialBackoffClient client({5s, 5s});
    const RetryOptions cases[] = {
        {.max_attempts = 1, .latency_budget = 100ms, .subrequest_latency_budget = 10ms},
        {.failures = 1, .latency_budget = 100ms, .subrequest_latency_budget = 10ms},
        {.timeouts = 1, .latency_budget = 100ms, .subrequest_latency_budget = 10ms},
    };
    for (const auto& options : cases) {
        const Step first = options.timeouts == 1 ? Step{std::nullopt, {}}
                                                : Step{0ms, {500, "failure"}};
        ScriptedEndpoint endpoint({first, {0ms, {200, "unused"}}});
        const auto start = Clock::now();
        require_error(client.execute(endpoint, options));
        require(endpoint.calls() == 1, "exhausted budget allowed another attempt");
        require(Clock::now() - start < options.latency_budget,
                "client waited after its attempt or error budget was exhausted");
    }
}

void backoff_waits_within_total_deadline() {
    for (const auto delay : {1000ms, std::chrono::milliseconds::max()}) {
        ScriptedEndpoint endpoint({{0ms, {500, "failure"}}, {0ms, {200, "unused"}}});
        ExponentialBackoffClient client({delay, delay});
        RetryOptions options;
        options.latency_budget = 20ms;

        const auto start = Clock::now();
        const auto result = client.execute(endpoint, options);
        const auto elapsed = Clock::now() - start;
        require_stopped(result);
        require(endpoint.calls() == 1, "backoff sent a request after the total deadline");
        require(elapsed >= 20ms && elapsed < 1s, "backoff exceeded the total latency budget");
    }
}

void retry_delays_honor_external_cancellation() {
    class SignalledDelayClient final : public RetryClient {
    public:
        mutable std::promise<void> delaying;

    protected:
        std::chrono::milliseconds retry_delay(std::size_t) const override {
            delaying.set_value();
            return 5s;
        }
    } client;

    auto delaying = client.delaying.get_future();
    ScriptedEndpoint endpoint({{0ms, {500, "failure"}}, {0ms, {200, "unused"}}});
    RetryOptions options;
    options.latency_budget = 5s;
    std::promise<Result> promise;
    auto future = promise.get_future();
    std::jthread caller([&](std::stop_token stop) {
        promise.set_value(client.execute(endpoint, options, stop));
    });
    require(delaying.wait_for(1s) == std::future_status::ready, "retry delay was not reached");
    caller.request_stop();
    require(future.wait_for(1s) == std::future_status::ready,
            "retry delay did not honor cancellation");
    const auto result = future.get();
    const auto* cancelled = std::get_if<Cancelled>(&result);
    require(cancelled != nullptr, "retry cancellation reported wrong outcome");
    require(endpoint.calls() == 1, "cancelled retry delay sent another request");
}

void backoff_rejects_invalid_delays() {
    for (const auto options : {BackoffOptions{0ms, 10ms}, BackoffOptions{-1ms, 10ms},
                               BackoffOptions{10ms, 0ms}, BackoffOptions{20ms, 10ms}}) {
        require_throws<std::invalid_argument>([&] { ExponentialBackoffClient client(options); });
    }
}

void retry_step_distinguishes_retry_from_final_result() {
    ScriptedEndpoint failure({{0ms, {500, "failure"}}});
    ScriptedEndpoint fast_error({{0ms, {400, "fast error"}}});
    ScriptedEndpoint success({{0ms, {200, "recovered"}}});
    const RetryOptions options;
    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;

    const auto slow_step = execute_attempt(failure, remaining, deadline);
    require_http_error(slow_step, 500, true);
    const auto fast_step = execute_attempt(fast_error, remaining, deadline);
    require_http_error(fast_step, 400, true);
    const auto result = execute_attempt(success, remaining, deadline);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "recovered", "step did not return final success");
    require(remaining.max_attempts == 0,
            "attempts were not shared across calls");
    require(remaining.failures == 2 && remaining.fast_errors == 2 && remaining.timeouts == 3,
            "matching error counters were not consumed independently");
    require(remaining.latency_budget == options.latency_budget &&
                remaining.subrequest_latency_budget == options.subrequest_latency_budget,
            "attempt consumed a timing limit");
    require(options.max_attempts == 3 && options.failures == 3,
            "step mutated the request configuration");
}

void retry_step_classifies_failures_and_retryability() {
    for (const int status : {429, 503, 0}) {
        for (const std::size_t limit : {0, 1, 2}) {
            const Step step = status == 0 ? Step{std::nullopt, {}}
                                          : Step{0ms, {status, "error"}};
            ScriptedEndpoint endpoint({step});
            RetryOptions remaining;
            remaining.subrequest_latency_budget = 5ms;
            auto& error_budget = status == 0 ? remaining.timeouts
                                : status < 500 ? remaining.fast_errors : remaining.failures;
            error_budget = limit;
            const auto deadline = make_request_deadline(remaining);

            const auto result = execute_attempt(endpoint, remaining, deadline);
            if (status == 0) {
                require_timeout(result, limit > 1);
            } else {
                require_http_error(result, status, limit > 1);
            }
            require(error_budget == (limit > 0 ? limit - 1 : 0),
                    "matching failure budget was not consumed");
            require(remaining.max_attempts == 2, "failure consumed the wrong attempt count");
            require(endpoint.calls() == 1, "one attempt sent multiple requests");
        }

        ScriptedEndpoint endpoint({status == 0 ? Step{std::nullopt, {}}
                                               : Step{0ms, {status, "last"}}});
        RetryOptions remaining;
        remaining.max_attempts = 1;
        remaining.subrequest_latency_budget = 5ms;
        const auto result = execute_attempt(endpoint, remaining, make_request_deadline(remaining));
        if (status == 0) {
            require_timeout(result);
        } else {
            require_http_error(result, status);
        }
    }
}

void final_failure_preserves_cause_after_worker_cleanup() {
    class EndpointWithSlowCleanup final : public IEndpoint {
    public:
        explicit EndpointWithSlowCleanup(Step step) : endpoint_({std::move(step)}) {}

        std::optional<Response> send(std::stop_token stop) override {
            struct Cleanup {
                ~Cleanup() { std::this_thread::sleep_for(150ms); }
            };
            thread_local Cleanup cleanup;
            return endpoint_.send(stop);
        }

    private:
        ScriptedEndpoint endpoint_;
    };

    for (const int status : {429, 503, 0}) {
        EndpointWithSlowCleanup endpoint(status == 0 ? Step{std::nullopt, {}}
                                                     : Step{0ms, {status, "on time"}});
        RetryOptions remaining;
        remaining.latency_budget = 100ms;
        remaining.subrequest_latency_budget = 20ms;
        const auto deadline = make_request_deadline(remaining);

        const auto result = execute_attempt(endpoint, remaining, deadline);
        require(Clock::now() >= deadline, "worker cleanup did not cross the total deadline");
        if (status == 0) {
            require_timeout(result);
            require(remaining.timeouts == 2, "final timeout did not consume its error budget");
        } else {
            require_http_error(result, status);
            require((status < 500 ? remaining.fast_errors : remaining.failures) == 2,
                    "final HTTP failure did not consume its error budget");
        }
        require(remaining.max_attempts == 2, "cleanup triggered another attempt");
    }
}

void retry_step_checks_deadline_and_cancellation_before_sending() {
    require_stopped(Result{RequestFailed{}});
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    RetryOptions options;
    options.latency_budget = 5ms;
    RetryOptions remaining = options;
    const auto expired_deadline = make_request_deadline(options);
    std::this_thread::sleep_until(expired_deadline);
    const auto expired_step =
        execute_attempt(endpoint, remaining, expired_deadline);
    require_stopped(expired_step);
    require(remaining.max_attempts == options.max_attempts,
            "expired step consumed an attempt");

    remaining.max_attempts = 0;
    const auto exhausted_step = execute_attempt(endpoint, remaining, make_request_deadline(options));
    require_stopped(exhausted_step);

    const auto deadline = make_request_deadline(options);
    std::stop_source source;
    source.request_stop();
    const auto cancelled_step =
        execute_attempt(endpoint, remaining, deadline, source.get_token());
    const auto* result = std::get_if<Cancelled>(&cancelled_step);
    require(result != nullptr, "step did not return preexisting cancellation");
    require(endpoint.calls() == 0, "expired or cancelled step sent a subrequest");
}

void public_clients_return_final_failures() {
    RetryClient retry;
    ExponentialBackoffClient backoff({1ms, 1ms});
    DefaultClient default_client;
    const IClient* clients[] = {&retry, &backoff, &default_client};
    RetryOptions options;
    options.max_attempts = 2;

    for (const auto* client : clients) {
        ScriptedEndpoint endpoint({{0ms, {503, "first"}}, {0ms, {503, "last"}}});
        require_http_error(client->execute(endpoint, options), 503);
    }

    RoundRobinClient round_robin;
    WeightedRoundRobinClient weighted(2);
    HedgingClient hedging({0ms});
    const IMultiClient* multi_clients[] = {&round_robin, &weighted, &hedging};
    for (const auto* client : multi_clients) {
        ScriptedEndpoint first({{0ms, {429, "first"}}});
        ScriptedEndpoint second({{0ms, {503, "last"}}});
        const auto result = client->execute({&first, &second}, options);
        if (client == &hedging) {
            require_stopped(result);
        } else {
            require_http_error(result, 503);
        }
    }
}

void mutable_retry_options_copy_is_independent() {
    RetryOptions options;
    options.max_attempts = 1;
    options.subrequest_latency_budget = 10ms;
    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;

    // Changing the caller's options must not change this request's timeout.
    options.subrequest_latency_budget = 5s;
    ScriptedEndpoint endpoint({{5s, {200, "too late"}}});
    const auto start = Clock::now();
    const auto step = execute_attempt(endpoint, remaining, deadline);
    const auto elapsed = Clock::now() - start;
    require_timeout(step);
    require(elapsed >= 10ms && elapsed < 500ms,
            "caller configuration changes affected the active request");
}

void round_robin_rotates_each_attempt_and_wraps() {
    std::vector<int> order;
    OrderedEndpoint first(0, order, {{0ms, {500, "failure"}}, {0ms, {400, "fast error"}}});
    OrderedEndpoint second(1, order, {{std::nullopt, {}}, {0ms, {201, "recovered"}}});
    const std::vector<IEndpoint*> endpoints{&first, &second};
    RoundRobinClient round_robin;
    const IMultiClient& client = round_robin;
    RetryOptions options;
    options.max_attempts = 4;
    options.subrequest_latency_budget = 10ms;

    const auto result = client.execute(endpoints, options);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->status == 201 && response->body == "recovered",
            "round-robin did not recover from mixed errors");
    require(order == std::vector<int>({0, 1, 0, 1}), "subrequests did not rotate in order");
}

void round_robin_shares_attempt_limit() {
    std::vector<int> order;
    OrderedEndpoint first(0, order, {{0ms, {500, "first"}}, {0ms, {500, "last"}}});
    OrderedEndpoint second(1, order, {{0ms, {500, "second"}}, {0ms, {200, "unused"}}});
    RetryOptions options;
    options.failures = 10;

    const auto result = RoundRobinClient{}.execute({&first, &second}, options);
    require_error(result);
    require(order == std::vector<int>({0, 1, 0}), "attempt limit restarted on another replica");
}

void round_robin_shares_error_budgets() {
    const Step cases[] = {
        {0ms, {400, "fast error"}},
        {0ms, {500, "failure"}},
        {std::nullopt, {}},
    };
    for (const auto& step : cases) {
        std::vector<int> order;
        OrderedEndpoint first(0, order, {step, {0ms, {200, "unused"}}});
        OrderedEndpoint second(1, order, {step, {0ms, {200, "unused"}}});
        RetryOptions options;
        options.max_attempts = 5;
        options.fast_errors = 2;
        options.failures = 2;
        options.timeouts = 2;
        options.subrequest_latency_budget = 10ms;

        require_error(RoundRobinClient{}.execute({&first, &second}, options));
        require(order == std::vector<int>({0, 1}), "error budget restarted on another replica");
    }
}

void round_robin_shares_total_deadline() {
    std::vector<int> order;
    OrderedEndpoint first(0, order, {{std::nullopt, {}}, {std::nullopt, {}}});
    OrderedEndpoint second(1, order, {{std::nullopt, {}}, {std::nullopt, {}}});
    RetryOptions options;
    options.max_attempts = 10;
    options.timeouts = 10;
    options.latency_budget = 45ms;
    options.subrequest_latency_budget = 30ms;

    const auto start = Clock::now();
    const auto result = RoundRobinClient{}.execute({&first, &second}, options);
    const auto elapsed = Clock::now() - start;
    require_error(result);
    require(order == std::vector<int>({0}) || order == std::vector<int>({0, 1}),
            "round-robin restarted the total deadline");
    require(elapsed >= 45ms && elapsed < 1s, "round-robin exceeded its total latency budget");
}

void round_robin_supports_single_replica() {
    std::vector<int> order;
    OrderedEndpoint endpoint(0, order, {{0ms, {500, "failure"}}, {0ms, {200, "recovered"}}});
    const auto result = RoundRobinClient{}.execute({&endpoint}, RetryOptions{});
    require(std::holds_alternative<Response>(result), "single-replica round-robin did not retry");
    require(order == std::vector<int>({0, 0}), "single-replica rotation was incorrect");
}

void round_robin_rejects_empty_and_null_replicas() {
    RoundRobinClient client;
    const RetryOptions options;
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    require_throws<std::invalid_argument>([&] { client.execute({}, options); });
    require_throws<std::invalid_argument>([&] { client.execute({&endpoint, nullptr}, options); });
    require(endpoint.calls() == 0, "invalid replica list sent a subrequest");
}

void round_robin_honors_external_cancellation() {
    class SignallingEndpoint final : public IEndpoint {
    public:
        std::promise<void> started;
        ScriptedEndpoint endpoint{{{std::nullopt, {}}}};

        std::optional<Response> send(std::stop_token stop) override {
            started.set_value();
            return endpoint.send(stop);
        }
    } first;
    ScriptedEndpoint second({{0ms, {200, "unused"}}});
    const std::vector<IEndpoint*> endpoints{&first, &second};
    RoundRobinClient client;
    RetryOptions options;
    options.latency_budget = 5s;
    options.subrequest_latency_budget = 5s;

    std::stop_source source;
    source.request_stop();
    const auto pre_cancelled = client.execute(endpoints, options, source.get_token());
    require(std::holds_alternative<Cancelled>(pre_cancelled), "pre-cancelled call started work");
    require(first.endpoint.calls() == 0 && second.calls() == 0,
            "pre-cancelled round-robin sent a request");

    auto started = first.started.get_future();
    std::promise<Result> promise;
    auto future = promise.get_future();
    std::jthread caller([&](std::stop_token stop) {
        promise.set_value(client.execute(endpoints, options, stop));
    });
    require(started.wait_for(1s) == std::future_status::ready, "round-robin call never started");
    caller.request_stop();
    require(future.wait_for(1s) == std::future_status::ready,
            "round-robin did not honor cancellation");
    const auto result = future.get();
    require(std::holds_alternative<Cancelled>(result), "expected cancellation");
    require(first.endpoint.calls() == 1 && second.calls() == 0,
            "cancelled request advanced to another replica");
}

void hedging_returns_first_success_without_fanout() {
    ScriptedEndpoint first({{0ms, {201, "first"}}});
    ScriptedEndpoint second({{0ms, {200, "unused"}}});
    HedgingClient client({100ms});
    const IMultiClient& multi = client;
    const auto result = multi.execute({&first, &second}, RetryOptions{});
    const auto* response = std::get_if<Response>(&result);
    require(response && response->status == 201 && response->body == "first",
            "hedging did not preserve the first success");
    require(first.calls() == 1 && second.calls() == 0, "unnecessary hedge was launched");
}

void hedging_keeps_first_request_running() {
    ScriptedEndpoint first({{40ms, {200, "first"}}});
    ScriptedEndpoint second({{std::nullopt, {}}});
    RetryOptions options;
    options.subrequest_latency_budget = 1ms;
    HedgingClient client({10ms});
    const auto start = Clock::now();
    const auto result = client.execute({&first, &second}, options);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "first", "first request was cancelled at hedge time");
    require(first.calls() == 1 && second.calls() == 1, "hedge did not start exactly once");
    require(Clock::now() - start < 500ms, "losing hanging request was not cancelled");
}

void hedging_preserves_success_during_worker_cleanup() {
    class EndpointWithSlowCleanup final : public IEndpoint {
    public:
        std::optional<Response> send(std::stop_token) override {
            struct Cleanup {
                ~Cleanup() { std::this_thread::sleep_for(150ms); }
            };
            thread_local Cleanup cleanup;
            return Response{200, "on time"};
        }
    } first;
    ScriptedEndpoint second({{0ms, {200, "unused"}}});
    RetryOptions options;
    options.latency_budget = 100ms;
    HedgingClient client({5s});
    const auto result = client.execute({&first, &second}, options);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "on time",
            "deadline cancellation discarded an already accepted success");
    require(second.calls() == 0, "cleanup triggered an extra request");
}

void hedging_launches_all_remaining_replicas_concurrently() {
    struct Gate {
        std::mutex mutex;
        std::condition_variable_any wake;
        std::vector<Clock::time_point> starts;
    } gate;
    class GateEndpoint final : public IEndpoint {
    public:
        GateEndpoint(Gate& gate, std::string body) : gate_(gate), body_(std::move(body)) {}

        std::optional<Response> send(std::stop_token stop) override {
            std::unique_lock lock(gate_.mutex);
            gate_.starts.push_back(Clock::now());
            gate_.wake.notify_all();
            gate_.wake.wait(lock, stop, [&] { return gate_.starts.size() == 3; });
            if (stop.stop_requested()) {
                return std::nullopt;
            }
            return Response{200, body_};
        }

    private:
        Gate& gate_;
        const std::string body_;
    } second(gate, "B"), third(gate, "C"), fourth(gate, "D");
    ScriptedEndpoint first({{std::nullopt, {}}});
    HedgingClient client({10ms});
    const auto start = Clock::now();
    const auto result = client.execute({&first, &second, &third, &fourth}, RetryOptions{});
    const auto* response = std::get_if<Response>(&result);
    require(response && (response->body == "B" || response->body == "C" || response->body == "D"),
            "parallel replicas did not publish a valid winner");
    require(gate.starts.size() == 3, "remaining replicas were not all launched");
    for (const auto time : gate.starts) {
        require(time - start >= 10ms, "replica started before hedging delay");
    }
    require(first.calls() == 1, "first endpoint was retried");
}

void hedging_fans_out_immediately_after_early_error() {
    ScriptedEndpoint first({{0ms, {500, "failure"}}});
    ScriptedEndpoint second({{0ms, {400, "fast error"}}});
    ScriptedEndpoint third({{5ms, {200, "third"}}});
    RetryOptions options;
    options.max_attempts = 0;
    options.fast_errors = 0;
    options.failures = 0;
    options.timeouts = 0;
    options.subrequest_latency_budget = 0ms;
    HedgingClient client({5s});
    const auto result = client.execute({&first, &second, &third}, options);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "third", "early errors stopped hedging or delayed fanout");
    require(first.calls() == 1 && second.calls() == 1 && third.calls() == 1,
            "hedging did not call each replica exactly once");
}

void hedging_returns_when_all_replicas_fail() {
    ScriptedEndpoint first({{0ms, {400, "first"}}});
    ScriptedEndpoint second({{0ms, {503, "second"}}});
    HedgingClient client({5s});
    const auto start = Clock::now();
    const auto result = client.execute({&first, &second}, RetryOptions{});
    require_stopped(result);
    require(Clock::now() - start < 500ms, "all failed replicas waited until the deadline");
    require(first.calls() == 1 && second.calls() == 1, "failed replica was retried");
}

void hedging_enforces_one_overall_deadline() {
    for (const auto delay : {10ms, 5000ms}) {
        ScriptedEndpoint first({{std::nullopt, {}}});
        ScriptedEndpoint second({{std::nullopt, {}}});
        RetryOptions options;
        options.latency_budget = 50ms;
        HedgingClient client({delay});
        const auto start = Clock::now();
        const auto result = client.execute({&first, &second}, options);
        const auto elapsed = Clock::now() - start;
        require_stopped(result);
        require(elapsed >= 50ms && elapsed < 500ms, "replicas restarted the overall deadline");
        require(first.calls() == 1 && second.calls() <= 1, "hanging replica was retried");
        if (delay > options.latency_budget) {
            require(second.calls() == 0, "hedge launched after the overall deadline");
        }
    }
}

void hedging_honors_external_cancellation() {
    class SignallingEndpoint final : public IEndpoint {
    public:
        std::promise<void> started;
        ScriptedEndpoint endpoint{{{std::nullopt, {}}}};

        std::optional<Response> send(std::stop_token stop) override {
            started.set_value();
            return endpoint.send(stop);
        }
    } first;
    ScriptedEndpoint second({{0ms, {200, "unused"}}});
    HedgingClient client({5s});
    RetryOptions options;
    options.latency_budget = 5s;
    std::stop_source source;
    source.request_stop();
    require(std::holds_alternative<Cancelled>(
                client.execute({&first, &second}, options, source.get_token())),
            "pre-cancelled hedging started work");
    require(first.endpoint.calls() == 0 && second.calls() == 0,
            "pre-cancelled hedging sent a request");

    auto started = first.started.get_future();
    std::promise<Result> promise;
    auto future = promise.get_future();
    std::jthread caller([&](std::stop_token stop) {
        promise.set_value(client.execute({&first, &second}, options, stop));
    });
    require(started.wait_for(1s) == std::future_status::ready, "hedging never started");
    caller.request_stop();
    require(future.wait_for(1s) == std::future_status::ready, "hedging cancellation blocked");
    const auto result = future.get();
    require(std::holds_alternative<Cancelled>(result), "expected cancellation");
    require(first.endpoint.calls() == 1 && second.calls() == 0,
            "cancellation launched extra hedges");
}

void hedging_propagates_worker_exceptions() {
    class ThrowingEndpoint final : public IEndpoint {
    public:
        std::optional<Response> send(std::stop_token) override {
            throw std::runtime_error("unexpected endpoint error");
        }
    } failing;
    ScriptedEndpoint hanging({{std::nullopt, {}}});
    HedgingClient client({0ms});
    require_throws<std::runtime_error>([&] {
        client.execute({&hanging, &failing}, RetryOptions{});
    });
}

void hedging_rejects_invalid_configuration() {
    require_throws<std::invalid_argument>([] { HedgingClient client({-1ms}); });
    HedgingClient client;
    RetryOptions options;
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    require_throws<std::invalid_argument>([&] { client.execute({}, options); });
    require_throws<std::invalid_argument>([&] { client.execute({nullptr}, options); });
    require_throws<std::invalid_argument>([&] { client.execute({&endpoint, &endpoint}, options); });
    for (const auto invalid : {0ms, -1ms}) {
        options.latency_budget = invalid;
        require_throws<std::invalid_argument>([&] { client.execute({&endpoint}, options); });
    }
    require(endpoint.calls() == 0, "invalid hedging configuration sent a request");
}

struct ReplicaPattern {
    ReplicaPattern(int id, std::vector<Step> steps) : id(id), steps(std::move(steps)) {}

    const int id;
    const std::vector<Step> steps;
    std::atomic<std::size_t> calls{0};
};

class PatternEndpoint final : public IEndpoint {
public:
    explicit PatternEndpoint(ReplicaPattern& pattern) : pattern_(pattern) {}

    std::optional<Response> send(std::stop_token stop) override {
        const auto call = pattern_.calls.fetch_add(1);
        auto step = pattern_.steps[call % pattern_.steps.size()];
        step.response.body = std::to_string(pattern_.id);
        ScriptedEndpoint endpoint({std::move(step)});
        return endpoint.send(stop);
    }

private:
    ReplicaPattern& pattern_;
};

// Every logical request gets fresh endpoint objects, while replica positions and
// test patterns stay stable. The client must retain health without owning them.
Result run_weighted_request(const WeightedRoundRobinClient& client,
                            const std::vector<ReplicaPattern*>& patterns,
                            const RetryOptions& options) {
    std::vector<std::unique_ptr<PatternEndpoint>> transports;
    std::vector<IEndpoint*> endpoints;
    for (auto* pattern : patterns) {
        transports.push_back(std::make_unique<PatternEndpoint>(*pattern));
        endpoints.push_back(transports.back().get());
    }
    return client.execute(endpoints, options);
}

void weighted_round_robin_persists_equal_turns_across_requests() {
    ReplicaPattern first(0, {{0ms, {200, ""}}});
    ReplicaPattern second(1, {{0ms, {200, ""}}});
    ReplicaPattern third(2, {{0ms, {200, ""}}});
    WeightedRoundRobinClient client(3);
    RetryOptions options;
    options.max_attempts = 1;
    for (int i = 0; i < 9; ++i) {
        const auto result = run_weighted_request(client, {&first, &second, &third}, options);
        require(std::get<Response>(result).body == std::to_string(i % 3),
                "equal weights did not preserve rotation across logical requests");
    }
    require(first.calls == 3 && second.calls == 3 && third.calls == 3,
            "equal replicas did not receive equal traffic");
}

void weighted_round_robin_distributes_traffic_by_health() {
    ReplicaPattern first(0, {{0ms, {200, ""}}});
    ReplicaPattern second(1, {{0ms, {400, ""}}, {0ms, {200, ""}},
                              {0ms, {400, ""}}, {0ms, {200, ""}}});
    ReplicaPattern third(2, {{0ms, {500, ""}}, {0ms, {500, ""}},
                             {0ms, {500, ""}}, {0ms, {200, ""}}});
    WeightedRoundRobinClient client(3, {4, 0.05});
    RetryOptions options;
    options.max_attempts = 1;
    const std::vector<ReplicaPattern*> replicas{&first, &second, &third};
    for (int i = 0; i < 200; ++i) {
        run_weighted_request(client, replicas, options);
    }
    require(second.calls >= 4 && third.calls >= 4, "unreliable replicas were starved");
    const auto first_before = first.calls.load();
    const auto second_before = second.calls.load();
    const auto third_before = third.calls.load();
    // Once each four-attempt window is full, these periodic patterns keep their
    // success rates exactly 1, 1/2, and 1/4 even as the windows advance.
    for (int i = 0; i < 140; ++i) {
        run_weighted_request(client, replicas, options);
    }
    const auto a = first.calls.load() - first_before;
    const auto b = second.calls.load() - second_before;
    const auto c = third.calls.load() - third_before;
    require(a >= 79 && a <= 81 && b >= 39 && b <= 41 && c >= 19 && c <= 21,
            "stable health weights did not produce a 4:2:1 traffic ratio");
}

void weighted_round_robin_evicts_old_failures_and_recovers() {
    std::vector<Step> recovery(16, Step{0ms, {200, ""}});
    recovery.front().response.status = 500;
    ReplicaPattern first(0, std::move(recovery));
    ReplicaPattern second(1, {{0ms, {200, ""}}});
    WeightedRoundRobinClient client(2, {1, 0.25});
    RetryOptions options;
    options.max_attempts = 1;
    require_error(run_weighted_request(client, {&first, &second}, options));
    // The failed replica gets a probe, then its one-entry window forgets the
    // failure. After the reserved turn, it returns to equal-weight scheduling.
    for (const int expected : {1, 0, 1, 1, 1, 1, 0, 1, 0, 1}) {
        const auto result = run_weighted_request(client, {&first, &second}, options);
        require(std::get<Response>(result).body == std::to_string(expected),
                "old failure was not evicted or recovered weight did not take effect");
    }
}

void weighted_round_robin_reduces_failure_traffic_without_starvation() {
    for (const auto& step : {Step{0ms, {400, ""}}, Step{0ms, {500, ""}},
                             Step{std::nullopt, {}}}) {
        ReplicaPattern first(0, {step});
        ReplicaPattern second(1, {{0ms, {200, ""}}});
        WeightedRoundRobinClient client(2, {1, 0.25});
        RetryOptions options;
        options.max_attempts = 1;
        options.subrequest_latency_budget = 5ms;
        for (int i = 0; i < 10; ++i) {
            run_weighted_request(client, {&first, &second}, options);
        }
        require(first.calls == 3 && second.calls == 7,
                "4xx, 5xx, or timeout did not reduce traffic while preserving probes");
    }
}

void weighted_round_robin_handles_very_small_weights() {
    ReplicaPattern first(0, {{0ms, {500, ""}}});
    ReplicaPattern second(1, {{0ms, {500, ""}}});
    WeightedRoundRobinClient client(2, {1, 1e-308});
    RetryOptions options;
    options.max_attempts = 1;
    for (int i = 0; i < 20; ++i) {
        require_error(run_weighted_request(client, {&first, &second}, options));
    }
    require(first.calls == 10 && second.calls == 10,
            "large scheduling scores overflowed or broke equal-weight rotation");
}

void weighted_round_robin_shares_request_budgets() {
    const struct { std::size_t attempts; std::size_t failures; std::size_t expected; } cases[] = {
        {3, 10, 3}, {10, 2, 2},
    };
    for (const auto& test : cases) {
        ReplicaPattern first(0, {{0ms, {500, ""}}});
        ReplicaPattern second(1, {{0ms, {500, ""}}});
        WeightedRoundRobinClient client(2);
        RetryOptions options;
        options.max_attempts = test.attempts;
        options.failures = test.failures;
        require_error(run_weighted_request(client, {&first, &second}, options));
        require(first.calls + second.calls == test.expected,
                "weighted selection reset an attempt or error budget");
    }

    ReplicaPattern first(0, {{std::nullopt, {}}});
    ReplicaPattern second(1, {{std::nullopt, {}}});
    WeightedRoundRobinClient client(2);
    RetryOptions options;
    options.max_attempts = 10;
    options.timeouts = 10;
    options.latency_budget = 45ms;
    options.subrequest_latency_budget = 30ms;
    const auto start = Clock::now();
    require_error(run_weighted_request(client, {&first, &second}, options));
    const auto elapsed = Clock::now() - start;
    require(elapsed >= 45ms && elapsed < 1s, "weighted selection reset the total deadline");
    require(first.calls + second.calls <= 2, "request continued past its total deadline");
}

void weighted_round_robin_ignores_cancellation_for_health() {
    class SignallingEndpoint final : public IEndpoint {
    public:
        std::promise<void> started;
        ScriptedEndpoint endpoint{{{std::nullopt, {}}}};
        std::optional<Response> send(std::stop_token stop) override {
            started.set_value();
            return endpoint.send(stop);
        }
    } hanging;
    ScriptedEndpoint unused({{0ms, {200, "unused"}}});
    WeightedRoundRobinClient client(2, {1, 0.25});
    RetryOptions options;
    options.max_attempts = 1;
    options.latency_budget = 5s;
    options.subrequest_latency_budget = 5s;
    std::stop_source source;
    source.request_stop();
    require(std::holds_alternative<Cancelled>(
                client.execute({&hanging, &unused}, options, source.get_token())),
            "pre-cancelled weighted client started work");
    require(hanging.endpoint.calls() == 0 && unused.calls() == 0,
            "pre-cancelled weighted client sent a request");

    auto started = hanging.started.get_future();
    std::promise<Result> promise;
    auto future = promise.get_future();
    std::jthread caller([&](std::stop_token stop) {
        promise.set_value(client.execute({&hanging, &unused}, options, stop));
    });
    require(started.wait_for(1s) == std::future_status::ready, "weighted request never started");
    caller.request_stop();
    require(future.wait_for(1s) == std::future_status::ready, "weighted cancellation blocked");
    require(std::holds_alternative<Cancelled>(future.get()), "expected cancellation");

    ReplicaPattern first(0, {{0ms, {200, ""}}});
    ReplicaPattern second(1, {{0ms, {200, ""}}});
    for (const int expected : {1, 0, 1, 0}) {
        const auto result = run_weighted_request(client, {&first, &second}, options);
        require(std::get<Response>(result).body == std::to_string(expected),
                "cancellation penalized replica health or consumed a skipped turn");
    }
}

void weighted_round_robin_ignores_unexpected_exceptions_for_health() {
    class ThrowingEndpoint final : public IEndpoint {
        std::optional<Response> send(std::stop_token) override {
            throw std::runtime_error("unexpected endpoint error");
        }
    } failing;
    ScriptedEndpoint unused({{0ms, {200, "unused"}}});
    WeightedRoundRobinClient client(2, {1, 0.25});
    RetryOptions options;
    options.max_attempts = 1;
    require_throws<std::runtime_error>([&] { client.execute({&failing, &unused}, options); });
    ReplicaPattern first(0, {{0ms, {200, ""}}});
    ReplicaPattern second(1, {{0ms, {200, ""}}});
    for (const int expected : {1, 0, 1, 0}) {
        const auto result = run_weighted_request(client, {&first, &second}, options);
        require(std::get<Response>(result).body == std::to_string(expected),
                "unexpected exception was recorded as a server failure");
    }
}

void weighted_round_robin_allows_concurrent_requests() {
    struct Gate {
        std::mutex mutex;
        std::condition_variable_any wake;
        std::size_t entered = 0;
    } gate;
    class GateEndpoint final : public IEndpoint {
    public:
        GateEndpoint(Gate& gate, int id) : gate_(gate), id_(id) {}
        std::optional<Response> send(std::stop_token stop) override {
            std::unique_lock lock(gate_.mutex);
            ++gate_.entered;
            gate_.wake.notify_all();
            gate_.wake.wait(lock, stop, [&] { return gate_.entered == 2; });
            if (stop.stop_requested()) {
                return std::nullopt;
            }
            return Response{200, std::to_string(id_)};
        }
    private:
        Gate& gate_;
        const int id_;
    } a1(gate, 0), b1(gate, 1), a2(gate, 0), b2(gate, 1);

    WeightedRoundRobinClient client(2);
    RetryOptions options;
    options.max_attempts = 1;
    options.latency_budget = 500ms;
    options.subrequest_latency_budget = 500ms;
    std::promise<Result> p1, p2;
    auto f1 = p1.get_future();
    auto f2 = p2.get_future();
    std::jthread first([&] { p1.set_value(client.execute({&a1, &b1}, options)); });
    std::jthread second([&] { p2.set_value(client.execute({&a2, &b2}, options)); });
    require(f1.wait_for(1s) == std::future_status::ready &&
                f2.wait_for(1s) == std::future_status::ready, "concurrent weighted requests blocked");
    const auto r1 = f1.get();
    const auto r2 = f2.get();
    require(std::holds_alternative<Response>(r1) && std::holds_alternative<Response>(r2),
            "scheduler held its mutex during endpoint calls");
    require(std::get<Response>(r1).body != std::get<Response>(r2).body,
            "concurrent calls lost a scheduling update");
}

void weighted_round_robin_rejects_invalid_configuration() {
    require_throws<std::invalid_argument>([] { WeightedRoundRobinClient client(0); });
    require_throws<std::invalid_argument>([] { WeightedRoundRobinClient client(1, {0, 0.1}); });
    for (const double weight : {0.0, -0.1, 1.1, 1e-320,
                                std::numeric_limits<double>::quiet_NaN(),
                                std::numeric_limits<double>::infinity()}) {
        require_throws<std::invalid_argument>([&] { WeightedRoundRobinClient client(1, {1, weight}); });
    }
    WeightedRoundRobinClient client(2);
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    RetryOptions options;
    require_throws<std::invalid_argument>([&] { client.execute({}, options); });
    require_throws<std::invalid_argument>([&] { client.execute({&endpoint}, options); });
    require_throws<std::invalid_argument>([&] { client.execute({&endpoint, nullptr}, options); });
    require_throws<std::invalid_argument>([&] { client.execute({&endpoint, &endpoint}, options); });
    require(endpoint.calls() == 0, "invalid replica pool sent a request");
}

} // namespace

int main() {
    const struct {
        const char* name;
        void (*run)();
    } tests[] = {
        {"endpoint preserves responses", endpoint_preserves_responses},
        {"endpoint delays response", endpoint_delays_response},
        {"endpoint cancels hanging call", endpoint_cancels_hanging_call},
        {"endpoint rejects bad scripts", endpoint_rejects_bad_scripts},
        {"default returns first success", default_returns_first_success},
        {"timely success survives slow worker cleanup",
         timely_success_survives_slow_worker_cleanup},
        {"default does not retry errors", default_does_not_retry_errors},
        {"default enforces total deadline", default_enforces_total_deadline},
        {"default cancels slow response", default_cancels_slow_response},
        {"default honors external cancellation", default_honors_external_cancellation},
        {"retries recover from mixed errors", retries_recover_from_mixed_errors},
        {"retries stop at response error budgets", retries_stop_at_response_error_budgets},
        {"retries recover after timeout", retries_recover_after_timeout},
        {"retries stop at timeout budget", retries_stop_at_timeout_budget},
        {"retries stop at attempt budget", retries_stop_at_attempt_budget},
        {"retries share total deadline", retries_share_total_deadline},
        {"retries reject zero attempt budget", retries_reject_zero_attempt_budget},
        {"zero error budgets stop on first error", zero_error_budgets_stop_on_first_error},
        {"retries reject invalid latencies", retries_reject_invalid_latencies},
        {"retries propagate endpoint exceptions", retries_propagate_endpoint_exceptions},
        {"clients honor preexisting cancellation", clients_honor_preexisting_cancellation},
        {"backoff grows after failures and timeouts", backoff_grows_after_failures_and_timeouts},
        {"backoff caps delays", backoff_caps_delays},
        {"backoff retries fast errors immediately", backoff_retries_fast_errors_immediately},
        {"backoff checks budgets before waiting", backoff_checks_budgets_before_waiting},
        {"backoff waits within total deadline", backoff_waits_within_total_deadline},
        {"retry delays honor external cancellation", retry_delays_honor_external_cancellation},
        {"backoff rejects invalid delays", backoff_rejects_invalid_delays},
        {"retry step distinguishes retry from final result",
         retry_step_distinguishes_retry_from_final_result},
        {"retry step classifies failures and retryability",
         retry_step_classifies_failures_and_retryability},
        {"final failure preserves cause after worker cleanup",
         final_failure_preserves_cause_after_worker_cleanup},
        {"retry step checks deadline and cancellation before sending",
         retry_step_checks_deadline_and_cancellation_before_sending},
        {"public clients return final failures", public_clients_return_final_failures},
        {"mutable retry options copy is independent", mutable_retry_options_copy_is_independent},
        {"round-robin rotates each attempt and wraps", round_robin_rotates_each_attempt_and_wraps},
        {"round-robin shares attempt limit", round_robin_shares_attempt_limit},
        {"round-robin shares error budgets", round_robin_shares_error_budgets},
        {"round-robin shares total deadline", round_robin_shares_total_deadline},
        {"round-robin supports single replica", round_robin_supports_single_replica},
        {"round-robin rejects empty and null replicas", round_robin_rejects_empty_and_null_replicas},
        {"round-robin honors external cancellation", round_robin_honors_external_cancellation},
        {"hedging returns first success without fanout", hedging_returns_first_success_without_fanout},
        {"hedging keeps first request running", hedging_keeps_first_request_running},
        {"hedging preserves success during worker cleanup", hedging_preserves_success_during_worker_cleanup},
        {"hedging launches remaining replicas concurrently",
         hedging_launches_all_remaining_replicas_concurrently},
        {"hedging fans out immediately after early error", hedging_fans_out_immediately_after_early_error},
        {"hedging returns when all replicas fail", hedging_returns_when_all_replicas_fail},
        {"hedging enforces one overall deadline", hedging_enforces_one_overall_deadline},
        {"hedging honors external cancellation", hedging_honors_external_cancellation},
        {"hedging propagates worker exceptions", hedging_propagates_worker_exceptions},
        {"hedging rejects invalid configuration", hedging_rejects_invalid_configuration},
        {"weighted round-robin persists equal turns", weighted_round_robin_persists_equal_turns_across_requests},
        {"weighted round-robin distributes traffic by health", weighted_round_robin_distributes_traffic_by_health},
        {"weighted round-robin evicts old failures", weighted_round_robin_evicts_old_failures_and_recovers},
        {"weighted round-robin preserves probes", weighted_round_robin_reduces_failure_traffic_without_starvation},
        {"weighted round-robin handles small weights", weighted_round_robin_handles_very_small_weights},
        {"weighted round-robin shares budgets", weighted_round_robin_shares_request_budgets},
        {"weighted round-robin ignores cancellation for health", weighted_round_robin_ignores_cancellation_for_health},
        {"weighted round-robin ignores unexpected exceptions", weighted_round_robin_ignores_unexpected_exceptions_for_health},
        {"weighted round-robin allows concurrency", weighted_round_robin_allows_concurrent_requests},
        {"weighted round-robin rejects invalid configuration", weighted_round_robin_rejects_invalid_configuration},
    };

    int failures = 0;
    for (const auto& test : tests) {
        try {
            test.run();
            std::cout << "PASS " << test.name << '\n';
        } catch (const std::exception& error) {
            ++failures;
            std::cerr << "FAIL " << test.name << ": " << error.what() << '\n';
        }
    }
    return failures == 0 ? 0 : 1;
}
