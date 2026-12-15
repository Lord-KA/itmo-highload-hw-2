#include "resilience/detail/attempt.hpp"
#include "resilience/exponential_backoff_client.hpp"
#include "resilience/hedging_client.hpp"
#include "resilience/retry_client.hpp"
#include "resilience/round_robin_client.hpp"
#include "resilience/scripted_endpoint.hpp"

#include <chrono>
#include <condition_variable>
#include <exception>
#include <future>
#include <iostream>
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

void require_error(const Result& result, ExhaustedBudget budget, std::size_t attempts) {
    const auto* error = std::get_if<RetryError>(&result);
    require(error != nullptr, "expected a retry error");
    require(error->budget == budget, "wrong exhausted budget");
    require(error->attempts == attempts, "wrong attempt count");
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
    options.max_attempts = 1;

    const auto result = RetryClient{}.execute(endpoint, options);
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
        options.max_attempts = 1;

        const auto result = RetryClient{}.execute(endpoint, options);
        require_error(result, ExhaustedBudget::attempts, 1);
        const auto& error = std::get<RetryError>(result);
        require(error.last_response && error.last_response->status == status &&
                    error.last_response->body == "error",
                "last error response was not preserved");
        require(endpoint.calls() == 1, "default strategy retried an error");
    }
}

void default_enforces_total_deadline() {
    ScriptedEndpoint endpoint({{std::nullopt, {}}});
    RetryOptions options;
    options.max_attempts = 1;
    options.latency_budget = 30ms;
    options.subrequest_latency_budget = 1s;

    const auto start = Clock::now();
    const auto result = RetryClient{}.execute(endpoint, options);
    const auto elapsed = Clock::now() - start;
    require_error(result, ExhaustedBudget::latency, 1);
    require(elapsed >= 30ms && elapsed < 1s, "total deadline was not enforced");
    require(!std::get<RetryError>(result).last_response,
            "hanging request unexpectedly produced a response");
}

void default_cancels_slow_response() {
    ScriptedEndpoint endpoint({{5s, {200, "too late"}}});
    RetryOptions options;
    options.max_attempts = 1;
    options.subrequest_latency_budget = 10ms;

    const auto start = Clock::now();
    const auto result = RetryClient{}.execute(endpoint, options);
    const auto elapsed = Clock::now() - start;
    require_error(result, ExhaustedBudget::attempts, 1);
    require(elapsed >= 10ms && elapsed < 1s, "slow request was not cancelled promptly");
    require(!std::get<RetryError>(result).last_response, "late response was accepted");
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
        const auto budget = status == 400 ? ExhaustedBudget::fast_errors
                                         : ExhaustedBudget::failures;
        require_error(result, budget, 2);
        require(endpoint.calls() == 2, "request sent after error budget exhaustion");
        const auto& error = std::get<RetryError>(result);
        require(error.last_response && error.last_response->body == "second",
                "wrong last error response");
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
    require_error(result, ExhaustedBudget::timeouts, 2);
    require(endpoint.calls() == 2, "timeout budget was exceeded");
    require(!std::get<RetryError>(result).last_response,
            "timeout retained a response");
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
    require_error(result, ExhaustedBudget::attempts, 2);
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
    const auto* error = std::get_if<RetryError>(&result);
    require(error && error->budget == ExhaustedBudget::latency,
            "retries did not share the total latency budget");
    require(endpoint.calls() >= 1 && endpoint.calls() <= 2,
            "new attempt started after the total deadline");
    require(elapsed >= 45ms && elapsed < 1s, "total deadline was reset between retries");
}

void retries_reject_zero_attempt_budget() {
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    RetryOptions options;
    options.max_attempts = 0;
    require_throws<std::invalid_argument>([&] { RetryClient{}.execute(endpoint, options); });
    require(endpoint.calls() == 0, "invalid attempt budget sent a request");
}

void zero_error_budgets_stop_on_first_error() {
    for (const int status : {400, 500}) {
        ScriptedEndpoint endpoint({{0ms, {status, "error"}}, {0ms, {200, "unused"}}});
        RetryOptions options;
        options.fast_errors = 0;
        options.failures = 0;

        const auto budget = status == 400 ? ExhaustedBudget::fast_errors
                                         : ExhaustedBudget::failures;
        require_error(RetryClient{}.execute(endpoint, options), budget, 1);
        require(endpoint.calls() == 1, "zero error budget allowed a retry");
    }

    ScriptedEndpoint endpoint({{std::nullopt, {}}, {0ms, {200, "unused"}}});
    RetryOptions options;
    options.timeouts = 0;
    options.subrequest_latency_budget = 10ms;
    require_error(RetryClient{}.execute(endpoint, options), ExhaustedBudget::timeouts, 1);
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
    }

    options.latency_budget = 1s;
    for (const auto invalid : {0ms, -1ms}) {
        options.subrequest_latency_budget = invalid;
        require_throws<std::invalid_argument>([&] {
            RetryClient{}.execute(endpoint, options);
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

void shared_attempt_skips_expired_and_cancelled_calls() {
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    const auto expired = detail::send_until(endpoint, Clock::now() - 1ms);
    require(std::get<detail::AttemptFailure>(expired) == detail::AttemptFailure::timeout,
            "expired attempt did not return timeout");

    std::stop_source source;
    source.request_stop();
    const auto cancelled = detail::send_until(endpoint, Clock::now() + 1s, source.get_token());
    require(std::get<detail::AttemptFailure>(cancelled) == detail::AttemptFailure::cancelled,
            "pre-cancelled attempt did not return cancellation");
    require(endpoint.calls() == 0, "expired or cancelled attempt called the endpoint");
}

void shared_attempt_forwards_external_cancellation() {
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
    std::promise<detail::AttemptResult> promise;
    auto future = promise.get_future();
    std::jthread caller([&](std::stop_token stop) {
        promise.set_value(detail::send_until(endpoint, Clock::now() + 5s, stop));
    });
    require(started.wait_for(1s) == std::future_status::ready, "attempt never started");
    caller.request_stop();
    require(future.wait_for(1s) == std::future_status::ready,
            "external cancellation did not interrupt the attempt");
    require(std::get<detail::AttemptFailure>(future.get()) == detail::AttemptFailure::cancelled,
            "external cancellation was reported as timeout");
    require(endpoint.endpoint.calls() == 1, "cancellation triggered another attempt");
}

void clients_honor_preexisting_cancellation() {
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    std::stop_source source;
    source.request_stop();
    RetryClient retry;
    ExponentialBackoffClient backoff;
    const IClient* clients[] = {&retry, &backoff};
    for (const auto* client : clients) {
        const auto result = client->execute(endpoint, RetryOptions{}, source.get_token());
        const auto* cancelled = std::get_if<Cancelled>(&result);
        require(cancelled && cancelled->attempts == 0, "pre-cancelled client started work");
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
    for (const auto budget : {ExhaustedBudget::attempts, ExhaustedBudget::failures,
                              ExhaustedBudget::timeouts}) {
        const Step first = budget == ExhaustedBudget::timeouts
                               ? Step{std::nullopt, {}}
                               : Step{0ms, {500, "failure"}};
        ScriptedEndpoint endpoint({first, {0ms, {200, "unused"}}});
        RetryOptions options;
        options.latency_budget = 100ms;
        options.subrequest_latency_budget = 10ms;
        if (budget == ExhaustedBudget::attempts) {
            options.max_attempts = 1;
        } else if (budget == ExhaustedBudget::failures) {
            options.failures = 1;
        } else {
            options.timeouts = 1;
        }

        require_error(client.execute(endpoint, options), budget, 1);
        require(endpoint.calls() == 1, "exhausted budget allowed another attempt");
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
        require_error(result, ExhaustedBudget::latency, 1);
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
    require(cancelled && cancelled->attempts == 1, "retry cancellation reported wrong outcome");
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
    std::size_t attempts = 0;
    std::optional<Response> last_response;

    const auto slow_step = execute_attempt(failure, remaining, deadline, attempts, last_response);
    require(std::get<RetryAgain>(slow_step).needs_backoff, "5xx did not permit backoff");
    const auto fast_step = execute_attempt(fast_error, remaining, deadline, attempts, last_response);
    require(!std::get<RetryAgain>(fast_step).needs_backoff, "4xx incorrectly requested backoff");
    const auto final_step = execute_attempt(success, remaining, deadline, attempts, last_response);
    const auto& result = std::get<Result>(final_step);
    const auto* response = std::get_if<Response>(&result);
    require(response && response->body == "recovered", "step did not return final success");
    require(attempts == 3 && remaining.max_attempts == 0,
            "attempts were not shared across calls");
    require(remaining.failures == 2 && remaining.fast_errors == 2 && remaining.timeouts == 3,
            "matching error counters were not consumed independently");
    require(remaining.latency_budget == options.latency_budget &&
                remaining.subrequest_latency_budget == options.subrequest_latency_budget,
            "attempt consumed a timing limit");
    require(options.max_attempts == 3 && options.failures == 3,
            "step mutated the request configuration");
}

void retry_step_checks_deadline_and_cancellation_before_sending() {
    ScriptedEndpoint endpoint({{0ms, {200, "unused"}}});
    RetryOptions options;
    options.latency_budget = 5ms;
    RetryOptions remaining = options;
    std::size_t attempts = 0;
    std::optional<Response> last_response;
    const auto expired_deadline = make_request_deadline(options);
    std::this_thread::sleep_until(expired_deadline);
    const auto expired_step =
        execute_attempt(endpoint, remaining, expired_deadline, attempts, last_response);
    require_error(std::get<Result>(expired_step), ExhaustedBudget::latency, 0);

    const auto deadline = make_request_deadline(options);
    std::stop_source source;
    source.request_stop();
    const auto cancelled_step =
        execute_attempt(endpoint, remaining, deadline, attempts, last_response, source.get_token());
    const auto* result = std::get_if<Cancelled>(&std::get<Result>(cancelled_step));
    require(result && result->attempts == 0, "step did not return preexisting cancellation");
    require(endpoint.calls() == 0, "expired or cancelled step sent a subrequest");
}

void mutable_retry_options_copy_is_independent() {
    RetryOptions options;
    options.max_attempts = 1;
    options.subrequest_latency_budget = 10ms;
    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;
    std::size_t attempts = 0;
    std::optional<Response> last_response;

    // Changing the caller's options must not change this request's timeout.
    options.subrequest_latency_budget = 5s;
    ScriptedEndpoint endpoint({{5s, {200, "too late"}}});
    const auto start = Clock::now();
    const auto step = execute_attempt(endpoint, remaining, deadline, attempts, last_response);
    const auto elapsed = Clock::now() - start;
    require_error(std::get<Result>(step), ExhaustedBudget::attempts, 1);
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
    require_error(result, ExhaustedBudget::attempts, 3);
    require(order == std::vector<int>({0, 1, 0}), "attempt limit restarted on another replica");
    const auto& error = std::get<RetryError>(result);
    require(error.last_response && error.last_response->body == "last",
            "last replica response was not preserved");
}

void round_robin_shares_error_budgets() {
    for (const auto exhausted : {ExhaustedBudget::fast_errors, ExhaustedBudget::failures,
                                 ExhaustedBudget::timeouts}) {
        const Step step = exhausted == ExhaustedBudget::timeouts
                              ? Step{std::nullopt, {}}
                              : Step{0ms, {exhausted == ExhaustedBudget::fast_errors ? 400 : 500,
                                           "error"}};
        std::vector<int> order;
        OrderedEndpoint first(0, order, {step, {0ms, {200, "unused"}}});
        OrderedEndpoint second(1, order, {step, {0ms, {200, "unused"}}});
        RetryOptions options;
        options.max_attempts = 5;
        options.fast_errors = 2;
        options.failures = 2;
        options.timeouts = 2;
        options.subrequest_latency_budget = 10ms;

        const auto result = RoundRobinClient{}.execute({&first, &second}, options);
        require_error(result, exhausted, 2);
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
    require_error(result, ExhaustedBudget::latency, order.size());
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
    require(std::get<Cancelled>(pre_cancelled).attempts == 0, "pre-cancelled call started work");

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
    require(std::get<Cancelled>(result).attempts == 1, "cancellation reported wrong attempt count");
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
    const auto* error = std::get_if<AllReplicasFailed>(&result);
    require(error && error->attempts == 2 && error->last_response,
            "all failed replicas were not reported separately from timeout");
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
        const auto* error = std::get_if<RetryError>(&result);
        require(error && error->budget == ExhaustedBudget::latency,
                "hanging replicas did not report latency exhaustion");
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
    require(std::get<Cancelled>(client.execute({&first, &second}, options, source.get_token()))
                .attempts == 0, "pre-cancelled hedging started work");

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
    require(std::get<Cancelled>(result).attempts == 1, "wrong cancelled attempt count");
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
        {"shared attempt skips expired and cancelled calls",
         shared_attempt_skips_expired_and_cancelled_calls},
        {"shared attempt forwards external cancellation",
         shared_attempt_forwards_external_cancellation},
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
        {"retry step checks deadline and cancellation before sending",
         retry_step_checks_deadline_and_cancellation_before_sending},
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
