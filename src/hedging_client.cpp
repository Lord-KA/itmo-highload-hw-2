#include "resilience/hedging_client.hpp"
#include "resilience/detail/attempt.hpp"

#include <algorithm>
#include <condition_variable>
#include <exception>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <unordered_set>
#include <utility>

namespace resilience {
namespace {

struct SharedState {
    std::mutex mutex;
    std::condition_variable_any wake;
    std::optional<Response> winner;
    std::optional<Response> last_response;
    std::exception_ptr exception;
    std::optional<detail::Clock::time_point> all_failed_at;
    std::size_t completed = 0;
    std::size_t errors = 0;
    std::size_t attempts = 0;
};

class Workers {
public:
    Workers(SharedState& state, RetryOptions options, detail::Clock::time_point deadline,
            std::size_t capacity)
        : state_(state), options_(options), deadline_(deadline), replicas_(capacity) {
        workers_.reserve(capacity);
    }

    ~Workers() {
        stop_and_join();
    }

    // The coordinator owns state_.mutex while launching workers.
    void start(IEndpoint& endpoint) {
        workers_.emplace_back([this, &endpoint](std::stop_token stop) {
            RetryOptions remaining = options_;
            remaining.max_attempts = 1;
            // Every branch may run until the common deadline. Retry counters
            // only classify its result; they never terminate the whole hedge.
            remaining.subrequest_latency_budget = options_.latency_budget;
            std::size_t attempts = 0;
            std::optional<Response> last_response;
            std::optional<Response> success;
            std::exception_ptr exception;
            bool failed = false;
            try {
                auto step = execute_attempt(endpoint, remaining, deadline_, attempts,
                                            last_response, stop);
                auto& result = std::get<Result>(step);
                if (auto* response = std::get_if<Response>(&result)) {
                    success = std::move(*response);
                } else if (auto* error = std::get_if<RetryError>(&result)) {
                    last_response = std::move(error->last_response);
                    failed = true;
                }
            } catch (...) {
                exception = std::current_exception();
            }

            {
                std::lock_guard lock(state_.mutex);
                ++state_.completed;
                state_.attempts += attempts;
                if (failed) {
                    ++state_.errors;
                    state_.last_response = std::move(last_response);
                    if (state_.errors == replicas_) {
                        state_.all_failed_at = detail::Clock::now();
                    }
                }
                // Publish a response and its readiness in one critical section.
                if (!state_.winner && !state_.exception) {
                    if (success) {
                        state_.winner = std::move(success);
                    } else if (exception) {
                        state_.exception = exception;
                    }
                }
            }
            state_.wake.notify_all();
        });
    }

    void stop_and_join() {
        for (auto& worker : workers_) {
            worker.request_stop();
        }
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

private:
    SharedState& state_;
    const RetryOptions options_;
    const detail::Clock::time_point deadline_;
    const std::size_t replicas_;
    std::vector<std::jthread> workers_;
};

} // namespace

HedgingClient::HedgingClient(HedgingOptions options) : options_(options) {
    if (options_.hedging_delay.count() < 0) {
        throw std::invalid_argument("hedging delay must be nonnegative");
    }
}

Result HedgingClient::execute(const std::vector<IEndpoint*>& endpoints,
                              const RetryOptions& options, std::stop_token stop) const {
    if (endpoints.empty()) {
        throw std::invalid_argument("at least one endpoint is required");
    }
    std::unordered_set<IEndpoint*> unique;
    for (auto* endpoint : endpoints) {
        if (endpoint == nullptr) {
            throw std::invalid_argument("endpoints must not contain null pointers");
        }
        if (!unique.insert(endpoint).second) {
            throw std::invalid_argument("hedging endpoints must be distinct");
        }
    }

    // Hedging uses only the total latency budget. Per-replica execution is one
    // attempt, with no global attempt or error-count limits.
    RetryOptions branch_options = options;
    branch_options.max_attempts = 1;
    branch_options.subrequest_latency_budget = options.latency_budget;
    const auto started_at = detail::Clock::now();
    const auto deadline = make_request_deadline(branch_options);
    const auto hedge_at = std::min(deadline,
        detail::deadline_after(started_at, options_.hedging_delay));
    if (stop.stop_requested()) {
        return Cancelled{0};
    }

    SharedState state;
    Workers workers(state, branch_options, deadline, endpoints.size());
    // This lock is destroyed before workers on exceptional exits, so a worker
    // can always acquire the mutex to finish before it is joined.
    std::unique_lock lock(state.mutex);
    workers.start(*endpoints.front());
    state.wake.wait_until(lock, stop, hedge_at, [&] {
        return state.winner || state.exception || state.errors != 0;
    });

    if (!stop.stop_requested() && !state.winner && !state.exception &&
        detail::Clock::now() < deadline) {
        for (std::size_t i = 1; i < endpoints.size(); ++i) {
            if (stop.stop_requested() || detail::Clock::now() >= deadline) {
                break;
            }
            workers.start(*endpoints[i]);
        }
        state.wake.wait_until(lock, stop, deadline, [&] {
            return state.winner || state.exception || state.all_failed_at;
        });
    }

    lock.unlock();
    workers.stop_and_join();
    lock.lock();
    if (stop.stop_requested()) {
        return Cancelled{state.attempts};
    }
    if (state.winner) {
        return std::move(*state.winner);
    }
    if (state.exception) {
        std::rethrow_exception(state.exception);
    }
    if (state.all_failed_at && *state.all_failed_at < deadline) {
        return AllReplicasFailed{state.attempts, std::move(state.last_response)};
    }
    return RetryError{ExhaustedBudget::latency, state.attempts, std::move(state.last_response)};
}

} // namespace resilience
