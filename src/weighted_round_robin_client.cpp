#include "resilience/weighted_round_robin_client.hpp"
#include "resilience/detail/attempt.hpp"

#include <algorithm>
#include <cmath>
#include <stdexcept>
#include <unordered_set>
#include <utility>

namespace resilience {
namespace {

class ObservedEndpoint final : public IEndpoint {
public:
    explicit ObservedEndpoint(IEndpoint& endpoint) : endpoint_(endpoint) {}

    std::optional<Response> send(std::stop_token stop) override {
        started_ = true;
        return endpoint_.send(stop);
    }

    // execute_attempt joins its worker before the caller reads this flag.
    bool started() const noexcept { return started_; }

private:
    IEndpoint& endpoint_;
    bool started_ = false;
};

} // namespace

WeightedRoundRobinClient::WeightedRoundRobinClient(std::size_t replica_count,
                                                   WeightedRoundRobinOptions options)
    : options_(options), replica_count_(replica_count) {
    if (replica_count_ == 0) {
        throw std::invalid_argument("at least one replica is required");
    }
    if (options_.window_size == 0) {
        throw std::invalid_argument("success-rate window must be positive");
    }
    if (!std::isfinite(options_.minimum_weight) || options_.minimum_weight <= 0 ||
        options_.minimum_weight > 1 || !std::isfinite(1.0 / options_.minimum_weight)) {
        throw std::invalid_argument("minimum weight must be in (0, 1] with a finite reciprocal");
    }

    states_.resize(replica_count_);
    for (std::size_t i = 0; i < replica_count_; ++i) {
        queue_.push({0, i});
    }
}

bool WeightedRoundRobinClient::LaterTurn::operator()(const QueueEntry& left,
                                                    const QueueEntry& right) const {
    if (left.next_turn == right.next_turn) {
        return left.replica_index > right.replica_index;
    }
    return left.next_turn > right.next_turn;
}

std::size_t WeightedRoundRobinClient::select_replica() const {
    std::lock_guard lock(mutex_);
    // Subtracting a common base preserves order and avoids overflow or loss of
    // small score increments after long use (or with very small weights).
    if (queue_.top().next_turn > 1'000'000) {
        std::vector<QueueEntry> entries;
        entries.reserve(replica_count_);
        const double base = queue_.top().next_turn;
        while (!queue_.empty()) {
            auto entry = queue_.top();
            queue_.pop();
            entry.next_turn -= base;
            entries.push_back(entry);
        }
        for (const auto& entry : entries) {
            queue_.push(entry);
        }
    }
    auto entry = queue_.top();
    queue_.pop();
    const auto& state = states_[entry.replica_index];
    const double success_rate = state.outcomes.empty()
                                    ? 1.0
                                    : static_cast<double>(state.successes) / state.outcomes.size();
    const double weight = std::max(options_.minimum_weight, success_rate);
    entry.next_turn += 1.0 / weight;
    queue_.push(entry);
    return entry.replica_index;
}

void WeightedRoundRobinClient::record_outcome(std::size_t index, bool success) const {
    std::lock_guard lock(mutex_);
    auto& state = states_[index];
    // Allocate before modifying counts so an allocation failure preserves history.
    state.outcomes.push_back(success);
    state.successes += success;
    if (state.outcomes.size() > options_.window_size) {
        state.successes -= state.outcomes.front();
        state.outcomes.pop_front();
    }
}

Result WeightedRoundRobinClient::execute(const std::vector<IEndpoint*>& endpoints,
                                        const RetryOptions& options, std::stop_token stop) const {
    if (endpoints.size() != replica_count_) {
        throw std::invalid_argument("endpoint count must match the configured replica count");
    }
    std::unordered_set<IEndpoint*> unique;
    for (auto* endpoint : endpoints) {
        if (endpoint == nullptr || !unique.insert(endpoint).second) {
            throw std::invalid_argument("endpoints must be distinct and non-null");
        }
    }

    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;
    while (true) {
        if (stop.stop_requested()) {
            return Cancelled{};
        }
        if (detail::Clock::now() >= deadline || remaining.max_attempts == 0) {
            return RequestFailed{};
        }
        const auto index = select_replica();
        ObservedEndpoint endpoint(*endpoints[index]);
        auto step = execute_attempt(endpoint, remaining, deadline, stop);
        if (auto* result = std::get_if<Result>(&step)) {
            if (endpoint.started() && !std::holds_alternative<Cancelled>(*result)) {
                record_outcome(index, std::holds_alternative<Response>(*result));
            }
            return std::move(*result);
        }
        if (endpoint.started()) {
            record_outcome(index, false);
        }
    }
}

} // namespace resilience
