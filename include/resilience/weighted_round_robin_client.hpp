#pragma once

#include "resilience/multi_client.hpp"

#include <cstddef>
#include <deque>
#include <mutex>
#include <queue>
#include <vector>

namespace resilience {

struct WeightedRoundRobinOptions {
    // Number of completed outcomes retained for each replica; must be positive.
    std::size_t window_size = 10;
    // Positive floor in (0, 1], with a finite reciprocal, keeps replicas selectable.
    double minimum_weight = 0.05;
};

class WeightedRoundRobinClient final : public IMultiClient {
public:
    WeightedRoundRobinClient(std::size_t replica_count,
                            WeightedRoundRobinOptions options = {});

    // Positions identify replicas across calls; keep the same count and order.
    // Endpoint objects are borrowed only for this call and may be replaced later.
    Result execute(const std::vector<IEndpoint*>& endpoints, const RetryOptions& options,
                   std::stop_token stop = {}) const override;

private:
    struct ReplicaState {
        std::deque<bool> outcomes;
        std::size_t successes = 0;
    };

    struct QueueEntry {
        // Virtual scheduling score, independent of wall-clock time.
        double next_turn;
        std::size_t replica_index;
    };

    struct LaterTurn {
        bool operator()(const QueueEntry& left, const QueueEntry& right) const;
    };

    std::size_t select_replica() const;
    void record_outcome(std::size_t index, bool success) const;

    const WeightedRoundRobinOptions options_;
    const std::size_t replica_count_;
    mutable std::mutex mutex_;
    mutable std::vector<ReplicaState> states_;
    mutable std::priority_queue<QueueEntry, std::vector<QueueEntry>, LaterTurn> queue_;
};

} // namespace resilience
