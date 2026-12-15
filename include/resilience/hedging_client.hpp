#pragma once

#include "resilience/multi_client.hpp"

#include <chrono>

namespace resilience {

struct HedgingOptions {
    std::chrono::milliseconds hedging_delay{50};
};

class HedgingClient final : public IMultiClient {
public:
    explicit HedgingClient(HedgingOptions options = {});

    Result execute(const std::vector<IEndpoint*>& endpoints, const RetryOptions& options,
                   std::stop_token stop = {}) const override;

private:
    const HedgingOptions options_;
};

} // namespace resilience
