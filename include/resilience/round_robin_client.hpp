#pragma once

#include "resilience/multi_client.hpp"

#include <stop_token>
#include <vector>

namespace resilience {

class RoundRobinClient final : public IMultiClient {
public:
    Result execute(const std::vector<IEndpoint*>& endpoints, const RetryOptions& options,
                   std::stop_token stop = {}) const override;
};

} // namespace resilience
