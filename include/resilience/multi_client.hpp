#pragma once

#include "resilience/retry_attempt.hpp"

#include <stop_token>
#include <vector>

namespace resilience {

class IMultiClient {
public:
    virtual ~IMultiClient() = default;

    virtual Result execute(const std::vector<IEndpoint*>& endpoints, const RetryOptions& options,
                           std::stop_token stop = {}) const = 0;
};

} // namespace resilience
