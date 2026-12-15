#pragma once

#include "resilience/retry_attempt.hpp"

#include <stop_token>

namespace resilience {

class IClient {
public:
    virtual ~IClient() = default;

    virtual Result execute(IEndpoint& endpoint, const RetryOptions& options,
                           std::stop_token stop = {}) const = 0;
};

} // namespace resilience
