#pragma once

#include "resilience/retry_attempt.hpp"

#include <chrono>
#include <cstddef>
#include <stop_token>

namespace resilience {

class IClient {
public:
    virtual ~IClient() = default;

    virtual Result execute(IEndpoint& endpoint, const RetryOptions& options,
                           std::stop_token stop = {}) const = 0;
};

class RetryClient : public IClient {
public:
    Result execute(IEndpoint& endpoint, const RetryOptions& options,
                   std::stop_token stop = {}) const override;

protected:
    // Called only for a retry after 5xx or timeout, with retry_number starting at 1.
    virtual std::chrono::milliseconds retry_delay(std::size_t retry_number) const;
};

} // namespace resilience
