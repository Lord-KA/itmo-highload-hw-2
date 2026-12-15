#pragma once

#include "resilience/client.hpp"

namespace resilience {

class DefaultClient final : public IClient {
public:
    // Validates options, then makes at most one attempt regardless of max_attempts.
    Result execute(IEndpoint& endpoint, const RetryOptions& options,
                   std::stop_token stop = {}) const override;
};

} // namespace resilience
