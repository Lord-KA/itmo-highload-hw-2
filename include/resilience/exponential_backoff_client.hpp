#pragma once

#include "resilience/retry_client.hpp"

#include <chrono>
#include <cstddef>

namespace resilience {

struct BackoffOptions {
    std::chrono::milliseconds initial_delay{10};
    std::chrono::milliseconds max_delay{1000};
};

class ExponentialBackoffClient final : public RetryClient {
public:
    explicit ExponentialBackoffClient(BackoffOptions options = {});

protected:
    std::chrono::milliseconds retry_delay(std::size_t retry_number) const override;

private:
    const BackoffOptions options_;
};

} // namespace resilience
