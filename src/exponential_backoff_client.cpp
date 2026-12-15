#include "resilience/exponential_backoff_client.hpp"

#include <algorithm>
#include <stdexcept>

namespace resilience {

ExponentialBackoffClient::ExponentialBackoffClient(BackoffOptions options)
    : options_(options) {
    if (options_.initial_delay.count() <= 0 || options_.max_delay < options_.initial_delay) {
        throw std::invalid_argument("backoff requires 0 < initial_delay <= max_delay");
    }
}

std::chrono::milliseconds ExponentialBackoffClient::retry_delay(std::size_t retry_number) const {
    auto delay = options_.initial_delay;
    for (std::size_t i = 1; i < retry_number && delay < options_.max_delay; ++i) {
        // Equivalent to min(delay * 2, max_delay), without overflowing the duration.
        delay += std::min(delay, options_.max_delay - delay);
    }
    return delay;
}

} // namespace resilience
