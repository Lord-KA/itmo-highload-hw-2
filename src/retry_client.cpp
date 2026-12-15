#include "resilience/retry_client.hpp"
#include "resilience/detail/attempt.hpp"

#include <algorithm>
#include <utility>

namespace resilience {

Result RetryClient::execute(IEndpoint& endpoint, const RetryOptions& options,
                            std::stop_token stop) const {
    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;
    std::size_t attempts = 0;
    std::optional<Response> last_response;
    std::size_t delayed_retries = 0;

    while (true) {
        auto step = execute_attempt(endpoint, remaining, deadline, attempts, last_response, stop);
        if (auto* result = std::get_if<Result>(&step)) {
            return std::move(*result);
        }
        if (std::get<RetryAgain>(step).needs_backoff) {
            const auto delay = retry_delay(++delayed_retries);
            if (delay.count() > 0) {
                const auto wake_at =
                    std::min(deadline, detail::deadline_after(detail::Clock::now(), delay));
                detail::wait_until(wake_at, stop);
            }
        }
    }
}

std::chrono::milliseconds RetryClient::retry_delay(std::size_t) const {
    return std::chrono::milliseconds::zero();
}

} // namespace resilience
