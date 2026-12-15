#include "resilience/retry_client.hpp"
#include "resilience/common.hpp"

#include <algorithm>

namespace resilience {

Result RetryClient::execute(IEndpoint& endpoint, const RetryOptions& options,
                            std::stop_token stop) const {
    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;
    std::size_t delayed_retries = 0;

    while (true) {
        auto result = execute_attempt(endpoint, remaining, deadline, stop);
        const auto* failure = std::get_if<RequestFailed>(&result);
        if (!failure || !failure->retryable) {
            return result;
        }
        const auto* http_error = std::get_if<HttpError>(&failure->cause);
        if (std::holds_alternative<Timeout>(failure->cause) ||
            (http_error && http_error->status >= 500 && http_error->status < 600)) {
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
