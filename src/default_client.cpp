#include "resilience/default_client.hpp"

namespace resilience {

Result DefaultClient::execute(IEndpoint& endpoint, const RetryOptions& options,
                              std::stop_token stop) const {
    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;
    remaining.max_attempts = 1;
    return execute_attempt(endpoint, remaining, deadline, stop);
}

} // namespace resilience
