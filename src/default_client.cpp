#include "resilience/default_client.hpp"

#include <utility>

namespace resilience {

Result DefaultClient::execute(IEndpoint& endpoint, const RetryOptions& options,
                              std::stop_token stop) const {
    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;
    remaining.max_attempts = 1;
    auto step = execute_attempt(endpoint, remaining, deadline, stop);
    return std::get<Result>(std::move(step));
}

} // namespace resilience
