#include "resilience/round_robin_client.hpp"

#include <stdexcept>

namespace resilience {

Result RoundRobinClient::execute(const std::vector<IEndpoint*>& endpoints,
                                 const RetryOptions& options, std::stop_token stop) const {
    if (endpoints.empty()) {
        throw std::invalid_argument("at least one endpoint is required");
    }
    for (const auto* endpoint : endpoints) {
        if (endpoint == nullptr) {
            throw std::invalid_argument("endpoints must not contain null pointers");
        }
    }

    const auto deadline = make_request_deadline(options);
    RetryOptions remaining = options;
    std::size_t index = 0;
    while (true) {
        auto result = execute_attempt(*endpoints[index], remaining, deadline, stop);
        const auto* failure = std::get_if<RequestFailed>(&result);
        if (!failure || !failure->retryable) {
            return result;
        }
        index = (index + 1) % endpoints.size();
    }
}

} // namespace resilience
