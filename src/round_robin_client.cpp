#include "resilience/round_robin_client.hpp"

#include <stdexcept>
#include <utility>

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
    std::size_t attempts = 0;
    std::optional<Response> last_response;
    std::size_t index = 0;
    while (true) {
        auto step = execute_attempt(*endpoints[index], remaining, deadline,
                                    attempts, last_response, stop);
        if (auto* result = std::get_if<Result>(&step)) {
            return std::move(*result);
        }
        index = (index + 1) % endpoints.size();
    }
}

} // namespace resilience
