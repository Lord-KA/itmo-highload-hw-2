#pragma once

#include <optional>
#include <stop_token>
#include <string>

namespace resilience {

struct Response {
    int status;
    std::string body;
};

class IEndpoint {
public:
    virtual ~IEndpoint() = default;

    // Blocks until a response arrives or stop is requested. Cancellation must
    // return promptly with nullopt. Timeouts are enforced by the caller.
    virtual std::optional<Response> send(std::stop_token stop) = 0;
};

} // namespace resilience
