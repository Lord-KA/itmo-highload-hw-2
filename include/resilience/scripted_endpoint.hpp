#pragma once

#include "resilience/endpoint.hpp"

#include <atomic>
#include <chrono>
#include <cstddef>
#include <vector>

namespace resilience {

struct Step {
    // nullopt models a server that hangs until the caller cancels the request.
    std::optional<std::chrono::milliseconds> delay;
    Response response;
};

class ScriptedEndpoint final : public IEndpoint {
public:
    explicit ScriptedEndpoint(std::vector<Step> steps);

    std::optional<Response> send(std::stop_token stop) override;
    std::size_t calls() const noexcept;

private:
    const std::vector<Step> steps_;
    std::atomic<std::size_t> next_step_{0};
};

} // namespace resilience
