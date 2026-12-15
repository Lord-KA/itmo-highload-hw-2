#pragma once

#include "resilience/endpoint.hpp"

#include <chrono>
#include <stop_token>

namespace resilience::detail {

using Clock = std::chrono::steady_clock;

// Saturates at the largest representable deadline for very large delays.
Clock::time_point deadline_after(Clock::time_point now, std::chrono::milliseconds delay);

// Waits until the deadline or external cancellation.
void wait_until(Clock::time_point deadline, std::stop_token stop);

} // namespace resilience::detail
