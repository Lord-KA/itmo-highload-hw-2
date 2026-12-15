#include "resilience/scripted_endpoint.hpp"

#include <condition_variable>
#include <mutex>
#include <stdexcept>
#include <utility>

namespace resilience {

ScriptedEndpoint::ScriptedEndpoint(std::vector<Step> steps)
    : steps_(std::move(steps)) {
    if (steps_.empty()) {
        throw std::invalid_argument("endpoint script must not be empty");
    }

    for (const auto& step : steps_) {
        if (!step.delay) {
            continue;
        }
        if (step.delay->count() < 0) {
            throw std::invalid_argument("response delay must not be negative");
        }
        const int status = step.response.status;
        if (!(status >= 200 && status < 300) && !(status >= 400 && status < 600)) {
            throw std::invalid_argument("response must have a 2xx, 4xx, or 5xx status");
        }
    }
}

std::optional<Response> ScriptedEndpoint::send(std::stop_token stop) {
    const auto index = next_step_.fetch_add(1);
    if (index >= steps_.size()) {
        throw std::out_of_range("endpoint script exhausted");
    }
    const auto& step = steps_[index];

    std::mutex mutex;
    std::unique_lock lock(mutex);
    std::condition_variable_any wake;
    if (step.delay) {
        wake.wait_for(lock, stop, *step.delay, [] { return false; });
    } else {
        wake.wait(lock, stop, [] { return false; });
    }

    if (stop.stop_requested()) {
        return std::nullopt;
    }
    return step.response;
}

std::size_t ScriptedEndpoint::calls() const noexcept {
    return next_step_.load();
}

} // namespace resilience
