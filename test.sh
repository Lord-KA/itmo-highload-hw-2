#!/usr/bin/env bash
set -euo pipefail

cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
mkdir -p build

"${CXX:-g++}" -std=c++20 -Wall -Wextra -Wpedantic -Werror -pthread \
    -Iinclude src/attempt.cpp src/scripted_endpoint.cpp src/retry_attempt.cpp \
    src/retry_client.cpp src/exponential_backoff_client.cpp src/round_robin_client.cpp \
    src/hedging_client.cpp src/default_client.cpp src/weighted_round_robin_client.cpp \
    tests/tests.cpp \
    -o build/tests

./build/tests
