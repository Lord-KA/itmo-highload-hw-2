# Resilience framework prototype

This repo contains a prototype for several resilience strategies and ScriptedEndpoint for testing them.

To run the tests, just call `test.sh`.

## Default

This is basically a wrapper for `execute_attempt()` - a universal execution function reused by all clients. It has a one-call budget, so no repetitive mechanics are used. It implements `IClient` interface with single-endpoint `execute()`.
`execute_attempt()` gets a `RetryOptions` struct with budget, that it deduces from during runtime.

## Retries

`RetryClient` is a bit more complex than Default, it copies the allocated budget and runs `while (true)` until the budget runs out or we get a positive result. Budget is still deduced by `execute_attempt()`, but now `RetryClient` also checks that the failure is retryable.

## Exponential backoff

`ExponentialBackoffClient` is inherited from `RetryClient` and just provides a non-zero `retry_delay()` and a small state.

## RoundRobin

This client is inherited from `IMultiClient`, not `IClient`, the primary difference is in `execute()` interface, that now accepts a vector of endpoints. We iterate over endpoints and do `execute_attempt()` on each of them until the budget runs out, we get a success or a cancel.

## Hedging

Async workers are created to run the attempts. Firstly only endpoint[0] is called, if it doesn't give result in time (or gets an error code), all other endpoints are called asynchronously and get just one attempt. If any one of the endpoints succeeds, all others are stopped and canceled. They all share absolute deadline and self-stop on it.

## Circuit Breaker

`WeightedRoundRobinClient` uses a heap (std::priority_queue) to get better endpoints first (by success rate in a window). To prevent one or two endpoints from monopolizing all execution, a `next_turn` system is used. Heap is sorted not just by success_rate, but in next_turn that increases faster for endpoints with lower success rates. So if one endpoint performed badly, it still gets a chance after a while and can restore its position in heap by giving a good success rate later. Obviously, endpoint history (success_rate, etc), `next_turn` and heap are persistent across calls, so endpoints positions and count must not change.
