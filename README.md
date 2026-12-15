# Stateless endpoint and resilience clients

C++20 implementation of the preparatory endpoint API and Parts 1 through 4 of the assignment.
The endpoint is an in-process simulation; no HTTP server or external libraries are
required.

Run the smoke tests with a C++20 compiler and POSIX threads:

```sh
./test.sh
# Select another compiler:
CXX=clang++ ./test.sh
```

`IEndpoint::send(stop_token)` is synchronous and returns either a response or
`nullopt` on cancellation. Implementations must honor cancellation promptly.
`ScriptedEndpoint` takes a list of steps at construction. Each call consumes one
step: wait for its delay and return the configured response, or hang until
cancelled if the delay is `nullopt`. The script index is test machinery; the
modeled service has no sessions or persistent business state. Exhausting a script
throws `std::out_of_range`, making incomplete test configurations visible.

`IClient::execute(endpoint, options, stop)` is also synchronous. The optional stop
token lets a caller cancel a logical request. All clients use the shared
`execute_attempt` function, which calls `detail::send_until` in `src/attempt.cpp`.
That helper runs each subrequest on a
`std::jthread`, enforces its deadline, forwards external cancellation to the
endpoint, and joins the worker before returning. The endpoint object serves all
attempts of one logical request. Custom endpoint implementations must cooperate
with cancellation; a stop token cannot forcibly terminate arbitrary blocking code.

`RetryClient` implements the retry loop with no delay. `ExponentialBackoffClient`
inherits that loop and overrides only `retry_delay`, so both strategies use the
same budget checks, cancellation, and attempt execution.

`RetryOptions`, result types, and the shared step API are defined in
`include/resilience/retry_attempt.hpp`. Each client creates a mutable local copy
of `RetryOptions` named `remaining`. `make_request_deadline(options)` validates
the initial configuration and establishes one fixed deadline per logical request.
The attempt count starts at zero and the last response starts empty.

Each sequential call to
`execute_attempt(endpoint, remaining, deadline, attempts, last_response, stop)`
checks cancellation and budgets, performs at most one subrequest, and decrements
`remaining.max_attempts` and the matching error counter. The timing fields remain
unchanged: the fixed deadline enforces total latency, and
`remaining.subrequest_latency_budget` limits each attempt. A depleted counter can
reach zero normally; validation applies once to the initial configuration.
The caller's original options stay unchanged, and later changes to them do not
affect the local copy. No separate budget struct is required.

`RetryStepResult` contains either a final `Result` or `RetryAgain{needs_backoff}`.
A final result ends execution. Only `RetryAgain` permits the outer strategy to
make another attempt; its flag indicates whether a 5xx or timeout permits backoff.
Backoff waits and endpoint selection remain in the outer strategy.

## Budget semantics

- `max_attempts` includes the first call. Setting it to 1 implements the default
  strategy. It must be positive; zero throws `std::invalid_argument`.
- `fast_errors`, `failures`, and `timeouts` independently count 4xx responses,
  5xx responses, and expired subrequests. Reaching a limit stops execution. For
  example, `failures = 2` permits retrying after one 5xx, but stops after the
  second. A zero limit also stops on the first corresponding error: its outcome
  cannot be known before sending the request.
- `latency_budget` is the total time for the logical request, measured using
  `std::chrono::steady_clock`. It must be positive.
- `subrequest_latency_budget` limits each attempt. Its deadline is capped by the
  remaining total budget. It must also be positive. Zero or negative latency
  budgets throw `std::invalid_argument` before any endpoint call.
- Basic retries happen immediately, including after 4xx as required by the
  assignment. Backoff retries use the delays described below.

Timeout is a client-side outcome, rather than a server status code. The result is
`std::variant<Response, RetryError, Cancelled, AllReplicasFailed>`: success preserves the 2xx payload;
an error identifies the exhausted budget, attempt count, and last attempt's
response, if any. Cancellation observed while waiting returns `Cancelled{attempts}` and
does not consume a timeout budget. A pre-cancelled call sends no subrequests.

A successful response received within its attempt deadline is accepted even if
worker cleanup finishes after the total deadline. Otherwise, total latency
exhaustion takes precedence over other budgets, followed by the corresponding
error budget, then the attempt limit. Unexpected endpoint exceptions propagate
to the caller rather than being retried as server failures.

## Exponential backoff

Construct `ExponentialBackoffClient` with `BackoffOptions{initial_delay, max_delay}`
and call its inherited `execute` method with the same `RetryOptions` as the basic
client. Defaults are 10ms and 1000ms. Both delays must be positive, and `max_delay`
must be at least `initial_delay`; invalid configurations throw
`std::invalid_argument`.

After 5xx or timeout, the delays are `initial_delay`, `2 * initial_delay`,
`4 * initial_delay`, and so on, capped at `max_delay`. The calculation saturates
without overflowing. A 4xx response causes an immediate retry and neither advances
nor resets this schedule. Every logical request starts a fresh schedule, and no
backoff state is shared between calls.

Waiting counts toward the total latency budget and stops at its deadline or when
external cancellation is requested. There is no delay after success or budget
exhaustion. The implementation uses deterministic delays without jitter.

## Round-robin

`IMultiClient` is defined in `include/resilience/multi_client.hpp` and
`RoundRobinClient` in `include/resilience/round_robin_client.hpp`. Their `execute` method accepts a
`const std::vector<IEndpoint*>&`, the same retry options, and an optional stop
token. Endpoint pointers are borrowed and must remain valid throughout the call.
Empty lists or null pointers throw `std::invalid_argument` before any subrequest.

Each logical request starts with the first endpoint. After `RetryAgain`, the next
attempt uses the next endpoint, wrapping around at the end of the list. One
mutable options copy is shared across all replicas, so rotation preserves the
remaining attempt and error budgets and the original deadline. A final success, budget
error, or cancellation ends the whole request. A single-replica list works as an
ordinary retry client.

## Hedging

`HedgingClient` implements `IMultiClient`. Construct it with
`HedgingOptions{hedging_delay}`; the default delay is 50ms. Zero launches the
remaining replicas immediately, and negative delays throw `std::invalid_argument`.
The endpoint list must be nonempty and contain distinct non-null pointers.

The first worker starts immediately. At the hedge time, all remaining workers
start concurrently while the first keeps running. An early error from the first
replica triggers immediate fanout, as selected for this implementation. Every
replica receives at most one attempt. A mutex protects the winning response,
completion/error counters, and exception state. Workers publish their results
under that mutex and notify a condition variable so the coordinator can observe
any success or completion without polling futures.

Each worker calls `execute_attempt` with its own mutable options and metadata.
Only `RetryOptions::latency_budget` applies to hedging; attempt/error limits and
the configured per-attempt timeout are ignored. Each branch is configured for one
attempt allowed to run until the same absolute deadline, so later launches use
only the time remaining for the logical request.

The first published success wins. The selected early-failure policy returns
`AllReplicasFailed{attempts, last_response}` as soon as every replica has failed;
this is distinct from `RetryError{ExhaustedBudget::latency, ...}` when the deadline
expires while attempts are outstanding. In particular, this policy adds an early
failure condition to the assignment's latency-only failure rule.

On success, failure, timeout, or external cancellation, all outstanding workers
receive stop requests and are joined before shared state is destroyed. An
accepted timely success survives cleanup crossing the deadline. External caller
cancellation returns `Cancelled`; unexpected worker exceptions propagate after
cleanup unless a winner has already been published.

The tests cover the endpoint, the one-attempt default configuration, retries after
each failure category, independent budgets, total and per-attempt deadlines,
cancellation of attempts and retry delays, exponential growth and its cap, and
round-robin order and shared budgets, hedging fanout and winner races, early
failure, deadline cleanup, and invalid configurations.
