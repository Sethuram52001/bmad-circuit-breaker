---
title: 'Initial Go circuit breaker'
type: feature
ticket: ''
created: '2026-12-13'
status: built
baseline_revision: '54bb670c230e3fb153040504feebbe2abe447678'
route: full
route_source: pinned
risk: low
review: quick
review_source: pinned
lenses_ran: [quick]
review_loop_iteration: 0
context: [go.mod]
---

<frozen-after-approval reason="human-owned intent — do not modify unless human renegotiates">

## Intent

Build a reusable Go circuit breaker that blocks calls to a failing dependency and allows a single recovery probe after cooldown. Success is a runnable demo of trip, rejection, and recovery backed by deterministic, race-checked tests.

## Boundaries & Constraints

**Always** use the Go standard library. Each breaker starts Closed and tracks one dependency. Require a positive consecutive-failure threshold and cooldown. Pass the caller's context through. Return an identifiable rejection error when admission is denied.

**Public API** `New(failureThreshold int, cooldown time.Duration) (*Breaker, error)` constructs a breaker. `(*Breaker).Execute(ctx context.Context, operation func(context.Context) error) error` returns the operation's error unchanged if admitted and `ErrRejected` if denied. Callers can capture results in the callback. Count every error returned by an admitted operation, including cancellation and deadline errors.

**Out of scope** rolling error rates, multiple probes, retries, built-in timeouts, distributed state, telemetry, and public clock configuration.

## I/O & Edge-Case Matrix

| Scenario | Input or state | Expected behavior |
|---|---|---|
| Invalid configuration | Threshold or cooldown is zero or negative | Construction returns an error. |
| Normal execution | Call admitted in Closed | Operation runs once with the caller's context and its error reaches the caller unchanged. |
| Cancellation | Admitted operation returns a cancellation or deadline error | Return that error unchanged and account for it as a failure. |
| Streak reset | Success between failures | Next failure starts a new streak. |
| Trip | Completion reaches the threshold | Breaker opens and starts cooldown. |
| Cooldown | Call arrives immediately before deadline | Return the rejection error without invoking the operation. |
| Probe contention | Concurrent calls arrive at the deadline | Exactly one enters Half-open and runs. All others are rejected while the probe is held. |
| Probe succeeds | Admitted probe succeeds | Breaker closes, clears the streak, and admits the next call. |
| Probe fails | Admitted probe returns a counted failure | Breaker reopens and starts a full cooldown from the failed completion. |
| Probe panics | Admitted probe panics | Breaker reopens and starts a fresh cooldown. The panic propagates to the caller. |
| Late completion | Old Closed call finishes while Open, Half-open, or Closed again | Caller receives its operation error or success. Current state, streak, and cooldown are unaffected. |
| Parallel work | First Closed call is blocked in its operation | Another Closed call can run and finish independently. |
| Instance isolation | One breaker trips | A separate breaker still admits calls. |

</frozen-after-approval>

## Code Map

- `go.mod` — existing module path and Go 1.26.2 directive. Use the module root for the importable `circuitbreaker` package and retain module metadata.
- There are no existing Go sources to integrate with. Keep library, tests, and demo in the three files below.

## Tasks & Acceptance

- [x] `breaker.go` — add the constructor, execution API, rejection sentinel, and private state transitions. Document the constructor requirement, context behavior, and error policy.
- [x] `breaker_test.go` — cover the matrix using a manually advanced clock and channel barriers to control timing and completion order.
- [x] `cmd/demo/main.go` — use a simulated operation to show trip, cooldown rejection, rejection while a probe runs, and recovery.

**Acceptance Criteria**

- When the demo runs, it shall show the complete trip-to-recovery sequence without a network dependency.
- When the concurrency tests run with the race detector, they shall pass without race reports.
- When timing tests exercise deadline boundaries, they shall control time without sleeps.

## Implementation Notes

Implemented the root library, deterministic matrix tests, and runnable demo. The complete matrix passed in verbose tests, the race suite passed 20 repetitions, and the demo showed both rejection phases and recovery.

## Plan Change Log

## Review Triage Log

Quick review: 2 low findings, both patched. No deferrals.

| Location | Verdict and route | Evidence and resolution |
|---|---|---|
| `cmd/demo/main.go` | Low, patch | A scheduling pause can cross the real deadline before the immediate rejection check. Increased the demonstration window from 200 ms to 1 second. |
| `breaker_test.go` | Low, patch | Identical fake timestamps masked incorrect deadline anchors. Separated the first failure, tripping admission, and tripping completion. |

## Design Notes

Use one mutex to serialize admission and result accounting. Run caller operations outside the lock. Count completions in the order they acquire the lock to report their outcomes. Advance a generation on each state transition and only account for results admitted in the current generation. Checking the state alone would allow an old Closed call to affect the next Closed cycle.

Store the next eligible probe time and evaluate it on admission. A private clock function defaults to wall-clock time from Go's time package. Tests advance a synchronized fake clock and hold the probe with channels until the competitors return. A callback that never finishes holds the probe slot, so callers should supply operations that honor context. If a probe panics, release the slot by reopening with a fresh cooldown and allow the panic to propagate.

## Verification

- `go test ./...` — all behavioral checks pass.
- `go test -race -count=20 ./...` — repeated concurrency coverage passes without race reports.
- `go run ./cmd/demo` — output shows both rejection phases and successful recovery.
