---
title: 'Circuit breaker transition metrics'
type: feature
ticket: ''
created: '2026-12-13'
status: built
baseline_revision: '2b8135b597d4734b34eee0922c9f048d87f0dcc6'
route: oneshot
route_source: pinned
risk: low
review: quick
review_source: pinned
lenses_ran: [quick]
review_loop_iteration: 0
context: [_bmad-output/plan-go-circuit-breaker.md]
---

<frozen-after-approval reason="human-owned intent — do not modify unless human renegotiates">

## Intent

Add a standard-library metrics snapshot that reports cumulative per-instance counts for Closed to Open, Open to Half-open, Half-open to Closed, and Half-open to Open. Each actual state transition increments its counter exactly once, including a probe panic reopening the breaker. Initial state, rejected calls, and stale results leave counts unchanged. Concurrent snapshots are consistent copies. Existing behavior and public API remain compatible. The demo prints the counts, and deterministic and race-tested checks verify accuracy.

</frozen-after-approval>

## Implementation Notes

The one-shot route is appropriate for an additive change. The existing plan and implementation use a single mutex and transition helper, so record metrics there and read them under the same lock. Reuse the fake clock and channel-based tests.

## Plan Change Log

## Review Triage Log

- Low, patched. The isolation test previously checked admission only. It now verifies the second breaker has zero counts.
- Low, patched. Three edges lacked repeat coverage. A two-cycle test now checks all four cumulative counts.

## Verification

- `go test ./...`
- `go test -race -count=20 ./...`
- `go run ./cmd/demo`
