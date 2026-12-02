# Mesh QA Test Plan

## Objective

Verify that a Mesh node can establish overlay peers, propagate topology, select deterministic routes, deliver data, and recover safely from peer failure.

## Scope

| Area | Test approach | Automation |
|---|---|---|
| Connection lifecycle | Valid peer, self-dial, and non-Mesh handshake cases | Go integration tests |
| Message delivery | Three-node multi-hop route and payload assertions | Go integration tests |
| Routing and recovery | Alternate-path selection after an intermediary stops | Go integration tests |
| Protocol robustness | Malformed, unknown, and arbitrary JSON input | Go fuzz test |
| Topology/benchmark utilities | Generated topology, statistics, config, cleanup | Go unit tests |
| Concurrency safety | Shared-state access while tests run | Go race detector |

## Entry and exit criteria

- **Entry:** Go 1.22+ installed; no service dependencies are required.
- **Pass criteria:** build, vet, unit/integration tests, and race tests succeed.
- **Release blocker:** panic, data race, route selected through a removed peer, unintended delivery, or a connection/goroutine leak.

## Risk-based coverage

| Risk | Impact | Mitigation and evidence |
|---|---|---|
| Stale or inconsistent link-state data | High | Sequence-aware advertisements and route-recovery integration test |
| Concurrent peer removal and forwarding | High | Race suite plus recovery test that waits for forwarder convergence |
| Untrusted wire input | High | Scanner size bound, invalid-frame handling, and `FuzzFrameDecoding` |
| Network timing flakes | Medium | Condition-based `eventually` helper; avoid fixed sleeps for readiness |
| Saturated peer queue | Medium | Explicit `ErrPeerCongested`; covered by benchmark/load validation |

## Test execution

```sh
go build ./...
go vet ./...
go test ./... -count=1
go test -race ./...
go test -fuzz=FuzzFrameDecoding ./internal/protocol
```

Run the fuzz command locally for a chosen duration (for example, append `-fuzztime=30s`). It is intentionally not a required CI job because duration is environment-dependent.

## Regression policy

Every production defect should receive a reproducible test before its fix is merged. Add the test ID from `TEST_CASES.md` to the PR/commit description and record any user-visible issue using `BUG_REPORT_TEMPLATE.md`.
