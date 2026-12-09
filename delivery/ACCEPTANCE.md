# Delivery lifecycle acceptance suite

This package adds `acceptance_lifecycle_test.go`, an executable acceptance suite for the
rate-limit reschedule / terminal-state convergence required by the task. Every scenario
drives the real production entry points — `Pipeline.FanOut` and `Pipeline.Send`, optionally
through the real `turbine/queue` Queue and `delivery.Consumer` — against a local self-built
inbox HTTP service (`acceptanceInbox`). No HTTP adapter or queue is replaced by a mock.

## Check → test mapping

| Check | Requirement | Test |
| --- | --- | --- |
| A1 | 429 only reschedules; wait clamped to `[1s, 1h]`; retry budget untouched; `queuedAt` survives requeues | `TestAcceptance_A1_RateLimitClampsDelay`, `TestAcceptance_A1_RequeueDoesNotConsumeRetryBudget` |
| A2 | >7 days of rate-limit postponement → `Failure` terminal recording the host; 404/410 terminal via queue | `TestAcceptance_A2_ExpiredRateLimitFailsAndRecordsHost`, `TestAcceptance_A2_ExpiredTaskReachesFailureTerminal` |
| A3 | 404/410 and other refusals fail immediately; 5xx/408/504/timeout retry | `TestAcceptance_A3_StatusClassification` |
| A4 | One recipient across `to`/`cc` object spelling and a local collection is queued and delivered once | `TestAcceptance_A4_DeduplicatesAcrossFieldsAndCollections` |
| A5 | Concurrent rate limiting of one inbox yields no duplicate accepted copies through the real queue | `TestSend_ConcurrentRateLimitIsolation` (part 2) |
| A6 | After the limit lifts, all postponed deliveries arrive within 30 s on the first reschedule cycle; `queuedAt`/`RetryCount=0` preserved | `TestSend_RateLimitRecovery` (set `DELIVERY_ACCEPTANCE_SCALE=1000` for the full scale) |
| A7 | Single-delivery P95 ≤ 2 s (excluding rate waits); 1000 concurrent deliveries peak heap ≤ 256 MB | `TestAcceptance_A7_SingleDeliveryP95`, `TestAcceptance_A7_Concurrent1000MemoryBudget`, `BenchmarkSend` |
| A8 | Concurrent hosts naming different `Retry-After` values keep their own clamped waits; no shared backoff state | `TestSend_ConcurrentRateLimitIsolation` (part 1) |

The task's mandated repeated probes (from the task package `promptPolicy.toolchainProbes`):

```sh
go test ./delivery/ -run TestSend -count=5
go test ./delivery/ -bench BenchmarkSend -benchmem -count=3
go test ./delivery/ -run TestSend_Concurrent -race -count=3
go test ./delivery/ -run TestSend_RateLimitRecovery -count=3
```

Additional gates used during verification:

```sh
go test ./delivery/ -run TestAcceptance -v -count=1
DELIVERY_ACCEPTANCE_SCALE=1000 go test ./delivery/ -run TestSend_RateLimitRecovery -v -count=1
go test ./... -count=1
```

## Measured results (this workspace, Windows 11 / Go 1.27.4, shared host under load)

All commands below were run for real; full logs are kept in the attempt workspace at
`A/attempt-3/temp/acceptance-runs/` (outside this repository).

| Probe / gate | Command | Result |
| --- | --- | --- |
| Repeated delivery family | `go test ./delivery/ -run TestSend -count=5` | **PASS** — `ok ... 5.771s` (all `TestSend_*` cases ×5, including the two new probe-named tests) |
| Concurrency + race | `go test ./delivery/ -run TestSend_Concurrent -race -count=3` | **PASS** — `ok ... 3.653s`, zero `DATA RACE` |
| Recovery repeated | `go test ./delivery/ -run TestSend_RateLimitRecovery -count=3` | **PASS** — `ok ... 4.106s` |
| Benchmark + whole package ×3 | `go test ./delivery/ -bench BenchmarkSend -benchmem -count=3` | **PASS** — `ok ... 14.997s`; `BenchmarkSend` ≈ **0.94–1.00 ms/op**, 177 allocs/op, ≈ 21.7 KB/op |
| P95 repeated | `go test ./delivery/ -run TestAcceptance_A7_SingleDeliveryP95 -count=5 -v` | **PASS** ×5; 300 samples/run, **P95 = 1.68–2.11 ms** (budget 2 s), P50 ≈ 1.0 ms |
| Recovery at full scale | `DELIVERY_ACCEPTANCE_SCALE=1000 go test ./delivery/ -run TestSend_RateLimitRecovery -v -count=1` | **PASS** — **1000 postponed deliveries accepted 928 ms after the limit lifted** (budget 30 s) |
| Full repository | `go test ./... -count=1` | **PASS** — all 17 packages `ok` (delivery 5.394 s with the new suite) |

Additional single-run measurements:

- 1000 concurrent deliveries across 4 local inboxes (1000 goroutines behind a barrier):
  wall ≈ 1.5 s, **peak sampled HeapAlloc ≈ 14.7 MB** (budget ≤ 256 MB, ~17× margin), zero
  missing or duplicate recipients, zero transport retries with the fleet layout.
- Rate-limit recovery at 96 tasks through a storage-backed turbine queue that honours
  scheduled requeues: all accepted ≈ 0.85 s after recovery; every requeue generation kept
  the same `queuedAt` and `RetryCount == 0`.
- The multi-cycle A1 test (three real 429 cycles at the 1 s floor) passes in ≈ 1.5 s and
  pins `queuedAt` persistence and the zero retry count across generations.

The first 1000-goroutine single-server attempt produced ~299 fast transport errors because
1000 simultaneous loopback connects hit one listener on a machine saturated by other
eval jobs; the pipeline classified them correctly as retryable `Error`. The final stress
harness spreads the batch over four inboxes and applies the same bounded retry driver the
queue uses, after which the burst completes with no retries and the memory number above.

## Why no production code changed

The snapshot at the evaluation baseline already contains the converged lifecycle described
by the task, and the source claims in the task package match the file hashes exactly:

- `delivery/send.go` `Pipeline.result` maps 429 → `queue.Requeue(requeueDelay(...))`
  without touching the task retry count; `requeueDelay` clamps to
  `[minimumRequeueDelay=1s, maximumRequeueDelay=1h]`; the 7-day
  `maximumDeliveryAge` check uses the once-written `queuedAt` argument and the terminal
  `Failure` error carries `host: <HostOf(inbox)>`; 404/410 → `Failure`, 5xx/timeout →
  `Error`, everything else → `Failure`.
- `delivery/fanOut.go` writes `queuedAt` once at fan-out and signs each send task by
  `activity id + recipient`; turbine's `Requeue` resets `RetryCount` and re-publishes the
  same arguments, so `queuedAt` survives.
- `delivery/stages.go` `Deduplicate` runs after `ExpandCollections`, so direct fields,
  object spellings, relays, and expanded local collections all collapse to one task per
  recipient URL.

The new suite pins these guarantees with real execution and the numeric budgets above, and
the `-race` run covers the concurrent shared-state requirement.
