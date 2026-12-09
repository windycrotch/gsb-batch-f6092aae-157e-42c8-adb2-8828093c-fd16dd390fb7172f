# Rule hot-reload and graceful shutdown

This document describes how the scanner picks up database rule changes without
a restart and how it shuts down. The relevant code lives in `internal/rules`
(the atomic rule store) and `internal/scanner` (the decision engine and the
container scanner manager).

## 1. One atomic, immutable snapshot per version

All rules that influence a decision — filtering mode, container filters
(blacklist/whitelist by id/name/image/label), and compiled log include/exclude
patterns — are bundled into a single immutable `rules.Snapshot`.

- A reload reads **all three rule groups inside one read-only database
  transaction** (`scanner/dbRuleLoader`), so one reload always reflects one
  consistent database commit.
- The new snapshot is built fully off the hot path and published with a single
  `atomic.Pointer.Store`. Readers take one `atomic.Pointer.Load`.
- A decision therefore sees either the whole old version or the whole new
  version. There is no window where container filters are new but log patterns
  are still old, and the read path holds no lock that a reload could block on.

`Engine.Process` loads the snapshot **once per log line** and runs both
container admission and event detection against that same pointer, so a single
line is always judged by one version.

## 2. Propagation in seconds, no restart

- `Store.Start` polls the database every `rulePollInterval` (2s) and also
  accepts an explicit non-blocking `Store.Trigger` for near-immediate reloads.
- Identical rule sets produce the same fingerprint, so unchanged polls are
  cheap no-ops and do not bump the version.
- After a new snapshot is published, a coalesced reconciliation starts/stops
  container scanners to match the new admission rules. The per-line admission
  re-check in the engine makes filter changes effective immediately even before
  reconciliation runs.

## 3. Reload failure keeps the last good rules

If the database read fails or the data cannot be turned into a snapshot, the
previously published snapshot is left untouched and keeps serving decisions.
The failure is recorded and observable via `Store.Health()`
(`last_error`, `consecutive_failures`, `version`, timestamps) and a warning is
emitted; the scanner never stops. A single invalid regex is skipped rather than
failing the whole reload.

## 4. Concurrency safety

- Reads are lock-free (atomic pointer); writes are serialised by a single
  reload mutex that readers never take.
- In-flight work is tracked with a mutex + condition variable guarding a
  counter, deliberately avoiding `sync.WaitGroup.Add` racing `Wait` during
  shutdown. The package is exercised under `go test -race`.

## 5. Graceful shutdown and drain

On SIGINT/SIGTERM, `LogScanManager.StopAll`:

1. `Engine.BeginShutdown` flips a flag so new log lines are rejected and **no
   further notification is emitted**, including for in-flight lines.
2. Cancels every container log stream and stops rule polling.
3. `Engine.Drain` waits for in-flight decisions to finish, bounded by
   `defaultDrainTimeout` (5s). No alert is sent for a stopped container.

## 6. Performance

The per-decision hot path is allocation-free. Measured on this machine:

- steady-state per-decision P95 ≈ 0.6µs (SLO: ≤ 20ms),
- P95 while continuously reloading is unchanged (SLO: no more than 2x),
- `BenchmarkEngineProcess`: ~575 ns/op, 0 allocs/op.

## Test coverage

`internal/rules` and `internal/scanner` tests cover: atomicity under concurrent
readers/writers, exact final state after 200 consecutive reloads, failed-reload
retention + observable status, version-consistent decisions during swaps,
shutdown suppression of new/in-flight notifications, drain timing (including
the 5s bound under concurrent load), hot-path P95 with and without reload, and
an end-to-end blacklist/whitelist change taking effect without a restart.
