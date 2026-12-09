# SSE with per-IP concurrency quota

This example wires the SSE rate limiter to the **stream lifecycle**, fixing the
classic failure modes of applying a generic request token-bucket to
Server-Sent Events:

- browser tabs behind one egress IP share **one concurrency quota**, instead of
  stealing per-request tokens from each other;
- a stream occupies a slot only while it is open and **returns the slot exactly
  once** — on client disconnect, handler return, failed write, server-side
  close or process shutdown;
- a rejected request gets a fast `429`, creates **no stream** and occupies
  **no quota**;
- when the client goes away the server stops writing within 2 seconds
  (write deadline) and releases the slot;
- all counters are in-memory, so a restart starts with zero usage.

## Layout

| Path | Purpose |
| --- | --- |
| `main.go` | demo server: limited `/events`, `/stats`, `/admin/close-all`, graceful shutdown |
| `loadgen/main.go` | reproducible load generator (200 baseline streams + 50 connect/disconnect cycles/s) |

## Run locally

Terminal 1 — start the server:

```bash
cd examples/sse-rate-limited
go run .
# optional: PORT=9090 QUOTA=4 go run .
```

Terminal 2 — exercise it by hand:

```bash
# open the quota (default 5) of streams for one simulated egress IP
for i in $(seq 1 6); do
  curl -s -o /dev/null -w "attempt $i -> HTTP %{http_code}\n" \
    -H "X-Forwarded-For: 203.0.113.7" http://127.0.0.1:8080/events
done
# attempts 1..5 stay open (HTTP 200, event-stream), attempt 6 -> HTTP 429

# live bookkeeping
curl -s http://127.0.0.1:8080/stats

# server-side termination: every stream ends and its slot is released
curl -s -X POST http://127.0.0.1:8080/admin/close-all
```

> The server trusts loopback proxies and reads `X-Forwarded-For`, so the same
> machine can simulate many egress IPs. Remove `SetTrustedProxies` in
> production unless the service really sits behind a trusted proxy.

## Reproduce the pressure test

The load generator reproduces the operations profile:
**200 concurrent streams + 50 connect/disconnect cycles per second for 60 s**.

```bash
# from examples/sse-rate-limited, with the server running
go run ./loadgen -duration 60s
```

Report includes connect-latency P95/P99 (targets 50 ms / 120 ms) and, when any
requests are rejected, 429 latency (target max 10 ms). Watch the server's
`/stats` and the process RSS alongside it:

```bash
# Linux/macOS: sample resident memory of the server every 5 seconds
PID=$(pgrep -f 'sse-rate-limited|go run' | head -1)
while true; do ps -o rss= -p "$PID"; sleep 5; done
```

To force the shared-quota and reclaim behaviour through a single IP, give the
server a small quota and pin all load to it:

```bash
QUOTA=300 go run .                       # terminal 1
go run ./loadgen -ip 203.0.113.7 -duration 30s   # terminal 2
```

The same checks are encoded as a gated Go test (no extra processes needed):

```bash
# from the repository root
VODKA_STRESS=1 go test -run TestSSEStress -v -count=1 .
VODKA_STRESS=1 VODKA_STRESS_DURATION=30s go test -run TestSSEStress -v .
```

## One-command smoke test

`smoke.sh` builds the server and drives the full lifecycle over real sockets:
quota acceptance, fast 429 with unchanged occupancy, existing streams
unaffected, slot refund + reuse after a client closes, `CloseAllSSE`, and
graceful shutdown.

```bash
cd examples/sse-rate-limited
./smoke.sh                 # PORT / QUOTA env vars override the defaults
```

On Windows Git-Bash the final SIGTERM step is skipped (the shell sends a
non-catchable TerminateProcess instead of a real signal); graceful shutdown is
verified there by the cross-platform Go unit tests
`TestEngineShutdownViaRunClosesSSE` and `TestSSEShutdownDrainsAllStreamsWithin3s`.

## Graceful shutdown / restart

`Ctrl-C` (or `SIGTERM`) calls `Engine.Shutdown`, which first closes every SSE
stream — handlers unblock from `SSEContext.Done()` and quota is released — and
then drains ordinary HTTP requests within a 3-second deadline. Because the
limiter holds no persistent state, restarting the binary leaves no old counts
behind.
