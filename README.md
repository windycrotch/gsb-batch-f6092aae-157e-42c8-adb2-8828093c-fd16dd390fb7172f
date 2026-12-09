# HTTP/2 Streaming Echo Service

A concurrent HTTP/2 streaming echo service in Go (standard library only).
The server echoes each POST body back chunk-by-chunk as it arrives; every
stream is fully isolated, so concurrent requests — on the same connection
or across connections — never interfere with each other.

## Features

- **Concurrent multi-stream echo**: each request's echo matches its own
  upload byte-for-byte; no cross-talk between streams.
- **Graceful shutdown**: on SIGINT/SIGTERM the server stops accepting new
  requests, lets in-flight transfers finish within a grace period, then
  cancels stragglers (releasing their request bodies and connections) and
  exits with the listening port released.
- **Client-side verification**: the client counts and verifies echoed
  bytes, always closes the response body, and fails promptly and
  identifiably (error wrapping `context.Canceled`) when cancelled
  mid-upload or when the server goes away — never hangs silently.
- **Self-signed cert generated in memory**: no on-disk key material needed.

## Usage

```sh
go build -o echobench.exe .

# Run the server (Ctrl-C / SIGTERM for graceful shutdown)
./echobench.exe server 127.0.0.1:10000

# Standalone client: upload 4 MiB and verify the echo
./echobench.exe post 127.0.0.1:10000 4

# Original demo: server + one client posting test.json
./echobench.exe demo

# Performance benchmark: 3 rounds x 8 concurrent streams x 1 MiB
./echobench.exe bench
```

## Performance budget (verified by `bench`)

Measured on loopback with 8 concurrent streams of 1 MiB each, 3 rounds:

| Metric | Budget | Measured (4 runs) |
| --- | --- | --- |
| Per-request P95 latency | ≤ 300 ms | 34–57 ms |
| Aggregate throughput | ≥ 40 MB/s | ≥ 252 MB/s |
| RSS growth after 3 rounds | ≤ 32 MB | ≤ 18.5 MB |

## Tests

```sh
go test -race ./http2/
```

Covers: concurrent echo with no cross-talk (32 multiplexed streams,
distinct payloads, byte-for-byte verification), client cancellation
mid-upload (identifiable failure, server releases the request), graceful
shutdown cancelling a stuck upload and releasing the port, and rejection
of new requests after shutdown.
