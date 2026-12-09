# blaze

![logo](https://github.com/paologaleotti/blaze/assets/45665769/a0c691df-b76b-4a4a-ac44-c622dd458352)

Minimal Go template for building fast, simple and mantainable web services and backend applications.

## Features

- Very minimal and zero overhead
- Production ready
- Simple and conventional structure, no black magic
- Separation of business logic and API logic
- Fully compatible and based on standard [net/http](https://pkg.go.dev/net/http)
- Strict linting with [golangci-lint](https://golangci-lint.run/)
- Custom HTTP error handling and error mapping (separate service errors from API errors)
- Request payload validation
- Structured logging with [zerolog](https://github.com/rs/zerolog)
- Full AWS Lambda support (see [serverless](https://github.com/paologaleotti/blaze/tree/feature/serverless) branch)

All utilities are implemented in the `httpx` and `util` package.

This repo contains a more real world example of a CRUD API with:

- sqlite3 storage
- Embedded sql migrations
- Apply migrations on startup with goose

## Base dependencies

- **chi**: HTTP router (std net/http compatible)
- **chi/middleware**: default middlewares and utils
- **validator/v10**: request body struct validation
- **zerolog**: structured logging

## Get started

You can start by reading the small [wiki](https://github.com/paologaleotti/blaze/wiki) with examples.

To get started, simply run:

```bash
make
```

This will build the project, you just need Go installed and nothing else.

To run the server:

```bash
./bin/api/main
```

This will create a sqlite3 file in the root of the project, run migrations and start the server on port 3000.

The port can be overridden with the `PORT` environment variable and the database
file/DSN with `DATABASE_URL` (default `db.sqlite3`).

## Todo batch operations

In addition to the original create/get/list endpoints, the API supports
atomic batch status transitions and single deletion:

| Method | Path                 | Description |
| ------ | -------------------- | ----------- |
| `POST` | `/todos/batch`       | Atomically set `completed` for a group of ids |
| `POST` | `/todos/batch-status` | Alias of `/todos/batch` |
| `DELETE` | `/todos/{id}`       | Delete one todo (`204` on success, `404` if unknown) |

Batch request body:

```json
{
  "ids": ["3f0a1c2e-1111-4aaa-8bbb-000000000001", "3f0a1c2e-1111-4aaa-8bbb-000000000002"],
  "completed": true
}
```

Response `200` is the list of todos with their latest state after the
transition, in first-occurrence order of the submitted ids.

Business and concurrency guarantees:

- Duplicate ids are treated as one entry.
- If any distinct id does not exist, the whole batch is rejected with
  `404` and the single transaction is rolled back — no row is partially
  changed.
- Entries already in the target state succeed without an extra write (the
  `version` column is only incremented for rows that actually change).
- The batch runs in one `BEGIN IMMEDIATE` transaction on a pinned connection
  while a process-wide write mutex serializes writers; concurrent opposite
  batches therefore converge to exactly one committed request's state, and
  batch/delete interleaving converges to the post-delete terminal state.
- Committed changes are durable in SQLite; restarting the process keeps
  them, while a rejected (rolled-back) batch leaves no trace.
- Deleted ids return `404` for get/delete/batch and never reappear in
  `GET /todos`.

## Tests and performance budgets

The verification suite lives in `tests/todobatch` (stdlib only besides the
module dependencies):

```bash
go test ./... -run Batch -count=5                 # functional / boundary / budget
go test ./... -run Concurrent -race -count=3      # concurrency + race detector
go test ./... -run Restart -count=3              # persistence across reopen
go test ./... -run Benchmark -bench Batch -benchtime=500x -count=3
go test ./...                                    # full suite
```

The suite asserts the task budgets on local SQLite: a 200-id batch P95
`<= 150ms` / P99 `<= 300ms`, a 10,000-row list P95 `<= 200ms`, and bounded
heap/goroutine growth over 500 consecutive batches. A stdlib-only HTTP
end-to-end harness (functional, concurrency, real-process restart, RSS and
percentile checks) is kept under the task scratch directory and drives the
compiled server binary.
