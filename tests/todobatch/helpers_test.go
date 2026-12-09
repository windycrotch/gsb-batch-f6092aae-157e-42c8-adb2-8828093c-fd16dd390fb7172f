// Package todobatch_test contains end-to-end and storage-level verification
// for the atomic batch status transition and single-todo deletion feature.
//
// The test names intentionally cover the verification probe stems used by the
// task acceptance plan:
//
//	go test ./... -run Batch -count=5
//	go test ./... -run Concurrent -race -count=3
//	go test ./... -run Restart -count=3
//	go test ./... -run Benchmark -bench Batch -benchtime=500x -count=3
package todobatch_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sort"
	"testing"
	"time"

	blazedb "blaze/db"
	"blaze/internal/api"
	"blaze/pkg/models"
	"blaze/pkg/storage"

	_ "github.com/mattn/go-sqlite3"
)

const uuidPattern = "%012x"

// newTestStorage opens a migrated SQLite database in a fresh temp directory
// and returns a TodoStorage backed by it. The returned sql.DB is closed when
// the test finishes.
func newTestStorage(t *testing.T) (*storage.TodoStorage, *sql.DB, string) {
	t.Helper()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "todo-test.db")
	dsn := dbPath + "?_busy_timeout=5000&_txlock=immediate"

	sqlDB, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	blazedb.RunMigrations(sqlDB)

	return storage.NewTodoStorage(sqlDB), sqlDB, dbPath
}

// seedIDs bulk-inserts n todos in one transaction and returns their ids in
// order. All rows start with the same completed state. The start offset keeps
// ids unique across multiple seed calls into one database.
func seedIDs(t *testing.T, sqlDB *sql.DB, start, n int, completed bool) []string {
	t.Helper()

	ids := make([]string, n)
	for i := 0; i < n; i++ {
		ids[i] = fmt.Sprintf("11111111-1111-4111-8111-"+uuidPattern, start+i)
	}

	tx, err := sqlDB.Begin()
	if err != nil {
		t.Fatalf("begin seed tx: %v", err)
	}

	const chunk = 500
	for offset := 0; offset < n; offset += chunk {
		end := offset + chunk
		if end > n {
			end = n
		}

		var query bytes.Buffer
		query.WriteString(`INSERT INTO todos (id, title, completed, version) VALUES `)
		args := make([]any, 0, (end-offset)*4)
		for i := offset; i < end; i++ {
			if i > offset {
				query.WriteString(",")
			}
			query.WriteString("(?, ?, ?, 0)")
			args = append(args, ids[i], fmt.Sprintf("todo-%d", start+i), completed)
		}

		if _, err := tx.Exec(query.String(), args...); err != nil {
			_ = tx.Rollback()
			t.Fatalf("bulk seed insert: %v", err)
		}
	}

	if err := tx.Commit(); err != nil {
		t.Fatalf("commit seed: %v", err)
	}
	return ids
}

// resetStates forces every row in the database back to the given state and
// version, used to make repeated concurrency rounds deterministic.
func resetStates(t *testing.T, sqlDB *sql.DB, completed bool) {
	t.Helper()
	if _, err := sqlDB.Exec(`UPDATE todos SET completed = ?, version = 0`, completed); err != nil {
		t.Fatalf("reset states: %v", err)
	}
}

// newHTTPServer boots the real chi application (routes, middleware,
// migrations and error mapping) against a temp SQLite file and returns the
// test server. The database handle is closed in cleanup before the temp
// directory is removed (cleanups run LIFO), which is required on Windows
// where an open SQLite handle locks the file.
func newHTTPServer(t *testing.T) *httptest.Server {
	t.Helper()

	dir := t.TempDir()
	dbPath := filepath.Join(dir, "todo-http.db")
	t.Setenv("DATABASE_URL", dbPath)

	handler, sqlDB := api.InitServiceWithDB()
	t.Cleanup(func() { _ = sqlDB.Close() })

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server
}

// httpRequest performs a JSON request and returns the status code and raw
// response body. A nil body means no request body is sent.
func httpRequest(t *testing.T, method, url string, body any) (int, []byte) {
	t.Helper()

	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal request body: %v", err)
		}
		reader = bytes.NewReader(raw)
	}

	req, err := http.NewRequest(method, url, reader)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, data
}

func decodeTodos(t *testing.T, data []byte) []models.Todo {
	t.Helper()
	var todos []models.Todo
	if err := json.Unmarshal(data, &todos); err != nil {
		t.Fatalf("decode todos response %q: %v", string(data), err)
	}
	return todos
}

func createTodoViaHTTP(t *testing.T, server *httptest.Server, title string) models.Todo {
	t.Helper()
	status, data := httpRequest(t, http.MethodPost, server.URL+"/todos", map[string]string{"title": title})
	if status != http.StatusOK && status != http.StatusCreated {
		t.Fatalf("create todo status = %d, body = %s", status, string(data))
	}
	var todo models.Todo
	if err := json.Unmarshal(data, &todo); err != nil {
		t.Fatalf("decode created todo: %v", err)
	}
	return todo
}

// percentile returns the p-th percentile (0..1) of durations using the
// nearest-rank method.
func percentile(durations []time.Duration, p float64) time.Duration {
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted))*p+0.999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func mustBatch(t *testing.T, store *storage.TodoStorage, ids []string, completed bool) []models.Todo {
	t.Helper()
	result, err := store.BatchUpdateTodoStatus(context.Background(), ids, completed)
	if err != nil {
		t.Fatalf("BatchUpdateTodoStatus(%v, %v): %v", ids, completed, err)
	}
	return result
}
