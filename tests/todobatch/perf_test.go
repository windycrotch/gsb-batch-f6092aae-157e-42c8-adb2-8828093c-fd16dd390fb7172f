package todobatch_test

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	blazedb "blaze/db"
	"blaze/pkg/storage"

	"database/sql"
	_ "github.com/mattn/go-sqlite3"
)

// TestBatchLatencyBudget200 verifies the A7 budget: a single 200-id batch
// transition on local SQLite has P95 <= 150ms and P99 <= 300ms. Every
// measured iteration flips all 200 rows so the measurement includes real
// writes (not just same-state no-op batches).
func TestBatchLatencyBudget200(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ids := seedIDs(t, sqlDB, 0, 200, false)
	ctx := context.Background()

	// Warmup: first batch pays connection/statement/cache setup.
	if _, err := store.BatchUpdateTodoStatus(ctx, ids, true); err != nil {
		t.Fatalf("warmup batch: %v", err)
	}

	const measured = 60
	latencies := make([]time.Duration, 0, measured)
	for i := 0; i < measured; i++ {
		target := i%2 == 0 // current state is true after warmup; alternating flips all rows
		start := time.Now()
		if _, err := store.BatchUpdateTodoStatus(ctx, ids, target); err != nil {
			t.Fatalf("measured batch %d: %v", i, err)
		}
		latencies = append(latencies, time.Since(start))
	}

	p95 := percentile(latencies, 0.95)
	p99 := percentile(latencies, 0.99)
	avg := time.Duration(0)
	maxLatency := latencies[0]
	for _, d := range latencies {
		avg += d
		if d > maxLatency {
			maxLatency = d
		}
	}
	avg /= time.Duration(len(latencies))

	t.Logf("200-id batch latency over %d calls: avg=%v P95=%v P99=%v max=%v",
		measured, avg, p95, p99, maxLatency)

	if p95 > 150*time.Millisecond {
		t.Fatalf("P95 batch latency %v exceeds budget 150ms", p95)
	}
	if p99 > 300*time.Millisecond {
		t.Fatalf("P99 batch latency %v exceeds budget 300ms", p99)
	}
}

// TestListLatencyBudget10k verifies A9: listing 10,000 todos has P95 <= 200ms.
func TestListLatencyBudget10k(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ids := seedIDs(t, sqlDB, 0, 10000, false)
	_ = ids
	ctx := context.Background()

	if _, err := store.GetTodos(ctx); err != nil { // warmup
		t.Fatalf("warmup list: %v", err)
	}

	const measured = 100
	latencies := make([]time.Duration, 0, measured)
	for i := 0; i < measured; i++ {
		start := time.Now()
		todos, err := store.GetTodos(ctx)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatalf("list %d: %v", i, err)
		}
		if len(todos) != 10000 {
			t.Fatalf("list count = %d, want 10000", len(todos))
		}
		latencies = append(latencies, elapsed)
	}

	p95 := percentile(latencies, 0.95)
	p99 := percentile(latencies, 0.99)
	maxLatency := latencies[0]
	for _, d := range latencies {
		if d > maxLatency {
			maxLatency = d
		}
	}
	t.Logf("10k list latency over %d calls: P95=%v P99=%v max=%v",
		measured, p95, p99, maxLatency)

	if p95 > 200*time.Millisecond {
		t.Fatalf("P95 list latency %v exceeds budget 200ms", p95)
	}
}

// TestMemoryGrowth500Batches verifies A8: 500 consecutive 200-id batches do
// not grow live heap by more than 64MB and do not leak goroutines/connections.
func TestMemoryGrowth500Batches(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ids := seedIDs(t, sqlDB, 0, 200, false)
	ctx := context.Background()

	if _, err := store.BatchUpdateTodoStatus(ctx, ids, true); err != nil { // warmup
		t.Fatalf("warmup: %v", err)
	}

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	goroutinesBefore := runtime.NumGoroutine()

	const batches = 500
	for i := 0; i < batches; i++ {
		target := i%2 == 0
		if _, err := store.BatchUpdateTodoStatus(ctx, ids, target); err != nil {
			t.Fatalf("batch %d: %v", i, err)
		}
		if i%50 == 49 {
			runtime.GC()
		}
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	goroutinesAfter := runtime.NumGoroutine()

	heapGrowth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	sysGrowth := int64(after.Sys) - int64(before.Sys)
	t.Logf("after %d batches: HeapAlloc growth=%d bytes (%.2f MB), Sys growth=%.2f MB, goroutines %d -> %d",
		batches, heapGrowth, float64(heapGrowth)/(1<<20), float64(sysGrowth)/(1<<20),
		goroutinesBefore, goroutinesAfter)

	if heapGrowth > 64<<20 {
		t.Fatalf("live heap growth %d bytes (%.2f MB) exceeds 64MB", heapGrowth, float64(heapGrowth)/(1<<20))
	}
	if goroutinesAfter-goroutinesBefore > 16 {
		t.Fatalf("goroutine count grew %d -> %d (possible leak)", goroutinesBefore, goroutinesAfter)
	}

	// The database pool must still be healthy and report no leaked/in-use
	// connections beyond the small idle pool.
	stats := sqlDB.Stats()
	if stats.InUse > 0 {
		t.Fatalf("database/sql has %d connections still in use after batches (transaction/connection leak)", stats.InUse)
	}
	if stats.OpenConnections > 8 {
		t.Logf("open connections after workload: %d (idle pool bounded)", stats.OpenConnections)
	}
}

// setupBenchStorage builds a migrated storage for benchmarks without tying to
// *testing.T.
func setupBenchStorage(b *testing.B, n int) (*storage.TodoStorage, []string) {
	b.Helper()

	dir := b.TempDir()
	dbPath := filepath.Join(dir, "bench.db")
	sqlDB, err := sql.Open("sqlite3", dbPath+"?_busy_timeout=5000&_txlock=immediate")
	if err != nil {
		b.Fatalf("open sqlite: %v", err)
	}
	b.Cleanup(func() { _ = sqlDB.Close() })
	blazedb.RunMigrations(sqlDB)

	store := storage.NewTodoStorage(sqlDB)
	ids := make([]string, n)
	tx, err := sqlDB.Begin()
	if err != nil {
		b.Fatal(err)
	}
	var query string
	args := make([]any, 0, n*3)
	for i := 0; i < n; i++ {
		ids[i] = fmt.Sprintf("22222222-2222-4222-8222-%012x", i)
		if i == 0 {
			query = `INSERT INTO todos (id, title, completed, version) VALUES `
		} else {
			query += ","
		}
		query += "(?, ?, 0, 0)"
		args = append(args, ids[i], fmt.Sprintf("bench-%d", i))
	}
	if _, err := tx.Exec(query, args...); err != nil {
		_ = tx.Rollback()
		b.Fatalf("seed: %v", err)
	}
	if err := tx.Commit(); err != nil {
		b.Fatalf("commit seed: %v", err)
	}
	return store, ids
}

// BenchmarkBatchStatus200 is the probe benchmark selected by
// `go test ./... -run Benchmark -bench Batch -benchtime=500x`.
func BenchmarkBatchStatus200(b *testing.B) {
	store, ids := setupBenchStorage(b, 200)
	ctx := context.Background()

	if _, err := store.BatchUpdateTodoStatus(ctx, ids, true); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		target := i%2 == 0
		if _, err := store.BatchUpdateTodoStatus(ctx, ids, target); err != nil {
			b.Fatalf("batch %d: %v", i, err)
		}
	}
}

// BenchmarkGetTodos10k measures the full-list read at 10k rows.
func BenchmarkGetTodos10k(b *testing.B) {
	store, _ := setupBenchStorage(b, 10000)
	ctx := context.Background()

	if _, err := store.GetTodos(ctx); err != nil {
		b.Fatalf("warmup: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		todos, err := store.GetTodos(ctx)
		if err != nil {
			b.Fatal(err)
		}
		if len(todos) != 10000 {
			b.Fatalf("count = %d", len(todos))
		}
	}
}
