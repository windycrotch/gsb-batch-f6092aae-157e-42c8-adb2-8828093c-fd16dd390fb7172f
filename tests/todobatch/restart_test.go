package todobatch_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	blazedb "blaze/db"
	"blaze/pkg/storage"

	_ "github.com/mattn/go-sqlite3"
)

// openRestartDB opens (and migrates) the SQLite file at dbPath, simulating a
// process restart by giving the caller a fresh *sql.DB handle.
func openRestartDB(t *testing.T, dbPath string) *sql.DB {
	t.Helper()
	dsn := dbPath + "?_busy_timeout=5000&_txlock=immediate"
	sqlDB, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("reopen sqlite: %v", err)
	}
	blazedb.RunMigrations(sqlDB)
	return sqlDB
}

// TestRestartBatchResultsPersist covers A6/lifecycle: committed batch
// transitions remain visible after the database is reopened (service restart
// equivalent), while a batch that failed on a missing id leaves no trace.
func TestRestartBatchResultsPersist(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "restart.db")
	ctx := context.Background()

	// --- First "process": create schema, seed, commit a good batch and a
	// failed batch. ---
	db1 := openRestartDB(t, dbPath)
	store1 := storage.NewTodoStorage(db1)
	ids := seedIDs(t, db1, 0, 10, false)

	if _, err := store1.BatchUpdateTodoStatus(ctx, ids[:5], true); err != nil {
		t.Fatalf("committed batch before restart: %v", err)
	}

	missing := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	failedBatch := append(append([]string{}, ids[5]), missing)
	if _, err := store1.BatchUpdateTodoStatus(ctx, failedBatch, true); !errors.Is(err, storage.ErrTodoNotFound) {
		t.Fatalf("failed batch before restart err = %v, want ErrTodoNotFound", err)
	}

	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	// --- "Restart": fresh handle, migrations run again (goose no-op via the
	// version table), new storage/service. ---
	db2 := openRestartDB(t, dbPath)
	defer db2.Close()
	store2 := storage.NewTodoStorage(db2)

	all, err := store2.GetTodos(ctx)
	if err != nil {
		t.Fatalf("GetTodos after restart: %v", err)
	}
	state := map[string]bool{}
	versions := map[string]int64{}
	for _, todo := range all {
		state[todo.Id] = todo.Completed
		versions[todo.Id] = todo.Version
	}
	if len(state) != 10 {
		t.Fatalf("after restart row count = %d, want 10 (failed batch left no rows)", len(state))
	}
	for i := 0; i < 5; i++ {
		if !state[ids[i]] {
			t.Fatalf("committed transition on %s lost across restart", ids[i])
		}
		if versions[ids[i]] != 1 {
			t.Fatalf("committed row %s version after restart = %d, want 1", ids[i], versions[ids[i]])
		}
	}
	for i := 5; i < 10; i++ {
		if state[ids[i]] {
			t.Fatalf("failed batch left %s completed after restart (partial write persisted)", ids[i])
		}
		if versions[ids[i]] != 0 {
			t.Fatalf("failed batch left version %d on %s", versions[ids[i]], ids[i])
		}
	}

	// The restarted service must still be fully writable.
	updated, err := store2.BatchUpdateTodoStatus(ctx, ids[5:7], true)
	if err != nil {
		t.Fatalf("batch after restart: %v", err)
	}
	if len(updated) != 2 || !updated[0].Completed || !updated[1].Completed {
		t.Fatalf("post-restart batch result unexpected: %+v", updated)
	}
}

// TestRestartDeletePersists verifies a deletion survives reopening and the
// deleted id stays absent (the H3 terminal state is durable).
func TestRestartDeletePersists(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "restart-delete.db")
	ctx := context.Background()

	db1 := openRestartDB(t, dbPath)
	store1 := storage.NewTodoStorage(db1)
	ids := seedIDs(t, db1, 0, 4, false)
	if err := store1.DeleteTodoById(ctx, ids[0]); err != nil {
		t.Fatalf("delete before restart: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close db1: %v", err)
	}

	db2 := openRestartDB(t, dbPath)
	defer db2.Close()
	store2 := storage.NewTodoStorage(db2)

	if _, err := store2.GetTodoById(ctx, ids[0]); !errors.Is(err, storage.ErrTodoNotFound) {
		t.Fatalf("deleted id visible after restart: %v", err)
	}
	all, err := store2.GetTodos(ctx)
	if err != nil {
		t.Fatalf("list after restart: %v", err)
	}
	if len(all) != 3 {
		t.Fatalf("remaining count = %d, want 3", len(all))
	}
}
