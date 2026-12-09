package todobatch_test

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"

	"blaze/pkg/storage"
)

// TestConcurrentOppositeBatchTargets covers A4/H2: many clients submit the
// same id set with opposite targets at the same instant. Because each batch
// is a single serialized all-or-nothing transaction, after every round ALL
// rows must share the target of one committed request — never a mixture.
func TestConcurrentOppositeBatchTargets(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	const n = 40
	ids := seedIDs(t, sqlDB, 0, n, false)
	ctx := context.Background()

	const rounds = 12
	const clients = 8

	for round := 0; round < rounds; round++ {
		resetStates(t, sqlDB, false)

		start := make(chan struct{})
		var wg sync.WaitGroup
		var mu sync.Mutex
		var successes, failures int
		var firstErr error

		for client := 0; client < clients; client++ {
			target := client%2 == 0 // half target true, half false
			wg.Add(1)
			go func(target bool) {
				defer wg.Done()
				<-start
				_, err := store.BatchUpdateTodoStatus(ctx, ids, target)
				mu.Lock()
				defer mu.Unlock()
				if err != nil {
					failures++
					if firstErr == nil {
						firstErr = err
					}
					return
				}
				successes++
			}(target)
		}

		close(start)
		wg.Wait()

		if failures != 0 {
			t.Fatalf("round %d: %d batches failed, first error: %v", round, failures, firstErr)
		}
		if successes != clients {
			t.Fatalf("round %d: successes=%d want %d", round, successes, clients)
		}

		assertUniformState(t, store, ids, round)
	}
}

// TestConcurrentTwoOppositeBatchesBarrier is the minimal A4 scenario: two
// clients, same batch, exactly opposite targets, released simultaneously.
// Repeated count=... runs (and -race) expose any interleaving defect.
func TestConcurrentTwoOppositeBatchesBarrier(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ids := seedIDs(t, sqlDB, 500, 25, false)
	ctx := context.Background()

	for round := 0; round < 20; round++ {
		resetStates(t, sqlDB, false)

		start := make(chan struct{})
		var wg sync.WaitGroup
		errs := make(chan error, 2)

		for _, target := range []bool{true, false} {
			wg.Add(1)
			go func(target bool) {
				defer wg.Done()
				<-start
				_, err := store.BatchUpdateTodoStatus(ctx, ids, target)
				errs <- err
			}(target)
		}

		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			if err != nil {
				t.Fatalf("concurrent opposite batch failed: %v", err)
			}
		}

		all := assertUniformState(t, store, ids, round)
		// The uniform terminal state must be one of the two submitted targets.
		if all != true && all != false {
			t.Fatalf("round %d: uniform state is neither true nor false", round)
		}
	}
}

// TestConcurrentBatchAndDeleteConvergence covers A5/H3: while a full-set batch
// is in flight another request deletes one of the ids. The outcome must
// converge to the post-delete terminal state: the victim is gone and every
// surviving row shares one consistent state corresponding to whichever
// serialized operation won.
func TestConcurrentBatchAndDeleteConvergence(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ctx := context.Background()

	const rounds = 24
	for round := 0; round < rounds; round++ {
		base := round * 1000
		ids := seedIDs(t, sqlDB, base, 60, false)
		victim := ids[0]
		survivors := ids[1:]

		start := make(chan struct{})
		var wg sync.WaitGroup
		batchErr := make(chan error, 1)
		deleteErr := make(chan error, 1)

		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, err := store.BatchUpdateTodoStatus(ctx, ids, true)
			batchErr <- err
		}()
		go func() {
			defer wg.Done()
			<-start
			err := store.DeleteTodoById(ctx, victim)
			deleteErr <- err
		}()

		close(start)
		wg.Wait()
		close(batchErr)
		close(deleteErr)

		bErr := <-batchErr
		dErr := <-deleteErr
		if dErr != nil {
			t.Fatalf("round %d: delete victim: %v", round, dErr)
		}

		// The victim must be permanently gone.
		if _, err := store.GetTodoById(ctx, victim); !errors.Is(err, storage.ErrTodoNotFound) {
			t.Fatalf("round %d: victim GetTodoById err = %v, want ErrTodoNotFound", round, err)
		}
		all, err := store.GetTodos(ctx)
		if err != nil {
			t.Fatalf("round %d: GetTodos: %v", round, err)
		}
		for _, todo := range all {
			if todo.Id == victim {
				t.Fatalf("round %d: deleted victim reappeared in list", round)
			}
		}

		// Survivors must be uniform.
		var survivorState *bool
		stateByID := map[string]bool{}
		for _, todo := range all {
			for _, id := range survivors {
				if todo.Id == id {
					stateByID[todo.Id] = todo.Completed
					b := todo.Completed
					if survivorState == nil {
						survivorState = &b
					} else if *survivorState != b {
						t.Fatalf("round %d: survivors mixed states: %v", round, stateByID)
					}
				}
			}
		}
		if len(stateByID) != len(survivors) {
			t.Fatalf("round %d: only %d/%d survivors found", round, len(stateByID), len(survivors))
		}

		// Cross-check the serialization outcome:
		//  - delete first -> batch sees the missing victim and rolls back
		//    (ErrTodoNotFound); survivors keep their seeded false state.
		//  - batch first  -> batch commits all-true, then delete removes the
		//    victim; survivors are all true and the batch succeeded.
		if bErr != nil {
			if !errors.Is(bErr, storage.ErrTodoNotFound) {
				t.Fatalf("round %d: unexpected batch error %v", round, bErr)
			}
			if survivorState == nil || *survivorState != false {
				t.Fatalf("round %d: rolled-back batch left survivors at %v, want all false", round, survivorState)
			}
		} else {
			if survivorState == nil || *survivorState != true {
				t.Fatalf("round %d: committed batch should leave survivors all true, got %v", round, survivorState)
			}
		}
	}
}

// TestConcurrentHTTPBatchesOpposite drives the real HTTP stack (and therefore
// the shared service/storage singleton) with simultaneous opposite batches.
// It is the end-to-end counterpart of TestConcurrentOppositeBatchTargets and
// is run under -race.
func TestConcurrentHTTPBatchesOpposite(t *testing.T) {
	server := newHTTPServer(t)
	base := server.URL

	const n = 30
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		todo := createTodoViaHTTP(t, server, "http-concurrent")
		ids[i] = todo.Id
	}

	const rounds = 6
	const clients = 12
	for round := 0; round < rounds; round++ {
		start := make(chan struct{})
		var wg sync.WaitGroup
		var mu sync.Mutex
		var failed int

		for client := 0; client < clients; client++ {
			target := client%2 == 0
			wg.Add(1)
			go func(target bool) {
				defer wg.Done()
				<-start
				status, data := httpRequest(t, http.MethodPost, base+"/todos/batch", map[string]any{
					"ids":       ids,
					"completed": target,
				})
				mu.Lock()
				defer mu.Unlock()
				if status != http.StatusOK {
					failed++
					t.Errorf("round %d client target=%v: status=%d body=%s", round, target, status, string(data))
				}
			}(target)
		}
		close(start)
		wg.Wait()

		if failed != 0 {
			t.Fatalf("round %d: %d concurrent HTTP batches failed", round, failed)
		}

		status, data := httpRequest(t, http.MethodGet, base+"/todos", nil)
		if status != http.StatusOK {
			t.Fatalf("list after concurrency: status=%d", status)
		}
		todos := decodeTodos(t, data)
		state := map[string]bool{}
		for _, todo := range todos {
			state[todo.Id] = todo.Completed
		}
		var terminal *bool
		for _, id := range ids {
			b, ok := state[id]
			if !ok {
				t.Fatalf("round %d: id %s missing from list", round, id)
			}
			if terminal == nil {
				bb := b
				terminal = &bb
			} else if *terminal != b {
				t.Fatalf("round %d: HTTP final state mixed across ids (terminal=%v, %s=%v)", round, *terminal, id, b)
			}
		}
	}
}

// assertUniformState reads all todos and asserts every id in ids shares one
// completed value; it returns that value.
func assertUniformState(t *testing.T, store *storage.TodoStorage, ids []string, round int) bool {
	t.Helper()
	all, err := store.GetTodos(context.Background())
	if err != nil {
		t.Fatalf("round %d: GetTodos: %v", round, err)
	}
	state := map[string]bool{}
	for _, todo := range all {
		state[todo.Id] = todo.Completed
	}
	var uniform *bool
	for _, id := range ids {
		b, ok := state[id]
		if !ok {
			t.Fatalf("round %d: id %s missing", round, id)
		}
		if uniform == nil {
			bb := b
			uniform = &bb
		} else if *uniform != b {
			t.Fatalf("round %d: non-uniform final state for batch: %s=%v, want %v",
				round, id, b, *uniform)
		}
	}
	return *uniform
}
