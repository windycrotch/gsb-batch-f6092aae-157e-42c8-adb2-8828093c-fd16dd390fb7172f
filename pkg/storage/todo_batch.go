package storage

import (
	"blaze/pkg/models"
	"context"
	"strings"
)

// BatchUpdateTodoStatus atomically transitions every todo whose id is in ids
// to the target completed state. Duplicate ids are collapsed to one entry
// (first occurrence wins for response ordering), so the business rule is
// enforced both at the service layer and at this storage boundary.
//
// The whole check-and-write sequence runs inside a single IMMEDIATE
// transaction on a pinned connection while the process-wide write lock is
// held:
//   - all ids are read first; if any distinct id is missing the transaction
//     is rolled back and ErrTodoNotFound is returned, so no row can be
//     partially changed;
//   - only rows whose current state differs from the target are updated
//     (and their version bumped), so entries already in the target state
//     succeed without producing a write;
//   - the returned slice contains the authoritative post-transition state
//     for every distinct id, in first-occurrence order.
//
// Serializing writers in-process plus BEGIN IMMEDIATE at the SQLite level
// makes concurrent opposite batches converge to exactly one of the committed
// requests' states and makes delete/interleave behavior converge to the
// post-delete terminal state.
func (s *TodoStorage) BatchUpdateTodoStatus(ctx context.Context, rawIDs []string, completed bool) ([]models.Todo, error) {
	ids := dedupePreserveOrder(rawIDs)
	if len(ids) == 0 {
		return nil, ErrTodoNotFound
	}

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	conn, err := s.db.Connx(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()

	// The busy timeout lets cross-process writers wait instead of failing
	// immediately with SQLITE_BUSY; the in-process mutex already prevents
	// contention from this process.
	if _, err := conn.ExecContext(ctx, `PRAGMA busy_timeout = 5000`); err != nil {
		return nil, err
	}

	// Acquire the SQLite write lock up front so the existence check and the
	// subsequent updates form one linearizable critical section.
	if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
		return nil, err
	}

	committed := false
	defer func() {
		if !committed {
			// Detached context: the request context may be cancelled while
			// we still must release the transaction and its locks.
			_, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
		}
	}()

	placeholders := placeholdersFor(len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}

	selectQuery := `SELECT id, title, completed, version
	                FROM todos WHERE id IN (` + placeholders + `)`

	var current []models.Todo
	if err := conn.SelectContext(ctx, &current, selectQuery, args...); err != nil {
		return nil, err
	}

	// id is the PRIMARY KEY, so the number of returned rows equals the
	// number of distinct existing ids. Any shortfall means at least one
	// requested id does not exist: reject the whole batch.
	if len(current) != len(ids) {
		return nil, ErrTodoNotFound
	}

	currentByID := make(map[string]models.Todo, len(current))
	changedSet := make(map[string]struct{}, len(current))
	changed := make([]string, 0, len(current))
	for _, todo := range current {
		currentByID[todo.Id] = todo
		if todo.Completed != completed {
			changed = append(changed, todo.Id)
			changedSet[todo.Id] = struct{}{}
		}
	}

	if len(changed) > 0 {
		updateArgs := make([]any, 0, len(changed)+1)
		updateArgs = append(updateArgs, completed)
		for _, id := range changed {
			updateArgs = append(updateArgs, id)
		}

		updateQuery := `UPDATE todos SET completed = ?, version = version + 1
		                WHERE id IN (` + placeholdersFor(len(changed)) + `)`

		result, err := conn.ExecContext(ctx, updateQuery, updateArgs...)
		if err != nil {
			return nil, err
		}

		affected, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if int(affected) != len(changed) {
			// Unreachable under the IMMEDIATE lock and the existence gate,
			// but never return a silently incomplete batch.
			return nil, ErrTodoNotFound
		}
	}

	if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil {
		return nil, err
	}
	committed = true

	// Build the response from the locked snapshot plus the exact updates we
	// just committed. This avoids a second round-trip and stays identical
	// to a fresh SELECT because the write lock was held for the whole tx.
	result := make([]models.Todo, 0, len(ids))
	for _, id := range ids {
		todo, ok := currentByID[id]
		if !ok {
			return nil, ErrTodoNotFound
		}
		if _, wasChanged := changedSet[id]; wasChanged {
			todo.Completed = completed
			todo.Version++
		}
		result = append(result, todo)
	}
	return result, nil
}

// dedupePreserveOrder returns ids with duplicates removed while keeping the
// order of their first appearance.
func dedupePreserveOrder(ids []string) []string {
	seen := make(map[string]struct{}, len(ids))
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	return result
}

func placeholdersFor(n int) string {
	if n <= 0 {
		return ""
	}
	return strings.Repeat("?,", n-1) + "?"
}
