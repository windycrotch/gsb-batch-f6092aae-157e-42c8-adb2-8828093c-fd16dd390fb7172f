package todobatch_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"blaze/internal/api/services"
	"blaze/pkg/models"
	"blaze/pkg/storage"
)

// TestBatchAllSuccessReturnsLatestStates covers acceptance A1: a fully valid
// batch transitions every row and returns each todo's latest state in the
// requested id order.
func TestBatchAllSuccessReturnsLatestStates(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ids := seedIDs(t, sqlDB, 0, 6, false)
	ctx := context.Background()

	result := mustBatch(t, store, ids, true)

	if len(result) != len(ids) {
		t.Fatalf("result length = %d, want %d", len(result), len(ids))
	}
	for i, todo := range result {
		if todo.Id != ids[i] {
			t.Fatalf("result[%d].Id = %s, want %s (order not preserved)", i, todo.Id, ids[i])
		}
		if !todo.Completed {
			t.Fatalf("result[%d] %s not completed after target=true", i, todo.Id)
		}
		if todo.Version != 1 {
			t.Fatalf("result[%d] version = %d, want 1 (one real write)", i, todo.Version)
		}
	}

	// Reverse transition: un-marking must also work and bump versions.
	result = mustBatch(t, store, ids, false)
	for i, todo := range result {
		if todo.Completed {
			t.Fatalf("result[%d] still completed after target=false", i)
		}
		if todo.Version != 2 {
			t.Fatalf("result[%d] version = %d, want 2", i, todo.Version)
		}
	}

	// The list query must agree with the returned states.
	all, err := store.GetTodos(ctx)
	if err != nil {
		t.Fatalf("GetTodos: %v", err)
	}
	if len(all) != 6 {
		t.Fatalf("GetTodos count = %d, want 6", len(all))
	}
	for _, todo := range all {
		if todo.Completed {
			t.Fatalf("list todo %s unexpectedly completed", todo.Id)
		}
	}
}

// TestBatchDuplicateIDsTreatedAsOne covers A3: repeated ids collapse to a
// single entry, the id is transitioned exactly once and the response has one
// entry per distinct id in first-occurrence order.
func TestBatchDuplicateIDsTreatedAsOne(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ids := seedIDs(t, sqlDB, 100, 3, false) // a, b, c

	duplicated := []string{ids[0], ids[1], ids[0], ids[2], ids[1], ids[0]}
	result := mustBatch(t, store, duplicated, true)

	if len(result) != 3 {
		t.Fatalf("deduplicated result length = %d, want 3", len(result))
	}
	wantOrder := []string{ids[0], ids[1], ids[2]}
	for i, todo := range result {
		if todo.Id != wantOrder[i] {
			t.Fatalf("result order[%d] = %s, want %s", i, todo.Id, wantOrder[i])
		}
		if !todo.Completed || todo.Version != 1 {
			t.Fatalf("todo %s state=%v version=%d, want completed=true version=1",
				todo.Id, todo.Completed, todo.Version)
		}
	}

	// The service-level dedupe helper is the business rule entry point.
	if got := services.DedupeIDs(duplicated); len(got) != 3 || got[0] != ids[0] || got[1] != ids[1] || got[2] != ids[2] {
		t.Fatalf("DedupeIDs = %v, want %v", got, wantOrder)
	}

	// Submitting the same duplicated batch again with the same target must
	// succeed and perform no additional write (version stays 1).
	again := mustBatch(t, store, duplicated, true)
	for _, todo := range again {
		if todo.Version != 1 {
			t.Fatalf("same-target duplicate batch bumped version to %d for %s", todo.Version, todo.Id)
		}
	}
}

// TestBatchMissingIDRejectsEntireBatch covers A2/H1: one unknown id among
// valid ones makes the whole batch fail with ErrTodoNotFound (HTTP 404 at the
// router) and no row is modified.
func TestBatchMissingIDRejectsEntireBatch(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ids := seedIDs(t, sqlDB, 200, 5, false)
	missing := "99999999-9999-4999-8999-999999999999"

	batch := []string{ids[0], ids[1], missing, ids[2], ids[3]}
	_, err := store.BatchUpdateTodoStatus(context.Background(), batch, true)
	if !errors.Is(err, storage.ErrTodoNotFound) {
		t.Fatalf("expected storage.ErrTodoNotFound, got %v", err)
	}

	all, err := store.GetTodos(context.Background())
	if err != nil {
		t.Fatalf("GetTodos: %v", err)
	}
	for _, todo := range all {
		if todo.Completed {
			t.Fatalf("todo %s was partially modified by rejected batch", todo.Id)
		}
		if todo.Version != 0 {
			t.Fatalf("todo %s version = %d after rejected batch, want 0", todo.Id, todo.Version)
		}
	}

	// A batch whose ONLY id is unknown must also reject.
	if _, err := store.BatchUpdateTodoStatus(context.Background(), []string{missing}, true); !errors.Is(err, storage.ErrTodoNotFound) {
		t.Fatalf("single missing id: expected ErrTodoNotFound, got %v", err)
	}
}

// TestBatchSameTargetIsSuccessWithoutWrite verifies the no-extra-write rule:
// a batch targeting the current state returns success with the same state and
// does not bump the row version; in a mixed batch only rows that actually
// change are written.
func TestBatchSameTargetIsSuccessWithoutWrite(t *testing.T) {
	store, sqlDB, _ := newTestStorage(t)
	ids := seedIDs(t, sqlDB, 300, 4, false)

	// First transition false -> true produces exactly one write per row.
	first := mustBatch(t, store, ids, true)
	for _, todo := range first {
		if todo.Version != 1 {
			t.Fatalf("first transition version = %d, want 1", todo.Version)
		}
	}

	// Repeat the identical target: success, but version must remain 1.
	second := mustBatch(t, store, ids, true)
	for _, todo := range second {
		if !todo.Completed {
			t.Fatalf("same-target batch reported completed=false")
		}
		if todo.Version != 1 {
			t.Fatalf("same-target batch wrote again: version = %d, want 1", todo.Version)
		}
	}

	// Move ids[1] back to false (one real write -> version 2); ids[0] stays
	// true at version 1.
	mustBatch(t, store, []string{ids[1]}, false)

	// Mixed batch targeting true: ids[0] is already true (no write, v1),
	// ids[1] flips false -> true (one write, v3).
	mixedResult := mustBatch(t, store, []string{ids[0], ids[1]}, true)
	byID := map[string]models.Todo{}
	for _, todo := range mixedResult {
		byID[todo.Id] = todo
	}
	if byID[ids[0]].Version != 1 {
		t.Fatalf("already-true row version = %d, want 1 (no write)", byID[ids[0]].Version)
	}
	if byID[ids[1]].Version != 3 {
		t.Fatalf("changed row version = %d, want 3", byID[ids[1]].Version)
	}

	// Snapshot versions, then issue an all-false transition (every row
	// changes once) followed by a repeated all-false batch that must not
	// write anything.
	allFalse := mustBatch(t, store, ids, false)
	versionsAfterFlip := map[string]int64{}
	for _, todo := range allFalse {
		versionsAfterFlip[todo.Id] = todo.Version
	}
	for _, id := range ids {
		want := versionsAfterFlip[id]
		if id == ids[1] {
			want = 4 // 3 + 1
		} else {
			want = 2 // 1 + 1
		}
		if versionsAfterFlip[id] != want {
			t.Fatalf("after all-false flip %s version = %d, want %d", id, versionsAfterFlip[id], want)
		}
	}

	repeatFalse := mustBatch(t, store, ids, false)
	for _, todo := range repeatFalse {
		if todo.Version != versionsAfterFlip[todo.Id] {
			t.Fatalf("repeat same-target batch wrote %s: version %d -> %d",
				todo.Id, versionsAfterFlip[todo.Id], todo.Version)
		}
		if todo.Completed {
			t.Fatalf("repeat all-false batch reported completed=true")
		}
	}
}

// TestBatchHTTPContract exercises the real router over HTTP: canonical
// request/response shape, 200 with the state list, duplicate handling, the
// alias path/fields, and 404 for a missing id with zero side effects.
func TestBatchHTTPContract(t *testing.T) {
	server := newHTTPServer(t)
	base := server.URL

	a := createTodoViaHTTP(t, server, "a")
	b := createTodoViaHTTP(t, server, "b")
	c := createTodoViaHTTP(t, server, "c")

	// Canonical batch request -> 200 and one Todo per id.
	status, data := httpRequest(t, http.MethodPost, base+"/todos/batch", map[string]any{
		"ids":       []string{a.Id, b.Id, c.Id},
		"completed": true,
	})
	if status != http.StatusOK {
		t.Fatalf("batch status = %d, body = %s", status, string(data))
	}
	todos := decodeTodos(t, data)
	if len(todos) != 3 {
		t.Fatalf("batch response length = %d, want 3; body=%s", len(todos), string(data))
	}
	for _, todo := range todos {
		if !todo.Completed {
			t.Fatalf("returned todo %s not completed", todo.Id)
		}
	}

	// Duplicate ids in the HTTP payload are de-duplicated in the response.
	status, data = httpRequest(t, http.MethodPost, base+"/todos/batch", map[string]any{
		"ids":       []string{a.Id, a.Id, b.Id},
		"completed": false,
	})
	if status != http.StatusOK {
		t.Fatalf("duplicate batch status = %d, body = %s", status, string(data))
	}
	todos = decodeTodos(t, data)
	if len(todos) != 2 {
		t.Fatalf("duplicate batch response length = %d, want 2", len(todos))
	}
	for _, todo := range todos {
		if todo.Completed {
			t.Fatalf("todo %s should be un-completed", todo.Id)
		}
	}

	// Alias endpoint and alias field names are accepted.
	status, data = httpRequest(t, http.MethodPost, base+"/todos/batch-status", map[string]any{
		"todoIds": []string{c.Id},
		"done":    true,
	})
	if status != http.StatusOK {
		t.Fatalf("alias batch status = %d, body = %s", status, string(data))
	}
	aliasTodos := decodeTodos(t, data)
	if len(aliasTodos) != 1 || !aliasTodos[0].Completed || aliasTodos[0].Id != c.Id {
		t.Fatalf("alias response unexpected: %s", string(data))
	}

	// Missing id -> 404 with the standard error envelope.
	missing := "00000000-0000-4000-8000-000000000042"
	status, data = httpRequest(t, http.MethodPost, base+"/todos/batch", map[string]any{
		"ids":       []string{a.Id, missing, c.Id},
		"completed": true,
	})
	if status != http.StatusNotFound {
		t.Fatalf("missing-id batch status = %d, want 404; body=%s", status, string(data))
	}
	var apiErr struct {
		Title  string `json:"title"`
		Status int    `json:"status"`
	}
	if err := json.Unmarshal(data, &apiErr); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if apiErr.Status != http.StatusNotFound || !strings.Contains(strings.ToLower(apiErr.Title), "notfound") {
		t.Fatalf("error envelope = %+v, want NotFound/404", apiErr)
	}

	// Atomicity over HTTP: a and c must remain in their pre-request state
	// (a=false after the duplicate un-marking; c=true from the alias call).
	status, data = httpRequest(t, http.MethodGet, base+"/todos", nil)
	if status != http.StatusOK {
		t.Fatalf("list status = %d", status)
	}
	listed := decodeTodos(t, data)
	state := map[string]bool{}
	for _, todo := range listed {
		state[todo.Id] = todo.Completed
	}
	if state[a.Id] != false {
		t.Fatalf("a state = %v after rejected batch, want false (rollback)", state[a.Id])
	}
	if state[c.Id] != true {
		t.Fatalf("c state = %v after rejected batch, want true (rollback)", state[c.Id])
	}
	if _, ok := state[b.Id]; !ok {
		t.Fatalf("b missing from list")
	}

	// Invalid payloads -> 400.
	status, data = httpRequest(t, http.MethodPost, base+"/todos/batch", map[string]any{
		"ids":       []string{},
		"completed": true,
	})
	if status != http.StatusBadRequest {
		t.Fatalf("empty ids status = %d, want 400; body=%s", status, string(data))
	}
	status, data = httpRequest(t, http.MethodPost, base+"/todos/batch", map[string]any{
		"completed": true,
	})
	if status != http.StatusBadRequest {
		t.Fatalf("missing ids status = %d, want 400; body=%s", status, string(data))
	}
	status, data = httpRequest(t, http.MethodPost, base+"/todos/batch", "not-json")
	if status != http.StatusBadRequest {
		t.Fatalf("malformed body status = %d, want 400; body=%s", status, string(data))
	}
}

// TestDeleteTodoLifecycle covers single deletion and the post-delete rules:
// delete returns 204, the resource and list no longer contain it, deleting
// again and transitioning it both yield 404.
func TestDeleteTodoLifecycle(t *testing.T) {
	server := newHTTPServer(t)
	base := server.URL

	todo := createTodoViaHTTP(t, server, "to-delete")

	status, data := httpRequest(t, http.MethodDelete, base+"/todos/"+todo.Id, nil)
	if status != http.StatusNoContent {
		t.Fatalf("DELETE status = %d, want 204; body=%s", status, string(data))
	}
	if len(data) != 0 {
		t.Fatalf("DELETE body = %q, want empty", string(data))
	}

	// GET single -> 404.
	status, _ = httpRequest(t, http.MethodGet, base+"/todos/"+todo.Id, nil)
	if status != http.StatusNotFound {
		t.Fatalf("GET deleted todo status = %d, want 404", status)
	}

	// Delete again -> 404.
	status, _ = httpRequest(t, http.MethodDelete, base+"/todos/"+todo.Id, nil)
	if status != http.StatusNotFound {
		t.Fatalf("re-DELETE status = %d, want 404", status)
	}

	// Batch transition over the deleted id -> 404.
	status, data = httpRequest(t, http.MethodPost, base+"/todos/batch", map[string]any{
		"ids":       []string{todo.Id},
		"completed": true,
	})
	if status != http.StatusNotFound {
		t.Fatalf("batch on deleted id status = %d, want 404; body=%s", status, string(data))
	}

	// The deleted row must not reappear in the list.
	status, data = httpRequest(t, http.MethodGet, base+"/todos", nil)
	if status != http.StatusOK {
		t.Fatalf("list status = %d", status)
	}
	for _, listed := range decodeTodos(t, data) {
		if listed.Id == todo.Id {
			t.Fatalf("deleted todo %s reappeared in list", todo.Id)
		}
	}

	// Deleting an unknown id -> 404.
	status, _ = httpRequest(t, http.MethodDelete, base+"/todos/00000000-0000-4000-8000-000000000077", nil)
	if status != http.StatusNotFound {
		t.Fatalf("DELETE unknown status = %d, want 404", status)
	}
}
