// Copyright (c) 2017 Uber Technologies, Inc.
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
// THE SOFTWARE.

package state

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/uber/storagetapper/shutdown"
	"github.com/uber/storagetapper/test"
	"github.com/uber/storagetapper/types"
	"github.com/uber/storagetapper/util"
)

func atomicTestReset(t *testing.T) {
	test.SkipIfNoMySQLAvailable(t)
	// Reset() drops and recreates the whole state database. When test
	// binaries are executed together against the same MySQL instance the
	// recreate can momentarily race another package's reset, so retry a few
	// times instead of failing on a transient "unknown database" error.
	for attempt := 0; attempt < 5; attempt++ {
		if Reset() {
			return
		}
		time.Sleep(time.Duration(attempt+1) * 200 * time.Millisecond)
	}
	t.Fatalf("failed to reset state database after retries")
}

// TestAtomicAutoVersionSerial verifies monotonic, gap-free auto-versioning on
// sequential registrations of the same tuple.
func TestAtomicAutoVersionSerial(t *testing.T) {
	atomicTestReset(t)

	const n = 5
	versions := make(map[int]bool)
	for i := 0; i < n; i++ {
		out, err := RegisterTableAtomically(context.Background(), &RegisterRequest{
			Cluster: "atomic_clst", Service: "atomic_svc", DB: "atomic_db", Table: "atomic_tbl",
			Input: types.InputMySQL, Output: "kafka", OutputFormat: "json", AutoVersion: true,
		})
		require.NoError(t, err)
		require.True(t, out.Created)
		require.False(t, versions[out.Version], "duplicate version %d", out.Version)
		versions[out.Version] = true
	}
	for v := 1; v <= n; v++ {
		require.True(t, versions[v], "missing monotonic version %d", v)
	}

	cnt, err := activeRegistrationCount("atomic_svc", "atomic_clst", "atomic_db", "atomic_tbl", "kafka")
	require.NoError(t, err)
	require.Equal(t, n, cnt)
}

// TestAtomicAutoVersionConcurrent is the core race test: many goroutines
// auto-versioning the same tuple concurrently must produce one active
// registration per version, with no duplicate and no missing versions.
func TestAtomicAutoVersionConcurrent(t *testing.T) {
	atomicTestReset(t)

	const goroutines = 32
	var wg sync.WaitGroup
	wg.Add(goroutines)
	errs := make([]error, goroutines)
	results := make([]*RegistrationOutcome, goroutines)
	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			out, err := RegisterTableAtomically(context.Background(), &RegisterRequest{
				Cluster: "atomic_clst", Service: "atomic_svc", DB: "atomic_db", Table: "atomic_tbl",
				Input: types.InputMySQL, Output: "kafka", OutputFormat: "json", AutoVersion: true,
			})
			errs[i] = err
			results[i] = out
		}(i)
	}
	wg.Wait()

	seen := make(map[int]int)
	for i, err := range errs {
		require.NoError(t, err, "goroutine %d failed", i)
		require.NotNil(t, results[i])
		seen[results[i].Version]++
	}
	require.Len(t, seen, goroutines, "every concurrent request must own a distinct version")
	for v, count := range seen {
		require.Equal(t, 1, count, "version %d assigned %d times", v, count)
	}

	cnt, err := activeRegistrationCount("atomic_svc", "atomic_clst", "atomic_db", "atomic_tbl", "kafka")
	require.NoError(t, err)
	require.Equal(t, goroutines, cnt, "one active row per committed request")
}

// TestAtomicIdempotentMerge verifies that replaying the exact same
// registration merges instead of creating a second row, and never duplicates
// the schema row.
func TestAtomicIdempotentMerge(t *testing.T) {
	atomicTestReset(t)

	req := &RegisterRequest{
		Cluster: "atomic_clst", Service: "atomic_svc", DB: "atomic_db", Table: "merge_tbl",
		Input: types.InputMySQL, Output: "kafka", OutputFormat: "json", Version: 3,
		Schema: &SchemaPublish{Name: "merge_schema", Type: "json", Body: `{"v":1}`},
	}
	out, err := RegisterTableAtomically(context.Background(), req)
	require.NoError(t, err)
	require.True(t, out.Created)
	require.Equal(t, 3, out.Version)

	// Replay the same request several times: must merge, not insert.
	for i := 0; i < 3; i++ {
		out, err = RegisterTableAtomically(context.Background(), req)
		require.NoError(t, err)
		require.True(t, out.Merged, "retry %d should merge", i)
	}

	cnt, err := activeRegistrationCount("atomic_svc", "atomic_clst", "atomic_db", "merge_tbl", "kafka")
	require.NoError(t, err)
	require.Equal(t, 1, cnt)

	var schemaRows int
	require.NoError(t, util.QueryRowSQL(mgr.conn,
		"SELECT COUNT(*) FROM output_schema WHERE name=? AND type=?", "merge_schema", "json").Scan(&schemaRows))
	require.Equal(t, 1, schemaRows, "schema upsert must not create duplicate rows on retry")
}

// TestAtomicConflictSameVersion verifies that two registrations at the same
// explicit version with different content cannot both commit: the second
// gets an ErrConflict and the first content survives.
func TestAtomicConflictSameVersion(t *testing.T) {
	atomicTestReset(t)

	base := func(format string) *RegisterRequest {
		return &RegisterRequest{
			Cluster: "atomic_clst", Service: "atomic_svc", DB: "atomic_db", Table: "conflict_tbl",
			Input: types.InputMySQL, Output: "kafka", OutputFormat: format, Version: 7,
		}
	}

	_, err := RegisterTableAtomically(context.Background(), base("json"))
	require.NoError(t, err)

	_, err = RegisterTableAtomically(context.Background(), base("avro"))
	require.Error(t, err)
	require.True(t, errors.Is(err, ErrConflict), "expected ErrConflict, got %v", err)

	// The conflicting write must not have changed the original content.
	var format string
	require.NoError(t, util.QueryRowSQL(mgr.conn,
		"SELECT output_format FROM registrations WHERE service=? AND cluster=? AND db=? AND table_name=? AND input=? AND output=? AND version=?",
		"atomic_svc", "atomic_clst", "atomic_db", "conflict_tbl", types.InputMySQL, "kafka", 7).Scan(&format))
	require.Equal(t, "json", format)
}

// TestAtomicExtraStepRollback verifies the all-or-nothing guarantee: when an
// extra transactional step (standing in for Kafka offset cleanup) fails, the
// registration and schema rows are rolled back as well.
func TestAtomicExtraStepRollback(t *testing.T) {
	atomicTestReset(t)

	stepErr := errors.New("simulated kafka offset cleanup failure")
	req := &RegisterRequest{
		Cluster: "atomic_clst", Service: "atomic_svc", DB: "atomic_db", Table: "rollback_tbl",
		Input: types.InputMySQL, Output: "kafka", OutputFormat: "json", Version: 1,
		Schema: &SchemaPublish{Name: "rollback_schema", Type: "json", Body: `{}`},
		ExtraSteps: []ExtraTxStep{
			func(tx *sql.Tx) error { return stepErr },
		},
	}

	_, err := RegisterTableAtomically(context.Background(), req)
	require.ErrorIs(t, err, stepErr)

	cnt, err := activeRegistrationCount("atomic_svc", "atomic_clst", "atomic_db", "rollback_tbl", "kafka")
	require.NoError(t, err)
	require.Equal(t, 0, cnt, "registration must roll back when a later step fails")

	var schemaRows int
	require.NoError(t, util.QueryRowSQL(mgr.conn,
		"SELECT COUNT(*) FROM output_schema WHERE name=?", "rollback_schema").Scan(&schemaRows))
	require.Equal(t, 0, schemaRows, "schema must roll back together with the registration")
}

// TestAtomicDeleteDoesNotTouchNewVersion interleaves a version-1 deregistration
// with registrations of versions 1..N and guarantees the newly registered
// higher versions are never soft-deleted by the in-flight delete.
func TestAtomicDeleteDoesNotTouchNewVersion(t *testing.T) {
	atomicTestReset(t)

	const loc = "interleave_tbl"
	reg := func(version int) error {
		_, err := RegisterTableAtomically(context.Background(), &RegisterRequest{
			Cluster: "atomic_clst", Service: "atomic_svc", DB: "atomic_db", Table: loc,
			Input: types.InputMySQL, Output: "kafka", OutputFormat: "json", Version: version,
		})
		return err
	}

	require.NoError(t, reg(1))

	var wg sync.WaitGroup
	wg.Add(2)
	var delErr, regErr error
	go func() {
		defer wg.Done()
		_, delErr = DeregisterTableAtomically(context.Background(), "atomic_clst", "atomic_svc", "atomic_db", loc, types.InputMySQL, "kafka", 1)
	}()
	go func() {
		defer wg.Done()
		for v := 2; v <= 10; v++ {
			if regErr = reg(v); regErr != nil {
				return
			}
		}
	}()
	wg.Wait()
	require.NoError(t, delErr)
	require.NoError(t, regErr)

	// Version 1 must be deleted; versions 2..10 must all survive.
	cnt, err := activeRegistrationCount("atomic_svc", "atomic_clst", "atomic_db", loc, "kafka")
	require.NoError(t, err)
	require.Equal(t, 9, cnt, "only version 1 may have been deleted")
}

// TestAtomicDeregisterIdempotent verifies repeated deletes converge and never
// error when the row is already gone.
func TestAtomicDeregisterIdempotent(t *testing.T) {
	atomicTestReset(t)

	_, err := RegisterTableAtomically(context.Background(), &RegisterRequest{
		Cluster: "atomic_clst", Service: "atomic_svc", DB: "atomic_db", Table: "idem_del_tbl",
		Input: types.InputMySQL, Output: "kafka", OutputFormat: "json", Version: 1,
	})
	require.NoError(t, err)

	for i := 0; i < 3; i++ {
		ok, err := DeregisterTableAtomically(context.Background(), "atomic_clst", "atomic_svc", "atomic_db", "idem_del_tbl", types.InputMySQL, "kafka", 1)
		require.NoError(t, err)
		require.True(t, ok)
	}
	cnt, err := activeRegistrationCount("atomic_svc", "atomic_clst", "atomic_db", "idem_del_tbl", "kafka")
	require.NoError(t, err)
	require.Equal(t, 0, cnt)
}

// TestAtomicShutdownRejection verifies that after the shutdown context is
// cancelled, mutating requests fail explicitly instead of blocking.
func TestAtomicShutdownRejection(t *testing.T) {
	atomicTestReset(t)

	previous := shutdown.Context
	ctx, cancel := context.WithCancel(context.Background())
	SetShutdownContext(ctx)
	cancel()
	// Restore a live context so later tests in the same package are unaffected.
	defer SetShutdownContext(previous)

	_, err := RegisterTableAtomically(context.Background(), &RegisterRequest{
		Cluster: "atomic_clst", Service: "atomic_svc", DB: "atomic_db", Table: "shutdown_tbl",
		Input: types.InputMySQL, Output: "kafka", OutputFormat: "json", Version: 1,
	})
	require.ErrorIs(t, err, ErrShuttingDown)

	_, err = DeregisterTableAtomically(context.Background(), "atomic_clst", "atomic_svc", "atomic_db", "shutdown_tbl", types.InputMySQL, "kafka", 1)
	require.ErrorIs(t, err, ErrShuttingDown)
}

func activeRegistrationCount(svc, cluster, sdb, table, output string) (int, error) {
	var cnt int
	err := util.QueryRowSQL(mgr.conn,
		"SELECT COUNT(*) FROM registrations WHERE service=? AND cluster=? AND db=? AND table_name=? AND input=? AND output=? AND deleted_at IS NULL",
		svc, cluster, sdb, table, types.InputMySQL, output).Scan(&cnt)
	return cnt, err
}
