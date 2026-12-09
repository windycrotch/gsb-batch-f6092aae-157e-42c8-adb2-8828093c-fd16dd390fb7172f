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

package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/uber/storagetapper/shutdown"
	"github.com/uber/storagetapper/state"
	"github.com/uber/storagetapper/types"
	"github.com/uber/storagetapper/util"
)

func itoa(i int) string { return strconv.Itoa(i) }

const (
	atomicSvc   = "atomic_http_svc"
	atomicClst  = "atomic_http_clst"
	atomicDB    = "st_atomic_http_db"
	atomicTable = "table_http_atomic"
)

func atomicTableInit(t *testing.T) {
	tableInit(t)

	// The atomic tests register tables in their own database; create the
	// source tables the schema publisher reads from. Drop/recreate and every
	// DDL is retried because the MySQL data dictionary on Windows can reject
	// statements for a few milliseconds after a DROP DATABASE.
	conn := state.GetDB()
	require.NotNil(t, conn)
	require.True(t, retryExec(t, conn, `DROP DATABASE IF EXISTS `+atomicDB))
	require.True(t, retryExec(t, conn, `CREATE DATABASE `+atomicDB))
	require.True(t, retryExec(t, conn, `CREATE TABLE `+atomicDB+`.`+atomicTable+` (
		field1 BIGINT PRIMARY KEY,
		field2 BIGINT NOT NULL DEFAULT 0
	)`))
	// Latency test rows use per-row table names; create one source table per
	// row up front.
	for i := 0; i < 200; i++ {
		require.True(t, retryExec(t, conn, `CREATE TABLE `+atomicDB+`.`+atomicTable+`_lat_`+itoa(i)+` (
			field1 BIGINT PRIMARY KEY,
			field2 BIGINT NOT NULL DEFAULT 0
		)`))
	}
}

// retryExec runs a DDL statement, retrying on transient MySQL dictionary
// errors (1049 unknown database, 1046 no database selected) observed right
// after DROP DATABASE on Windows.
func retryExec(t *testing.T, conn *sql.DB, query string, args ...interface{}) bool {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		if err := util.ExecSQL(conn, query, args...); err == nil {
			return true
		} else {
			lastErr = err
		}
		time.Sleep(time.Duration(attempt+1) * 200 * time.Millisecond)
	}
	require.NoError(t, lastErr, "query failed after retries: %s", query)
	return false
}

func postJSONAdd(t *testing.T, req tableCmdReq, wantCode int) *httptest.ResponseRecorder {
	body, err := json.Marshal(req)
	require.NoError(t, err)
	r, err := http.NewRequest("POST", "/table", bytes.NewReader(body))
	require.NoError(t, err)
	r.Header.Add("Content-Type", "application/json")
	res := httptest.NewRecorder()
	tableCmd(res, r)
	require.Equal(t, wantCode, res.Code, "body=%s", res.Body.String())
	return res
}

func postFormAdd(t *testing.T, vals url.Values, wantCode int) *httptest.ResponseRecorder {
	r, err := http.NewRequest("POST", "/table", strings.NewReader(vals.Encode()))
	require.NoError(t, err)
	r.Header.Add("Content-Type", "application/x-www-form-urlencoded")
	res := httptest.NewRecorder()
	tableCmd(res, r)
	require.Equal(t, wantCode, res.Code, "body=%s", res.Body.String())
	return res
}

func baseAddReq() tableCmdReq {
	return tableCmdReq{
		Cmd:          "add",
		Cluster:      atomicClst,
		Service:      atomicSvc,
		DB:           atomicDB,
		Table:        atomicTable,
		Input:        types.InputMySQL,
		Output:       "kafka",
		OutputFormat: "json",
	}
}

// TestHTTPAtomicConcurrentAutoVersion exercises the full HTTP stack with many
// concurrent auto-versioned adds. It asserts the end-to-end requirement: one
// active registration per committed request, monotonic unique versions, no
// duplicate rows, and every request succeeds (conflicts are resolved by the
// serialized auto-version assignment).
func TestHTTPAtomicConcurrentAutoVersion(t *testing.T) {
	atomicTableInit(t)

	const goroutines = 24
	var wg sync.WaitGroup
	wg.Add(goroutines)
	codes := make([]int, goroutines)
	for i := 0; i < goroutines; i++ {
		go func(i int) {
			defer wg.Done()
			req := baseAddReq()
			req.AutoVersion = true
			res := postJSONAdd(t, req, http.StatusOK)
			codes[i] = res.Code
		}(i)
	}
	wg.Wait()
	for i, code := range codes {
		require.Equal(t, http.StatusOK, code, "request %d failed", i)
	}

	list := tableCmdReq{Cmd: "list", Service: atomicSvc, Cluster: atomicClst, DB: atomicDB,
		Table: atomicTable, Input: types.InputMySQL, Output: "kafka"}
	res := postJSONList(t, list)

	dec := json.NewDecoder(res.Body)
	versions := make(map[int]bool)
	count := 0
	for {
		var row tableListResponse
		if err := dec.Decode(&row); err != nil {
			break
		}
		count++
		require.False(t, versions[row.Version], "duplicate version %d in list response", row.Version)
		versions[row.Version] = true
	}
	require.Equal(t, goroutines, count)
	for v := 1; v <= goroutines; v++ {
		require.True(t, versions[v], "missing monotonic version %d", v)
	}
}

// TestHTTPAtomicConflictResponse verifies that two same-version adds with
// different content return an explicit 409 Conflict to the loser instead of
// producing two inconsistent rows at the same version.
func TestHTTPAtomicConflictResponse(t *testing.T) {
	atomicTableInit(t)

	first := baseAddReq()
	first.Version = 5
	postJSONAdd(t, first, http.StatusOK)

	second := baseAddReq()
	second.Version = 5
	second.OutputFormat = "avro"
	res := postJSONAdd(t, second, http.StatusConflict)
	require.Contains(t, res.Body.String(), "conflict")

	// Only the first registration's content must exist at version 5.
	list := tableCmdReq{Cmd: "list", Service: atomicSvc, Cluster: atomicClst, DB: atomicDB,
		Table: atomicTable, Input: types.InputMySQL, Output: "kafka", Version: 5}
	res = postJSONList(t, list)
	var row tableListResponse
	require.NoError(t, json.NewDecoder(res.Body).Decode(&row))
	require.Equal(t, "json", row.OutputFormat)
}

// TestHTTPAtomicJSONAndFormParity verifies JSON and form encodings trigger the
// same atomic semantics: both auto-version successfully, each producing one
// unique version, with no duplicated registrations.
func TestHTTPAtomicJSONAndFormParity(t *testing.T) {
	atomicTableInit(t)

	// The form parser normalizes input/output/outputFormat to lower case, so
	// the JSON request uses the same normalized values to target the exact
	// same tuple through both encodings.
	newReq := func() tableCmdReq {
		req := baseAddReq()
		req.Input = strings.ToLower(types.InputMySQL)
		req.Output = strings.ToLower("kafka")
		req.OutputFormat = strings.ToLower("json")
		req.AutoVersion = true
		return req
	}

	// JSON path, auto version.
	postJSONAdd(t, newReq(), http.StatusOK)

	// Form path, same tuple, auto version - must get the next version.
	form := url.Values{}
	form.Set("cmd", "add")
	form.Set("cluster", atomicClst)
	form.Set("service", atomicSvc)
	form.Set("db", atomicDB)
	form.Set("table", atomicTable)
	form.Set("input", strings.ToLower(types.InputMySQL))
	form.Set("output", strings.ToLower("kafka"))
	form.Set("outputFormat", strings.ToLower("json"))
	form.Set("autoVersion", "true")
	postFormAdd(t, form, http.StatusOK)

	// Replaying an explicit-version form request must merge rather than
	// create another row (auto-version requests intentionally allocate a new
	// version on every call, so the merge check uses a fixed version).
	mergeForm := url.Values{}
	mergeForm.Set("cmd", "add")
	mergeForm.Set("cluster", atomicClst)
	mergeForm.Set("service", atomicSvc)
	mergeForm.Set("db", atomicDB)
	mergeForm.Set("table", atomicTable)
	mergeForm.Set("input", strings.ToLower(types.InputMySQL))
	mergeForm.Set("output", strings.ToLower("kafka"))
	mergeForm.Set("outputFormat", strings.ToLower("json"))
	mergeForm.Set("version", "2")
	postFormAdd(t, mergeForm, http.StatusOK)
	postFormAdd(t, mergeForm, http.StatusOK)

	list := tableCmdReq{Cmd: "list", Service: atomicSvc, Cluster: atomicClst, DB: atomicDB,
		Table: atomicTable, Input: types.InputMySQL, Output: "kafka"}
	res := postJSONList(t, list)
	dec := json.NewDecoder(res.Body)
	versions := make(map[int]int)
	count := 0
	for {
		var row tableListResponse
		if err := dec.Decode(&row); err != nil {
			break
		}
		count++
		versions[row.Version]++
	}
	require.Equal(t, 2, count, "explicit-version form replay must merge, not insert a third row")
	require.Equal(t, 1, versions[1])
	require.Equal(t, 1, versions[2])
}

// TestHTTPAtomicDeleteAddInterleave verifies at the HTTP level that a delete
// racing concurrent adds never removes a newly committed higher version.
func TestHTTPAtomicDeleteAddInterleave(t *testing.T) {
	atomicTableInit(t)

	first := baseAddReq()
	first.Version = 1
	postJSONAdd(t, first, http.StatusOK)

	var wg sync.WaitGroup
	wg.Add(2)
	var delOK, addOK bool
	var mu sync.Mutex
	go func() {
		defer wg.Done()
		del := baseAddReq()
		del.Cmd = "del"
		del.Version = 1
		body, _ := json.Marshal(del)
		r, _ := http.NewRequest("POST", "/table", bytes.NewReader(body))
		r.Header.Add("Content-Type", "application/json")
		res := httptest.NewRecorder()
		tableCmd(res, r)
		mu.Lock()
		delOK = res.Code == http.StatusOK
		mu.Unlock()
	}()
	go func() {
		defer wg.Done()
		ok := true
		for v := 2; v <= 6; v++ {
			req := baseAddReq()
			req.Version = v
			res := postJSONAdd(t, req, http.StatusOK)
			if res.Code != http.StatusOK {
				ok = false
			}
		}
		mu.Lock()
		addOK = ok
		mu.Unlock()
	}()
	wg.Wait()
	require.True(t, delOK)
	require.True(t, addOK)

	list := tableCmdReq{Cmd: "list", Service: atomicSvc, Cluster: atomicClst, DB: atomicDB,
		Table: atomicTable, Input: types.InputMySQL, Output: "kafka"}
	res := postJSONList(t, list)
	dec := json.NewDecoder(res.Body)
	versions := make(map[int]bool)
	for {
		var row tableListResponse
		if err := dec.Decode(&row); err != nil {
			break
		}
		versions[row.Version] = true
	}
	require.Len(t, versions, 5, "versions 2..6 must survive the racing delete of version 1")
	for v := 2; v <= 6; v++ {
		require.True(t, versions[v])
	}
}

// TestHTTPListLatency enforces the list endpoint latency budget: P95 under
// 200ms and P99 under 400ms with 200 registrations and a page size of 25.
func TestHTTPListLatency(t *testing.T) {
	atomicTableInit(t)

	// Prepare 200 distinct registrations directly, then exercise the same
	// paginated query the HTTP handler uses. Each tuple gets a unique table
	// name so the unique (service, cluster, db, table, input, output,
	// version) key is distinct for every row.
	const total = 200
	const pageSize = 25
	for i := 0; i < total; i++ {
		req := baseAddReq()
		req.Table = atomicTable + "_lat_" + itoa(i)
		req.Version = 1
		postJSONAdd(t, req, http.StatusOK)
	}

	const samples = 60
	latencies := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		offset := int64((i % (total / pageSize)) * pageSize)
		// Filter only on the dimensions shared by all 200 rows so every page
		// returns exactly pageSize entries.
		list := tableCmdReq{Cmd: "list", Service: atomicSvc, Cluster: atomicClst, DB: atomicDB,
			Input: types.InputMySQL, Output: "kafka",
			Offset: offset, Limit: pageSize}
		start := time.Now()
		res := postJSONList(t, list)
		latencies = append(latencies, time.Since(start))

		dec := json.NewDecoder(res.Body)
		rows := 0
		for {
			var row tableListResponse
			if err := dec.Decode(&row); err != nil {
				break
			}
			rows++
		}
		require.Equal(t, pageSize, rows)
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	n := samples
	idx95 := int(float64(n-1) * 0.95)
	idx99 := int(float64(n-1) * 0.99)
	p95 := latencies[idx95]
	p99 := latencies[idx99]
	max := latencies[len(latencies)-1]
	t.Logf("list latency: p95=%v p99=%v max=%v", p95, p99, max)
	require.Less(t, p95, 200*time.Millisecond, "P95 must not exceed 200ms")
	require.Less(t, p99, 400*time.Millisecond, "P99 must not exceed 400ms")
}

// TestShutdownInFlightBound verifies that a registration in flight when the
// shutdown context fires completes or fails explicitly within the five second
// graceful-shutdown budget, instead of blocking on row locks.
func TestShutdownInFlightBound(t *testing.T) {
	atomicTableInit(t)

	previous := shutdown.Context
	ctx, cancel := context.WithCancel(context.Background())
	state.SetShutdownContext(ctx)
	defer state.SetShutdownContext(previous)

	done := make(chan error, 1)
	go func() {
		_, err := state.RegisterTableAtomically(context.Background(), &state.RegisterRequest{
			Cluster: atomicClst, Service: atomicSvc, DB: atomicDB, Table: atomicTable + "_inflight",
			Input: types.InputMySQL, Output: "kafka", OutputFormat: "json", Version: 1,
		})
		done <- err
	}()

	// Give the goroutine a moment to enter the transaction, then fire shutdown.
	time.Sleep(50 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		// Either the request committed before the signal or it failed
		// explicitly with ErrShuttingDown; both are acceptable. A hang is not.
		if err != nil {
			require.ErrorIs(t, err, state.ErrShuttingDown)
		}
	case <-time.After(shutdownTimeout + 2*time.Second):
		t.Fatalf("in-flight registration did not finish within the shutdown budget")
	}
}

func postJSONList(t *testing.T, req tableCmdReq) *httptest.ResponseRecorder {
	body, err := json.Marshal(req)
	require.NoError(t, err)
	r, err := http.NewRequest("POST", "/table", bytes.NewReader(body))
	require.NoError(t, err)
	r.Header.Add("Content-Type", "application/json")
	res := httptest.NewRecorder()
	tableCmd(res, r)
	require.Equal(t, http.StatusOK, res.Code, "body=%s", res.Body.String())
	return res
}

// TestHTTPAtomicShutdownRejectsNewWrites verifies that once the shutdown
// context fires, add/del requests fail explicitly rather than hanging or
// returning success without persisting.
func TestHTTPAtomicShutdownRejectsNewWrites(t *testing.T) {
	atomicTableInit(t)

	previous := shutdown.Context
	ctx, cancel := context.WithCancel(context.Background())
	state.SetShutdownContext(ctx)
	cancel()
	defer state.SetShutdownContext(previous)

	req := baseAddReq()
	req.Version = 9
	body, _ := json.Marshal(req)
	r, _ := http.NewRequest("POST", "/table", bytes.NewReader(body))
	r.Header.Add("Content-Type", "application/json")
	res := httptest.NewRecorder()
	tableCmd(res, r)
	require.Equal(t, http.StatusServiceUnavailable, res.Code)

	// Nothing must have been persisted.
	registered, err := state.TableRegistered(atomicSvc, atomicClst, atomicDB, atomicTable, types.InputMySQL, "kafka", 9, false)
	require.NoError(t, err)
	require.False(t, registered)
}
