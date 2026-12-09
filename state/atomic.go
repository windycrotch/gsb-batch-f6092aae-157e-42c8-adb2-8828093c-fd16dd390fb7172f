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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/pkg/errors"
	"github.com/uber/storagetapper/log"
	"github.com/uber/storagetapper/types"
	"github.com/uber/storagetapper/util"
)

// Sentinel errors returned by the atomic registration API. Callers (HTTP
// handlers) map these onto the appropriate response codes.
var (
	// ErrConflict means a concurrent registration already owns the target
	// (service, cluster, db, table, input, output, version) tuple with
	// different content. The caller may retry the request; auto-versioned
	// retries converge onto the next free version.
	ErrConflict = errors.New("registration conflict")

	// ErrShuttingDown means the process is terminating and no new mutating
	// requests are accepted.
	ErrShuttingDown = errors.New("server is shutting down")
)

// ConflictError wraps ErrConflict with a human readable explanation.
type ConflictError struct {
	reason string
}

func (e *ConflictError) Error() string {
	return ErrConflict.Error() + ": " + e.reason
}

// Is makes errors.Is(err, ErrConflict) work for wrapped conflict errors.
func (e *ConflictError) Is(target error) bool {
	return target == ErrConflict
}

func newConflictError(format string, args ...interface{}) error {
	return &ConflictError{reason: errors.Errorf(format, args...).Error()}
}

// SchemaPublish carries the output schema which must be persisted atomically
// with the registration. The schema is produced outside of the transaction
// (it requires reading the source table), but every write performed inside
// the transaction is idempotent, so a retried transaction never leaves a
// duplicate schema row behind.
type SchemaPublish struct {
	// Name is the output schema name (name, type) forms the primary key of
	// output_schema.
	Name string
	// Type is the output format (avro, json, ...), part of the primary key.
	Type string
	// Body is the serialized schema.
	Body string
}

// SchemaBody is a schema whose final name depends on the resolved version.
// Auto-versioned registrations only learn their version inside the serialized
// transaction, so the body (which is version-independent) is prepared
// beforehand while the name is resolved inside the transaction via NameFor.
type SchemaBody struct {
	// Type is the output format, part of the output_schema primary key.
	Type string
	// Body is the serialized schema.
	Body string
	// NameFor returns the schema name for the given version. It must be a
	// pure, fast, non-blocking computation.
	NameFor func(version int) (string, error)
}

// ExtraTxStep is an additional idempotent operation that must participate in
// the same atomic transaction as the registration (e.g. deleting stale Kafka
// consumer offsets). It must be safe to execute more than once, because the
// surrounding transaction may be retried after a deadlock or lock timeout.
type ExtraTxStep func(tx *sql.Tx) error

// RegisterRequest is the full description of an atomic table registration.
type RegisterRequest struct {
	Cluster      string
	Service      string
	DB           string
	Table        string
	Input        string
	Output       string
	OutputFormat string
	Params       string
	// Version is the explicitly requested version. It is ignored when
	// AutoVersion is true.
	Version int
	// AutoVersion assigns the next monotonic version for the tuple inside
	// the serialized transaction, eliminating the read-then-write race in
	// the previous MAX(version)+1 implementation.
	AutoVersion bool
	// Schema, when non-nil, is upserted into output_schema in the same
	// transaction. Use it when the schema name is already known.
	Schema *SchemaPublish
	// SchemaBody, when non-nil, is used instead of Schema for auto-versioned
	// requests whose schema name depends on the version resolved inside the
	// transaction.
	SchemaBody *SchemaBody
	// ExtraSteps are executed inside the transaction after all state writes.
	ExtraSteps []ExtraTxStep
}

// resolveSchema returns the schema publish to upsert for the request, now that
// the final version is known.
func (req *RegisterRequest) resolveSchema() (*SchemaPublish, error) {
	if req.Schema != nil {
		return req.Schema, nil
	}
	if req.SchemaBody != nil {
		name, err := req.SchemaBody.NameFor(req.Version)
		if err != nil {
			return nil, err
		}
		return &SchemaPublish{Name: name, Type: req.SchemaBody.Type, Body: req.SchemaBody.Body}, nil
	}
	return nil, nil
}

// RegistrationOutcome reports what an atomic registration did.
type RegistrationOutcome struct {
	Version int
	// Created is true when a new registration row was inserted or a
	// soft-deleted row was reactivated.
	Created bool
	// Merged is true when an identical active registration already existed
	// and the request was merged into it without any write.
	Merged bool
}

// txShutdownCtx is the process-wide shutdown context. The server wires it to
// shutdown.InitiatedCh(). BeginTx fails fast once it is cancelled. It is
// stored in an atomic.Value so tests can replace it without restarting the
// process.
var txShutdownCtx atomic.Value

// SetShutdownContext installs the context whose cancellation means the process
// is shutting down. It may be called more than once (tests use that to restore
// a live context after exercising the shutdown path).
func SetShutdownContext(ctx context.Context) {
	if ctx != nil {
		txShutdownCtx.Store(ctx)
	}
}

func loadShutdownCtx() context.Context {
	if v := txShutdownCtx.Load(); v != nil {
		return v.(context.Context)
	}
	return nil
}

func checkShutdown() error {
	ctx := loadShutdownCtx()
	if ctx != nil {
		select {
		case <-ctx.Done():
			return ErrShuttingDown
		default:
		}
	}
	return nil
}

// tupleLocks serializes in-process registration/deregistration mutations.
//
// A single mutex is used deliberately: these endpoints are admin operations
// with a low write rate, and one lock removes every possibility of
// self-deadlock between exact tuple registrations and wildcard (empty
// component) deregistrations whose row ranges overlap. Cross-process and
// cross-instance serialization is still provided by the InnoDB next-key/gap
// locks taken inside every transaction, so correctness does not depend on
// this in-process lock.
var mutationMu sync.Mutex

// withMutationLock runs fn while holding the process-wide mutation lock.
func withMutationLock(fn func() error) error {
	mutationMu.Lock()
	defer mutationMu.Unlock()
	return fn()
}

// withTupleLock runs fn while holding the process-wide mutation lock. The
// tuple arguments document which registration the caller mutates; all tuple
// shards share one lock by design (see mutationMu).
func withTupleLock(_, _, _, _, _, _ string, fn func() error) error {
	return withMutationLock(fn)
}

// beginTx starts a context-aware transaction. The request context is honored
// when supplied, otherwise the installed shutdown context is used. The
// returned cancel function must be invoked when the transaction ends so that
// the derived context (and its watching goroutine) does not leak.
func beginTx(ctx context.Context) (*sql.Tx, context.CancelFunc, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithCancel(ctx)
	if shutdownCtx := loadShutdownCtx(); shutdownCtx != nil {
		// Cancel the transaction as soon as either the request is done or the
		// process starts shutting down.
		go func() {
			select {
			case <-shutdownCtx.Done():
				cancel()
			case <-ctx.Done():
			}
		}()
	}
	tx, err := mgr.conn.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		cancel()
		return nil, nil, err
	}
	return tx, cancel, nil
}

// runWithRetry re-runs fn after InnoDB deadlock / lock-wait timeouts. Every
// operation inside fn must be idempotent.
func runWithRetry(fn func() error) error {
	var err error
	for i := 0; i < trxRetryCount; i++ {
		if err = checkShutdown(); err != nil {
			return err
		}
		if err = fn(); err == nil {
			return nil
		}
		if !isRetriableErr(err) {
			return err
		}
		log.Warnf("Retrying transaction after retriable error (attempt %d/%d): %v", i+1, trxRetryCount, err)
	}
	return err
}

type registrationRow struct {
	id           int64
	version      int
	outputFormat string
	params       string
	deleted      bool
}

// lockRegistrationTuple takes a next-key lock on every registration row
// matching the tuple (including soft-deleted ones). When no row exists yet,
// InnoDB takes a gap lock on the unique index, which blocks concurrent
// inserts of the same tuple until the transaction commits.
func lockRegistrationTuple(tx *sql.Tx, svc, cluster, sdb, table, input, output string) ([]registrationRow, error) {
	rows, err := util.QueryTxSQL(tx, "SELECT id, version, output_format, params, deleted_at IS NOT NULL "+
		"FROM registrations WHERE service=? AND cluster=? AND db=? AND table_name=? AND input=? AND output=? FOR UPDATE",
		svc, cluster, sdb, table, input, output)
	if err != nil {
		return nil, err
	}
	defer func() { log.E(rows.Close()) }()

	res := make([]registrationRow, 0)
	for rows.Next() {
		var r registrationRow
		if err = rows.Scan(&r.id, &r.version, &r.outputFormat, &r.params, &r.deleted); err != nil {
			return nil, err
		}
		res = append(res, r)
	}
	return res, rows.Err()
}

func nextAutoVersion(rows []registrationRow) int {
	max := 0
	for _, r := range rows {
		if r.version > max {
			max = r.version
		}
	}
	return max + 1
}

func paramsEqual(a, b string) bool {
	return normalizeParams(a) == normalizeParams(b)
}

// normalizeParams treats "", "{}" and semantically equivalent empty JSON
// parameter blobs as the same content for conflict detection.
func normalizeParams(p string) string {
	p = strings.TrimSpace(p)
	if p == "" || p == "{}" {
		return "{}"
	}
	return p
}

// contentEqual reports whether an existing registration carries exactly the
// content requested by req (at the resolved version).
func contentEqual(existing registrationRow, outputFormat, params string) bool {
	return existing.outputFormat == outputFormat && paramsEqual(existing.params, params)
}

// upsertRegistration inserts a new registration row or reactivates a
// soft-deleted one with the requested content.
func upsertRegistration(tx *sql.Tx, req *RegisterRequest) error {
	params := req.Params
	if params == "" {
		params = "{}"
	}
	return util.ExecTxSQL(tx, "INSERT INTO registrations(cluster, service, db, table_name, input, output, version, output_format, params) "+
		"VALUES(?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE deleted_at=NULL,snapshotted_at=NULL,need_snapshot=0,output_format=?,params=?,sync_state=?",
		req.Cluster, req.Service, req.DB, req.Table, req.Input, req.Output, req.Version, req.OutputFormat, params,
		req.OutputFormat, params, regStateUnsynced)
}

func upsertOutputSchemaTx(tx *sql.Tx, s *SchemaPublish) error {
	return util.ExecTxSQL(tx, "INSERT INTO output_schema(name,type,schema_body) VALUES(?,?,?) "+
		"ON DUPLICATE KEY UPDATE schema_body=VALUES(schema_body)", s.Name, s.Type, s.Body)
}

func registerInTx(ctx context.Context, req *RegisterRequest) (*RegistrationOutcome, error) {
	tx, cancel, err := beginTx(ctx)
	if err != nil {
		return nil, err
	}
	defer cancel()
	defer func() { _ = tx.Rollback() }()

	rows, err := lockRegistrationTuple(tx, req.Service, req.Cluster, req.DB, req.Table, req.Input, req.Output)
	if err != nil {
		return nil, err
	}

	out := &RegistrationOutcome{Version: req.Version}

	if req.AutoVersion {
		out.Version = nextAutoVersion(rows)
		req.Version = out.Version
	}

	// Conflict / idempotency evaluation against the now-locked tuple.
	for _, r := range rows {
		if r.version != req.Version || r.deleted {
			continue
		}
		if contentEqual(r, req.OutputFormat, req.Params) {
			// Identical active registration: idempotent merge. Still make
			// sure the schema and extra steps converge, because an earlier
			// attempt may have failed between them.
			schemaPub, e := req.resolveSchema()
			if e != nil {
				return nil, e
			}
			if schemaPub != nil {
				if err = upsertOutputSchemaTx(tx, schemaPub); err != nil {
					return nil, err
				}
			}
			for _, step := range req.ExtraSteps {
				if err = step(tx); err != nil {
					return nil, err
				}
			}
			if err = tx.Commit(); err != nil {
				return nil, err
			}
			out.Merged = true
			return out, nil
		}
		return nil, newConflictError("version %d for (%s,%s,%s,%s,%s,%s) already registered with different content",
			req.Version, req.Service, req.Cluster, req.DB, req.Table, req.Input, req.Output)
	}

	// No active row at the requested version. A soft-deleted row with the
	// same explicit version is reactivated by the idempotent upsert below;
	// otherwise a new row is inserted. For auto-version requests the version
	// was just allocated as one greater than every existing (including
	// soft-deleted) version, so it can never collide.
	if err = upsertRegistration(tx, req); err != nil {
		if isDuplicateKeyErr(err) {
			// Another process won the race for this version; surface a
			// conflict so the caller can retry (auto-version converges).
			return nil, newConflictError("version %d taken by concurrent registration", req.Version)
		}
		return nil, err
	}
	out.Created = true

	schemaPub, err := req.resolveSchema()
	if err != nil {
		return nil, err
	}
	if schemaPub != nil {
		if err = upsertOutputSchemaTx(tx, schemaPub); err != nil {
			return nil, err
		}
	}

	for _, step := range req.ExtraSteps {
		if err = step(tx); err != nil {
			return nil, err
		}
	}

	if err = tx.Commit(); err != nil {
		if isDuplicateKeyErr(err) {
			return nil, newConflictError("version %d taken by concurrent registration", req.Version)
		}
		return nil, err
	}
	return out, nil
}

// RegisterTableAtomically performs the registration together with all of its
// side effects (output schema upsert, Kafka offset cleanup, ...) inside a
// single serialized transaction. Either every change commits or none of them
// does, and retrying the same request converges to one registration row and
// one schema row.
func RegisterTableAtomically(ctx context.Context, req *RegisterRequest) (*RegistrationOutcome, error) {
	cluster, svc, sdb, table := SanitizeRegParams(req.Cluster, req.Service, req.DB, req.Table, req.Input)
	req.Cluster, req.Service, req.DB, req.Table = cluster, svc, sdb, table

	if !ValidateRegistration(req.Service, req.DB, req.Table, req.Input, req.Output, req.Version) {
		return nil, errors.New("invalid registration request")
	}

	var out *RegistrationOutcome
	err := withTupleLock(req.Service, req.Cluster, req.DB, req.Table, req.Input, req.Output, func() error {
		return runWithRetry(func() error {
			var e error
			out, e = registerInTx(ctx, req)
			return e
		})
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// regCondEntry is one equality condition on a registrations column. Empty
// values are skipped so that wildcard ("*"/"") deregistration requests match
// every row of that dimension, matching the historical SQL semantics.
type regCondEntry struct {
	col string
	val string
}

// deregConds builds the sanitized equality conditions for a (possibly
// wildcarded) deregistration request.
func deregConds(svc, cluster, sdb, table, input, output string, version int) []regCondEntry {
	conds := make([]regCondEntry, 0, 7)
	add := func(col, val string) {
		if val != "" {
			conds = append(conds, regCondEntry{col: col, val: val})
		}
	}
	add("service", svc)
	add("cluster", cluster)
	add("db", sdb)
	add("table_name", table)
	add("input", input)
	add("output", output)
	// version has no wildcard meaning: zero is a valid version. It is always
	// part of the condition, matching the historical behavior.
	conds = append(conds, regCondEntry{col: "version", val: strconv.Itoa(version)})
	return conds
}

func buildDeregWhere(conds []regCondEntry) (string, []interface{}) {
	var sb strings.Builder
	args := make([]interface{}, 0, len(conds))
	for i, c := range conds {
		if i > 0 {
			sb.WriteString(" AND ")
		}
		sb.WriteString(c.col)
		sb.WriteString("=?")
		args = append(args, c.val)
	}
	return sb.String(), args
}

// DeregisterTableAtomically soft-deletes the matching registration inside a
// transaction that takes the same tuple lock as RegisterTableAtomically, so a
// concurrent registration of a new version can never be deleted by an in-flight
// delete that was evaluated before the registration committed. Empty/wildcard
// tuple components match every row of that dimension.
func DeregisterTableAtomically(ctx context.Context, cluster, svc, sdb, table, input, output string, version int) (bool, error) {
	cluster, svc, sdb, table = SanitizeRegParams(cluster, svc, sdb, table, input)

	// Deregistration supports wildcard ("*"/"") tuple components, so only the
	// dimensions with no wildcard meaning are validated strictly.
	if input != types.InputMySQL {
		return false, errors.New("incorrect input type for deregistration")
	}
	if svc == "" {
		return false, errors.New("service name is required for deregistration")
	}
	if output == "" {
		return false, errors.New("output type is required for deregistration")
	}

	conds := deregConds(svc, cluster, sdb, table, input, output, version)
	where, args := buildDeregWhere(conds)

	// The process-wide mutation lock serializes this delete against all
	// registrations, including wildcard deletes whose ranges overlap exact
	// tuple inserts. Cross-process serialization still comes from the
	// InnoDB next-key/gap locks taken inside the transaction.
	err := withMutationLock(func() error {
		return runWithRetry(func() error {
			if e := checkShutdown(); e != nil {
				return e
			}
			tx, cancelTx, e := beginTx(ctx)
			if e != nil {
				return e
			}
			defer cancelTx()
			defer func() { _ = tx.Rollback() }()

			// Lock the matching rows first (gap/next-key locks also block
			// concurrent inserts into the same index range), so any
			// registration racing this delete has committed before the
			// UPDATE runs and cannot be soft-deleted afterwards.
			var dummy int64
			if e = util.QueryTxRowSQL(tx, "SELECT COUNT(1) FROM registrations WHERE "+where+" FOR UPDATE", args...).Scan(&dummy); e != nil {
				return e
			}

			// Idempotent: rows already soft-deleted stay deleted; retries of
			// the same request converge to the same state.
			if e = util.ExecTxSQL(tx, "UPDATE registrations SET deleted_at=CURRENT_TIMESTAMP, sync_state=? "+
				"WHERE "+where+" AND deleted_at IS NULL", append([]interface{}{regStateUnsynced}, args...)...); e != nil {
				return e
			}
			return tx.Commit()
		})
	})
	if err != nil {
		return false, err
	}
	log.Infof("Deregisteration successful, service: %v, cluster: %v, DB: %v, table: %v, input: %v, output: %v, version: %v",
		svc, cluster, sdb, table, input, output, version)
	return true, nil
}
