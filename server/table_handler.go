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
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/uber/storagetapper/config"
	"github.com/uber/storagetapper/db"
	"github.com/uber/storagetapper/encoder"
	"github.com/uber/storagetapper/log"
	"github.com/uber/storagetapper/pipe"
	"github.com/uber/storagetapper/schema"
	"github.com/uber/storagetapper/state"
	"github.com/uber/storagetapper/types"
)

type tableCmdReq struct {
	Cmd           string
	Cluster       string
	Service       string
	DB            string
	Table         string
	Input         string
	Output        string
	OutputFormat  string
	Offset        int64
	Limit         int64
	Filter        string
	Type          string //if set to state list shards, registrations otherwise
	PublishSchema string
	Params        string
	Version       int
	CreateTopic   bool
	AutoVersion   bool
}

// conflictStatusCode is returned for concurrent registration conflicts. The
// remaining failures keep the historical 500 mapping.
const conflictStatusCode = http.StatusConflict

// buildSchemaBody reads the source table schema and prepares the version
// independent schema body. The final name is resolved inside the atomic
// transaction once the version is known, which keeps schema publication part
// of the same transaction as the registration itself.
func buildSchemaBody(t *tableCmdReq) (*state.SchemaBody, error) {
	avroSchema, err := schema.ConvertToAvro(&db.Loc{Cluster: t.Cluster, Service: t.Service, Name: t.DB}, t.Table, t.Input, t.OutputFormat)
	if err != nil {
		return nil, err
	}
	body := string(avroSchema)
	return &state.SchemaBody{
		Type: t.OutputFormat,
		Body: body,
		NameFor: func(version int) (string, error) {
			return encoder.GetOutputSchemaName(t.Service, t.DB, t.Table, t.Input, t.Output, version)
		},
	}, nil
}

// createKafkaTopics creates the changelog/output Kafka topics when requested.
// Topic creation must finish before the state transaction commits, because it
// cannot be rolled back; it is idempotent so a retried request converges.
func createKafkaTopics(t *tableCmdReq, now time.Time) error {
	if !t.CreateTopic || t.Output != "kafka" {
		return nil
	}
	changelog, err := config.Get().GetChangelogTopicName(t.Service, t.DB, t.Table, t.Input, "kafka", t.Version, now)
	if err != nil {
		return err
	}
	if err = createKafkaTopic(changelog, t.Input, t.Service, t.DB, t.Table); err != nil {
		return err
	}
	output, err := config.Get().GetOutputTopicName(t.Service, t.DB, t.Table, t.Input, "kafka", t.Version, now)
	if err != nil {
		return err
	}
	return createKafkaTopic(output, t.Input, t.Service, t.DB, t.Table)
}

func handleAddCmd(r *http.Request, t *tableCmdReq) error {
	fillSQLFormat(t)

	if !checkSQLFormat(t.Output, t.OutputFormat) {
		return fmt.Errorf("incompatible output format. MySQL, Postgres, ClickHouse outputs only support SQL output format")
	}
	if t.Params != "" {
		v := &config.TableParams{}
		if err := json.Unmarshal([]byte(t.Params), v); err != nil {
			return fmt.Errorf("invalid table params value: %v", err)
		}
	}

	now := time.Now()

	// The changelog topic name is version independent for auto-versioned
	// requests because the default template only renders the version when it
	// is non-zero; auto-version keeps Version=0 until the transaction assigns
	// it, matching the historical behavior. Resolve it once so every retry
	// cleans up the very same offsets.
	changelogTopic, err := config.Get().GetChangelogTopicName(t.Service, t.DB, t.Table, t.Input, t.Output, t.Version, now)
	if err != nil {
		return err
	}

	// Read and convert the source table schema before opening the state
	// transaction. The write itself is an idempotent upsert inside the
	// transaction, keyed by the version resolved there.
	var schemaBody *state.SchemaBody
	if t.PublishSchema != "" && t.Input == types.InputMySQL {
		schemaBody, err = buildSchemaBody(t)
		if err != nil {
			return err
		}
	}

	if err = createKafkaTopics(t, now); err != nil {
		return err
	}

	req := &state.RegisterRequest{
		Cluster:      t.Cluster,
		Service:      t.Service,
		DB:           t.DB,
		Table:        t.Table,
		Input:        t.Input,
		Output:       t.Output,
		OutputFormat: t.OutputFormat,
		Params:       t.Params,
		Version:      t.Version,
		AutoVersion:  t.AutoVersion,
		SchemaBody:   schemaBody,
		ExtraSteps: []state.ExtraTxStep{
			// Old consumer offsets must not survive a re-registration; the
			// cleanup joins the same transaction as the registration itself.
			func(tx *sql.Tx) error { return pipe.DeleteKafkaOffsetsTx(tx, changelogTopic) },
		},
	}

	out, err := state.RegisterTableAtomically(r.Context(), req)
	if err != nil {
		return err
	}
	t.Version = out.Version

	log.Infof("Table registration committed: service=%v cluster=%v db=%v table=%v input=%v output=%v version=%v merged=%v",
		t.Service, t.Cluster, t.DB, t.Table, t.Input, t.Output, t.Version, out.Merged)
	return nil
}

func handleDelCmd(r *http.Request, t *tableCmdReq) error {
	ok, err := state.DeregisterTableAtomically(r.Context(), t.Cluster, t.Service, t.DB, t.Table, t.Input, t.Output, t.Version)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("error deregistering table")
	}
	return nil
}

type tableListResponse struct {
	Cluster       string    `json:"cluster"`
	Service       string    `json:"service"`
	DB            string    `json:"db"`
	Table         string    `json:"table"`
	Input         string    `json:"input"`
	Output        string    `json:"output"`
	Version       int       `json:"version"`
	OutputFormat  string    `json:"outputFormat"`
	SnapshottedAt time.Time `json:"snapshottedAt"`
	NeedSnapshot  bool      `json:"needSnapshot"`
	CreatedAt     time.Time `json:"createdAt"`
	UpdatedAt     time.Time `json:"updatedAt"`
	Params        string    `json:"params,omitempty"`
}

func checkSQLFormat(output, format string) bool {
	return output != "postgres" && output != "mysql" && output != "clickhouse" || ((output == "postgres" || output == "mysql") && strings.HasPrefix(format, "ansisql")) || ((output == "mysql" || output == "clickhouse") && strings.HasPrefix(format, "mysql"))
}

func fillSQLFormat(t *tableCmdReq) {
	if t.OutputFormat == "" {
		if t.Output == "mysql" || t.Output == "clickhouse" {
			t.OutputFormat = "mysql"
		} else if t.Output == "postgres" {
			t.OutputFormat = "ansisql"
		}
	}
}

func handleListCmd(w http.ResponseWriter, t *tableCmdReq) error {
	var err error
	var cond string
	var args = make([]interface{}, 0)

	cond, args = state.AddSQLCond(cond, args, "AND", "cluster", "=", t.Cluster)
	cond, args = state.AddSQLCond(cond, args, "AND", "service", "=", t.Service)
	cond, args = state.AddSQLCond(cond, args, "AND", "db", "=", t.DB)
	cond, args = state.AddSQLCond(cond, args, "AND", "table_name", "=", t.Table)
	cond, args = state.AddSQLCond(cond, args, "AND", "input", "=", t.Input)
	cond, args = state.AddSQLCond(cond, args, "AND", "output", "=", t.Output)
	if t.Version != 0 {
		cond, args = state.AddSQLCond(cond, args, "AND", "version", "=", fmt.Sprintf("%d", t.Version))
	}

	cond, args = addFilter(cond, args, []string{"cluster", "service", "db", "table_name", "input", "output", "output_format"}, t.Filter)

	// Deterministic ordering makes paginated responses stable across calls and
	// lets MySQL serve the pages straight from the registrations unique index
	// instead of sorting, keeping the p95/p99 latency budget on large tables.
	cond += " ORDER BY service, cluster, db, table_name, input, output, version"

	if t.Offset != 0 || t.Limit != 0 {
		if t.Limit == 0 && t.Offset != 0 {
			t.Limit = int64((^uint64(0)) >> 1) //MaxInt
		}
		cond += fmt.Sprintf(" LIMIT %v,%v", t.Offset, t.Limit)
	}

	var rows state.Type
	if t.Type == "state" {
		rows, err = state.GetCond(cond, args...)
	} else {
		rows, err = state.GetRegCond(cond, args...)
	}
	if err == nil {
		var resp []byte
		for _, v := range rows {
			if v.Cluster == "" {
				v.Cluster = "*"
			}
			if v.DB == "" {
				v.DB = "*"
			}
			var b []byte
			if b, err = json.Marshal(&tableListResponse{Cluster: v.Cluster, Service: v.Service, DB: v.DB, Table: v.Table, Input: v.Input, Output: v.Output, Version: v.Version, OutputFormat: v.OutputFormat, SnapshottedAt: v.SnapshottedAt, NeedSnapshot: v.NeedSnapshot, Params: v.ParamsRaw, CreatedAt: v.CreatedAt, UpdatedAt: v.UpdatedAt}); err != nil {
				break
			}
			resp = append(resp, b...)
			resp = append(resp, '\n')
		}

		if err == nil {
			_, err = w.Write(resp)
		}
	}

	return err
}

func parseTableForm(w http.ResponseWriter, r *http.Request) *tableCmdReq {
	var err error
	t := tableCmdReq{}
	ct, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	switch {
	case ct == "application/x-www-form-urlencoded", ct == "multipart/form-data", ct == "":
		t.Cmd = r.FormValue("cmd")
		t.Cluster = r.FormValue("cluster")
		t.Service = r.FormValue("service")
		t.DB = r.FormValue("db")
		t.Table = r.FormValue("table")
		t.Input = strings.ToLower(r.FormValue("input"))
		t.Output = strings.ToLower(r.FormValue("output"))
		t.OutputFormat = strings.ToLower(r.FormValue("outputFormat"))
		t.Filter = r.FormValue("filter")
		t.Type = r.FormValue("type")
		t.PublishSchema = strings.ToLower(r.FormValue("publishSchema"))
		s := strings.ToLower(r.FormValue("createTopic"))
		t.CreateTopic = s == "true" || s == "1"
		// Both encodings of a boolean form field are accepted so that JSON and
		// form requests trigger identical atomic semantics.
		switch strings.ToLower(r.FormValue("autoVersion")) {
		case "true", "1":
			t.AutoVersion = true
		}
		if r.FormValue("version") != "" {
			i, err := strconv.ParseInt(r.FormValue("version"), 10, 32)
			if log.E(err) {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return nil
			}
			t.Version = int(i)
		}
		if t.Offset, t.Limit, err = parsePagination(r); log.E(err) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return nil
		}
		t.Params = r.FormValue("params")
	case ct == "application/json":
		if err := json.NewDecoder(r.Body).Decode(&t); log.E(err) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return nil
		}
	default:
		code := http.StatusUnsupportedMediaType
		http.Error(w, http.StatusText(code), code)
		return nil
	}

	return &t
}

func outputSQL(s string) bool {
	return s != "mysql" && s != "postgres" && s != "clickhouse"
}

func tableCmd(w http.ResponseWriter, r *http.Request) {
	var err error

	t := parseTableForm(w, r)
	if t == nil {
		return
	}

	if t.Cmd == "list" {
		err = handleListCmd(w, t)
	} else if len(t.Service) == 0 || len(t.Cluster) == 0 || len(t.DB) == 0 || len(t.Table) == 0 {
		err = errors.New("invalid command, parameters(service,cluster,db,table) must not be empty")
	} else if t.Cmd == "add" && len(t.OutputFormat) == 0 && !outputSQL(t.Output) {
		err = errors.New("invalid add command. outputFormat must not be empty")
	} else if (t.Cmd == "del" || t.Cmd == "add") && (len(t.Input) == 0 || len(t.Output) == 0) {
		err = fmt.Errorf("parameters(input,output) must not be empty for '%v' command", t.Cmd)
	} else if t.Cmd == "del" {
		err = handleDelCmd(r, t)
	} else if t.Cmd == "add" {
		err = handleAddCmd(r, t)
	} else {
		err = errors.New("unknown command (possible commands add/del/list)")
	}
	if err != nil {
		log.Errorf("Table http: cmd=%v, service=%v, cluster=%v, db=%v, table=%v, input=%v, output=%v, version=%v, outputFormat=%v, error=%v", t.Cmd, t.Service, t.Cluster, t.DB, t.Table, t.Input, t.Output, t.Version, t.OutputFormat, err)

		http.Error(w, err.Error(), statusForError(err))
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
}

// statusForError maps the typed state errors onto HTTP status codes while
// preserving 500 for every other, unexpected failure.
func statusForError(err error) int {
	switch {
	case errors.Is(err, state.ErrConflict):
		return conflictStatusCode
	case errors.Is(err, state.ErrShuttingDown):
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}
