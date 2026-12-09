//go:generate go tool go.uber.org/mock/mockgen -destination=./mock/supervisor.go -package=mock github.com/OmniTrustILM/cbom-lens/internal/dscvr SupervisorContract
package dscvr

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/OmniTrustILM/cbom-lens/internal/dscvr/store"
	"github.com/OmniTrustILM/cbom-lens/internal/log"
	"github.com/OmniTrustILM/cbom-lens/internal/model"

	"github.com/gorilla/mux"
)

const defaultCallbackStoreTimeout = 10 * time.Second

// defaultShutdownGrace bounds how long Shutdown waits for an in-flight
// discovery to reach a terminal state before forcing it to fail. It matches
// the HTTP server graceful period configured in cmd/cbom-lens.
const defaultShutdownGrace = 5 * time.Second

type SupervisorContract interface {
	ConfigureJob(ctx context.Context, name string, cfg model.Scan)
	JobConfiguration(ctx context.Context, name string) (model.Scan, error)
	Start(name string)
}

type Server struct {
	cfg model.Service
	sv  SupervisorContract

	kind          string
	funcGroupCode string
	jobName       string
	db            *sql.DB

	mx          sync.Mutex
	runningFlag bool
	uuid        string

	// slotDone is closed whenever the execution slot transitions from busy to
	// free, so Shutdown can wait for the in-flight discovery without polling.
	// A fresh channel is installed every time the slot is taken.
	slotDone chan struct{}

	// shutdownGrace bounds the Shutdown wait for an in-flight discovery; the
	// zero value uses defaultShutdownGrace. Tests shrink it.
	shutdownGrace time.Duration
}

func New(ctx context.Context, cfg model.Service, sv SupervisorContract, jobName string) (*Server, error) {
	// config assertions
	switch {
	case cfg.Mode != model.ServiceModeDiscovery:
		return nil, fmt.Errorf(
			"mode %q not compatible with ILM Core integration, please provide correct configuration using %q mode",
			cfg.Mode, model.ServiceModeDiscovery)

	case cfg.Repository == nil:
		return nil, fmt.Errorf("configuration section 'repository' is required with mode %q", model.ServiceModeDiscovery)

	case cfg.Server == nil:
		return nil, fmt.Errorf("configuration section 'server' is required with mode %q", model.ServiceModeDiscovery)

	case cfg.Core == nil:
		return nil, fmt.Errorf("configuration section 'core' is required with mode %q", model.ServiceModeDiscovery)
	}

	cfg.Server.BaseURL.Path = strings.TrimSuffix(cfg.Server.BaseURL.Path, "/")
	cfg.Core.BaseURL.Path = strings.TrimSuffix(cfg.Core.BaseURL.Path, "/")
	cfg.Repository.URL.Path = strings.TrimRight(cfg.Repository.URL.Path, "/")

	var kind string
	if cfg.Server.BaseURL.Port() == "" {
		kind = fmt.Sprintf("%s-%s", cfg.Server.BaseURL.Hostname(), "default")
	} else {
		kind = fmt.Sprintf("%s-%s", cfg.Server.BaseURL.Hostname(), cfg.Server.BaseURL.Port())
	}

	// init new or read-in the existing sqlite state file
	db, err := store.InitDB(ctx, cfg.Server.StateFile)
	if err != nil {
		return nil, fmt.Errorf("failure initializing sqlite database: %w", err)
	}

	// Recovery: a discovery persisted as in progress can only belong to a
	// previous process that died before recording its outcome. Mark it failed
	// so it cannot permanently occupy the single execution slot. Rows that
	// already reached a terminal state are never touched, hence a successful
	// result can never be rewritten as failure.
	if err := store.RecoverInterrupted(ctx, db); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("failure recovering interrupted discoveries: %w", err)
	}

	return &Server{
		cfg:           cfg,
		sv:            sv,
		kind:          kind,
		funcGroupCode: functionalGroupCode,
		jobName:       jobName,
		db:            db,
		slotDone:      make(chan struct{}),
	}, nil
}

// when there is no discovery in progress, startIf stores 'dscvrUUID`,
// sets the running flag and returns true,
// false otherwise
func (s *Server) startIf(ctx context.Context, dscvrUUID string) (bool, error) {
	s.mx.Lock()
	defer s.mx.Unlock()

	if s.runningFlag {
		return false, nil
	}

	// The in-memory flag is the single authority for the execution slot while
	// the process runs; the persisted row makes the accepted discovery
	// queryable immediately. The flag is only set after the row landed, so a
	// store failure can never leave a busy slot with no persisted state.
	if err := store.Start(ctx, s.db, dscvrUUID); err != nil {
		return false, err
	}

	s.runningFlag = true
	s.slotDone = make(chan struct{})
	s.uuid = dscvrUUID

	return true, nil
}

// UploadedCallback records the outcome of a discovery whose scan finished and
// whose CBOM upload step has concluded: err == nil means success (resp carries
// the repository upload response), otherwise failure with the error as reason.
// Callbacks for unknown jobs are ignored, as are callbacks carrying a UUID the
// server no longer owns (e.g. a late delivery after shutdown recovery).
func (s *Server) UploadedCallback(err error, jobName, resp string) {
	if jobName != s.jobName {
		return
	}

	s.mx.Lock()
	uuid := s.uuid
	ownsSlot := s.runningFlag && uuid != ""
	s.mx.Unlock()

	if !ownsSlot {
		slog.Warn("ignoring upload callback: no discovery is owned by the server",
			slog.String("job-name", jobName))
		return
	}

	if err == nil {
		s.finishDiscovery(uuid, func(ctx context.Context) error {
			return store.FinishOK(ctx, s.db, uuid, resp)
		})
	} else {
		s.finishDiscovery(uuid, func(ctx context.Context) error {
			return store.FinishErr(ctx, s.db, uuid, err.Error())
		})
	}
}

// FailureCallback records that a discovery failed before an upload could be
// attempted — typically the scan subprocess exited with an error or could not
// be started. It is wired to the supervisor so a dead subprocess cannot leave
// the execution slot occupied.
func (s *Server) FailureCallback(reason error, jobName string) {
	if jobName != s.jobName {
		return
	}

	s.mx.Lock()
	uuid := s.uuid
	ownsSlot := s.runningFlag && uuid != ""
	s.mx.Unlock()

	if !ownsSlot {
		slog.Warn("ignoring failure callback: no discovery is owned by the server",
			slog.String("job-name", jobName))
		return
	}

	message := "scan failed"
	if reason != nil {
		message = reason.Error()
	}
	s.finishDiscovery(uuid, func(ctx context.Context) error {
		return store.FinishErr(ctx, s.db, uuid, message)
	})
}

// finishDiscovery persists the terminal state of the discovery identified by
// uuid and releases the execution slot exactly once. A failed persistence is
// retried with a fresh, deadline-bound context: dropping the release would
// wedge the slot, while the store's own guards ensure a terminal row is never
// overwritten, so a successful result can never be rewritten.
func (s *Server) finishDiscovery(uuid string, persist func(context.Context) error) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultCallbackStoreTimeout)
	defer cancel()

	if err := persist(ctx); err != nil {
		slog.Error("persisting discovery terminal state failed; retrying once",
			slog.String("uuid", uuid), slog.String("error", err.Error()))
		retryCtx, retryCancel := context.WithTimeout(context.Background(), defaultCallbackStoreTimeout)
		defer retryCancel()
		if err := persist(retryCtx); err != nil {
			slog.Error("retry persisting discovery terminal state failed",
				slog.String("uuid", uuid), slog.String("error", err.Error()))
		}
	}

	s.mx.Lock()
	if s.runningFlag && s.uuid == uuid {
		s.runningFlag = false
		s.uuid = ""
		if s.slotDone != nil {
			close(s.slotDone)
		}
	}
	s.mx.Unlock()
}

// WithShutdownGrace overrides the shutdown grace period. It exists for
// testing the forced-failure path without paying the full default wait;
// production callers keep the 5s default.
func (s *Server) WithShutdownGrace(d time.Duration) *Server {
	s.shutdownGrace = d
	return s
}

// Shutdown makes the discovery lifecycle converge on process exit. Any
// discovery still in progress is given up to grace to finish and persist its
// real outcome; if it does not, it is marked failed with an interruption
// reason and the execution slot is released. After Shutdown returns, no row
// can remain "in progress" and the underlying database is closed.
func (s *Server) Shutdown(ctx context.Context) {
	s.mx.Lock()
	wait := s.slotDone
	busy := s.runningFlag
	uuid := s.uuid
	gracePeriod := s.shutdownGrace
	s.mx.Unlock()

	if gracePeriod <= 0 {
		gracePeriod = defaultShutdownGrace
	}

	if busy {
		grace, graceCancel := context.WithTimeout(context.Background(), gracePeriod)
		defer graceCancel()

		select {
		case <-wait:
			slog.InfoContext(ctx, "in-flight discovery finished within the shutdown grace period.",
				slog.String("uuid", uuid))
		case <-grace.Done():
			slog.WarnContext(ctx, "in-flight discovery did not finish within the shutdown grace period; marking it failed.",
				slog.String("uuid", uuid))
			s.failInterrupted(uuid)
		}
	}

	if err := s.db.Close(); err != nil {
		slog.ErrorContext(ctx, "Got error while closing *sql.DB.", slog.String("error", err.Error()))
	}
}

// failInterrupted forces an in-progress discovery into the failed state. It is
// used on shutdown once the grace period is exhausted. finishDiscovery's
// ownership check makes concurrent delivery of the real outcome safe: whichever
// transition commits first wins, and an already terminal row is never changed.
func (s *Server) failInterrupted(uuid string) {
	s.finishDiscovery(uuid, func(ctx context.Context) error {
		return store.FinishErr(ctx, s.db, uuid, store.InterruptedFailureReason)
	})
}

// Close releases the database handle. Prefer Shutdown, which also converges
// any in-flight discovery before closing.
func (s *Server) Close(ctx context.Context) {
	if err := s.db.Close(); err != nil {
		slog.ErrorContext(ctx, "Got error while closing *sql.DB.", slog.String("error", err.Error()))
	}
}

// func (s *Server) Handler() *http.ServeMux {
func (s *Server) Handler() *mux.Router {

	r := mux.NewRouter()

	r.Use(httpInfoContext)

	for k, v := range DiscoveryProviderEndpoints() {
		var handler func(http.ResponseWriter, *http.Request)
		switch k {
		case "checkHealth":
			handler = s.checkHealth
		case "listSupportedFunctions":
			handler = s.listSupportedFunctions
		case "listAttributeDefinitions":
			handler = s.listAttributeDefinitions
		case "validateAttributes":
			handler = s.validateAttributes
		case "deleteDiscovery":
			handler = s.deleteDiscovery
		case "discoverCertificate":
			handler = s.discoverCertificate
		case "getDiscovery":
			handler = s.getDiscovery

		default:
			// safeguard against Core protocol changes not being mapped here
			// since this is a programmer's mistake, panic is deliberate
			panic("function 'DiscoveryProviderEndpoints' was extended, but route was not added to Handler() in `internal/dscvr/server.go`")
		}

		path := strings.Replace(v.Path, "{functionalGroup}", s.funcGroupCode, 1)
		path = strings.Replace(path, "{kind}", s.kind, 1)

		r.HandleFunc(fmt.Sprintf("%s%s", s.cfg.Server.BaseURL.Path, path), handler).Methods(v.Method)
	}

	return r
}

func httpInfoContext(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {

		// Add structured HTTP attributes to context
		ctx := log.ContextAttrs(r.Context(), slog.Group("http-info",
			slog.String("method", r.Method),
			slog.String("url-path", r.URL.Path),
		))

		// Pass updated request into chain
		r = r.WithContext(ctx)
		next.ServeHTTP(w, r)
	})
}

func (s *Server) RegisterConnector(ctx context.Context) error {
	endpoint := DiscoveryRegisterEndpoint()

	reqUrl := fmt.Sprintf("%s%s", s.cfg.Core.BaseURL, endpoint.Path)
	reqBody := registerConnectorRequest{
		Name:     fmt.Sprintf("cbom-lens-%s", s.cfg.Server.BaseURL),
		Url:      s.cfg.Server.BaseURL.String(),
		AuthType: "none",
	}

	b, err := json.Marshal(reqBody)
	if err != nil {
		return err
	}
	slog.DebugContext(ctx, "Registering ilm core connector.",
		slog.String("request-url", reqUrl), slog.String("request-body", string(b)))

	req, err := http.NewRequestWithContext(ctx, endpoint.Method, reqUrl, bytes.NewReader(b))
	if err != nil {
		return err
	}
	if req.Header == nil {
		req.Header = make(http.Header)
	}
	req.Header.Set("Content-Type", "application/json")

	ctx = log.ContextAttrs(ctx, slog.Group("http-request",
		slog.String("method", endpoint.Method),
		slog.String("url", reqUrl),
		slog.String("body", string(b)),
	))

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		slog.ErrorContext(ctx, "Http request failed while registering ilm core connector.", slog.String("error", err.Error()))
		return errors.New("registering ilm core connector failed")
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if err := decodeRegisterResponse(ctx, resp); err != nil {
		return fmt.Errorf("registering ilm core connector failed: %w", err)
	}

	return nil
}

// isJSONResponse reports whether the response body is JSON, ignoring media-type
// parameters. A verbatim comparison against "application/json" fails on the
// entirely ordinary "application/json; charset=UTF-8", which would skip the
// body decoding below and turn an idempotent re-registration into an error --
// the same failure mode the 409 branch exists to prevent, one status code over.
func isJSONResponse(resp *http.Response) bool {
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if err != nil {
		return false
	}
	return mediaType == "application/json"
}

func decodeRegisterResponse(ctx context.Context, resp *http.Response) error {
	// Note: When registering an already previously registered connector, Core
	// will return message with a text similar to:
	//	`["Connector(s) with same kinds already exists:<name-of-kind>"]`

	switch resp.StatusCode {
	case http.StatusOK:
		slog.Debug("Connector successfully registered.")
		return nil
	case http.StatusBadRequest:
		fallthrough
	case http.StatusNotFound:
		if isJSONResponse(resp) {
			type registerResp struct {
				Message string `json:"message"`
			}
			var rr registerResp
			if err := json.NewDecoder(resp.Body).Decode(&rr); err != nil {
				slog.ErrorContext(ctx, "Decoding response json failed.", slog.String("error", err.Error()))
				return fmt.Errorf("status code %d", resp.StatusCode)
			}
			if strings.Contains(rr.Message, "already exists") {
				slog.Debug("Connector already registered.")
				return nil
			}

			return fmt.Errorf("status code: %d, message: %s", resp.StatusCode, rr.Message)
		}
		return fmt.Errorf("status code %d", resp.StatusCode)

	case http.StatusUnprocessableEntity:
		if isJSONResponse(resp) {
			type registerResp []string
			var rr registerResp
			if err := json.NewDecoder(resp.Body).Decode(&rr); err != nil {
				slog.ErrorContext(ctx, "Decoding response json failed.", slog.String("error", err.Error()))
				return fmt.Errorf("status code %d", resp.StatusCode)
			}
			var sb strings.Builder
			for _, cpy := range rr {
				if strings.Contains(cpy, "already exists") {
					slog.Debug("Connector already registered.")
					return nil
				}
				fmt.Fprintf(&sb, "%s ", cpy)
			}
			return fmt.Errorf("status code: %d, message: %s", resp.StatusCode, sb.String())
		}
		return fmt.Errorf("status code %d", resp.StatusCode)

	case http.StatusConflict:
		// Core maps AlreadyExistException to 409 CONFLICT, so this is the
		// status a restart of an already-registered cbom-lens gets. The
		// connector Core needs already exists, which is the outcome
		// registration was after, so treat it as success and carry on serving.
		// Returning an error here made cbom-lens startable exactly once per
		// Core instance.
		//
		// The body is deliberately not inspected: on this endpoint a conflict
		// cannot mean anything but a clash with an existing connector, and the
		// message-sniffing the branches above do is fragile anyway — it
		// compares Content-Type verbatim, so a charset parameter defeats it.
		slog.DebugContext(ctx, "Connector already registered.")
		return nil

	default:
		return fmt.Errorf("unexpected status code returned: %d", resp.StatusCode)
	}
}
