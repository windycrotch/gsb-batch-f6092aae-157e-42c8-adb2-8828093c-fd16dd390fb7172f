package main

import (
	"embed"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/http/pprof"
	"runtime"
	"time"

	"github.com/gorilla/websocket"
	"github.com/robert-kisteleki/netiscope/checks"
	"github.com/robert-kisteleki/netiscope/util"
)

//go:embed assets
var embeddedFS embed.FS

type guiResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Params  any    `json:"params,omitempty"`
}

// RequestData is the body of POST /api/control/start.
type RequestData struct {
	Checks []string `json:"checks"`
	IPv4   bool     `json:"ipv4"`
	IPv6   bool     `json:"ipv6"`
}

// GuiServer owns the HTTP routing for the local panel. It is safe to construct
// multiple instances (e.g. in tests): the run state and result broker live in
// the checks package singletons, so every server enforces the same single-run
// lifecycle.
type GuiServer struct {
	mux     *http.ServeMux
	manager *checks.RunManager
	ws      *checks.WSResultStream
}

// NewGuiServer builds a fully wired panel HTTP handler.
func NewGuiServer() *GuiServer {
	serverRoot, err := fs.Sub(embeddedFS, "assets")
	if err != nil {
		panic(err)
	}

	manager := checks.DefaultManager
	manager.Version = version

	s := &GuiServer{
		mux:     http.NewServeMux(),
		manager: manager,
		ws:      checks.NewWSResultStream(manager.Hub),
	}

	// static panel assets
	s.mux.Handle("/", http.FileServer(http.FS(serverRoot)))

	// JSON API
	s.mux.HandleFunc("/api/version", s.handleVersion)
	s.mux.HandleFunc("/api/control/checks", s.handleListChecks)
	s.mux.HandleFunc("/api/control/start", s.handleStart)
	s.mux.HandleFunc("/api/control/stop", s.handleStop)
	s.mux.HandleFunc("/api/control/status", s.handleStatus)

	// live result stream (fan-out to every connected subscriber)
	s.mux.Handle("/api/results/", s.ws)

	// runtime diagnostics for local budget/leak verification (reachable on
	// the loopback listen address only).
	s.mux.HandleFunc("/debug/pprof/", pprof.Index)
	s.mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	s.mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	s.mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	s.mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return s
}

// Handler returns the root http.Handler (usable with httptest.NewServer).
func (s *GuiServer) Handler() http.Handler { return s.mux }

// defaultGuiServer backs the package-level handler functions kept for
// compatibility with the original wiring and direct handler tests.
var defaultGuiServer = NewGuiServer()

func runGui() {
	gui := defaultGuiServer
	addr := util.GetListenHostPort()
	if addr == "" {
		// Defensive default for callers that invoke runGui without SetupFlags.
		addr = "localhost:8080"
	}

	if !util.NoBrowserRequested() {
		util.OpenBrowser("http://" + addr + "/")
	}

	// ReadHeaderTimeout bounds slowloris-style header stalls; no overall
	// WriteTimeout is set because WebSocket connections are long-lived and are
	// hijacked away from the server's normal response lifecycle.
	srv := &http.Server{
		Addr:              addr,
		Handler:           gui.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		panic(err)
	}
}

// makeGuiControlResponse serializes the stable {code,message,params} envelope.
// It keeps the historical helper signature for any in-package callers/tests.
func makeGuiControlResponse(response guiResponse) []byte {
	b, err := json.Marshal(response)
	if err != nil {
		panic(err)
	}
	return b
}

// writeEnvelope writes the envelope with the given HTTP status.
func writeEnvelope(w http.ResponseWriter, status int, response guiResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(makeGuiControlResponse(response))
}

func guiControlGetVersion(w http.ResponseWriter, r *http.Request) {
	defaultGuiServer.handleVersion(w, r)
}

func (s *GuiServer) handleVersion(w http.ResponseWriter, r *http.Request) {
	writeEnvelope(w, http.StatusOK, guiResponse{
		Code:    "OK",
		Message: "OK",
		Params:  version + " (" + runtime.Version() + ")",
	})
}

func guiControlListChecks(w http.ResponseWriter, r *http.Request) {
	defaultGuiServer.handleListChecks(w, r)
}

func (s *GuiServer) handleListChecks(w http.ResponseWriter, r *http.Request) {
	enabledChecks := util.GetChecks()
	allChecks := util.GetAllChecks()

	type CheckInfo struct {
		Name    string `json:"name"`
		Enabled bool   `json:"enabled"`
	}

	checkInfos := make([]CheckInfo, 0, len(allChecks))
	for _, check := range allChecks {
		checkInfos = append(checkInfos, CheckInfo{
			Name:    check,
			Enabled: containsString(enabledChecks, check),
		})
	}
	writeEnvelope(w, http.StatusOK, guiResponse{
		Code:    "OK",
		Message: "",
		Params:  checkInfos,
	})
}

func guiControlStart(w http.ResponseWriter, r *http.Request) {
	defaultGuiServer.handleStart(w, r)
}

func (s *GuiServer) handleStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeEnvelope(w, http.StatusMethodNotAllowed, guiResponse{
			Code:    "ERROR",
			Message: "Invalid method: expected POST",
			Params:  map[string]string{"reason": "METHOD_NOT_ALLOWED"},
		})
		return
	}

	var data RequestData
	if err := json.NewDecoder(r.Body).Decode(&data); err != nil {
		writeEnvelope(w, http.StatusBadRequest, guiResponse{
			Code:    "ERROR",
			Message: "Invalid JSON request body: " + err.Error(),
			Params:  map[string]string{"reason": "BAD_REQUEST"},
		})
		return
	}

	_, err := s.manager.StartWithFamilies(data.Checks, data.IPv4, data.IPv6)
	if err != nil {
		var busy *checks.RunActiveError
		if errors.As(err, &busy) {
			writeEnvelope(w, http.StatusConflict, guiResponse{
				Code:    "ERROR",
				Message: err.Error(),
				Params: map[string]any{
					"reason": "RUN_ALREADY_ACTIVE",
					"run_id": busy.Active.ID,
					"state":  busy.Active.State().String(),
				},
			})
			return
		}
		if errors.Is(err, checks.ErrNoChecks) || errors.Is(err, checks.ErrUnknownCheck) {
			writeEnvelope(w, http.StatusBadRequest, guiResponse{
				Code:    "ERROR",
				Message: err.Error(),
				Params:  map[string]string{"reason": "INVALID_CHECKS"},
			})
			return
		}
		writeEnvelope(w, http.StatusBadRequest, guiResponse{
			Code:    "ERROR",
			Message: err.Error(),
			Params:  map[string]string{"reason": "START_REJECTED"},
		})
		return
	}

	// The success body keeps the historical shape exactly: code/message only.
	// Run identity and state are available via /api/control/status.
	writeEnvelope(w, http.StatusOK, guiResponse{Code: "OK", Message: "Started"})
}

func guiControlStop(w http.ResponseWriter, r *http.Request) {
	defaultGuiServer.handleStop(w, r)
}

func (s *GuiServer) handleStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeEnvelope(w, http.StatusMethodNotAllowed, guiResponse{
			Code:    "ERROR",
			Message: "Invalid method: expected POST",
			Params:  map[string]string{"reason": "METHOD_NOT_ALLOWED"},
		})
		return
	}

	// Always acknowledge: stopping an idle system is a normal, successful
	// no-op, and the handler never waits for check goroutines to exit so the
	// P95 budget holds in both running and idle states.
	s.manager.Stop()

	writeEnvelope(w, http.StatusOK, guiResponse{Code: "OK", Message: "Stopped"})
}

func (s *GuiServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	params := map[string]any{
		"state":       "idle",
		"goroutines":  runtime.NumGoroutine(),
		"subscribers": s.manager.Hub.SubscriberCount(),
	}
	if run := s.manager.Current(); run != nil {
		params["state"] = run.State().String()
		params["run_id"] = run.ID
		params["checks"] = run.Names
	}
	writeEnvelope(w, http.StatusOK, guiResponse{Code: "OK", Message: "OK", Params: params})
}

// makeGuiCheckItem JSON-encodes one result item. It is retained for any
// in-package callers/tests; the WebSocket stream encodes items itself.
func makeGuiCheckItem(item checks.ResultItem) []byte {
	b, err := json.Marshal(item)
	if err != nil {
		panic(err)
	}
	return b
}

func containsString(list []string, want string) bool {
	for _, item := range list {
		if item == want {
			return true
		}
	}
	return false
}

// resultsWsHandle preserves the original package-level type name as a thin
// adapter onto the fan-out WebSocket stream. Package-main tests and the
// historical wiring can still construct it; every connection is served with
// the lifecycle broker's independent per-connection buffers.
type resultsWsHandle struct {
	upgrader websocket.Upgrader
}

func (wsh resultsWsHandle) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	stream := checks.NewWSResultStream(checks.DefaultManager.Hub)
	// Honor a caller-provided upgrader configuration while guaranteeing the
	// local-panel origin policy and sane handshake timeout.
	stream.Upgrader = wsh.upgrader
	if stream.Upgrader.CheckOrigin == nil {
		stream.Upgrader.CheckOrigin = func(r *http.Request) bool { return true }
	}
	if stream.Upgrader.HandshakeTimeout == 0 {
		stream.Upgrader.HandshakeTimeout = 5 * time.Second
	}
	stream.ServeHTTP(w, r)
}
