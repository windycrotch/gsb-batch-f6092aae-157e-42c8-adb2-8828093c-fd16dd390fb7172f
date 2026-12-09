package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"github.com/Tarow/dockdns/internal/dns"
	template "github.com/Tarow/dockdns/templates"
)

type Handler struct {
	dnsHandler *dns.Handler
}

func NewHandler(dnsHandler *dns.Handler) Handler {
	return Handler{
		dnsHandler: dnsHandler,
	}
}

// GetIndex renders the full page. The server-rendered status panel already
// reflects the latest round so a first paint never shows stale statistics;
// static/status.js keeps it live between loads.
func (h Handler) GetIndex(w http.ResponseWriter, r *http.Request) {
	status := h.dnsHandler.Status()
	domains := h.dnsHandler.SnapshotLatestDomains()

	view := template.SyncView{
		Running:       status.Running,
		State:         string(status.State),
		Round:         status.Round,
		HasFinish:     status.FinishedAt != nil,
		FinishedAt:    timeOrZero(status.FinishedAt),
		Total:         status.Total,
		Succeeded:     status.Succeeded,
		Failed:        status.Failed,
		Created:       status.Created,
		Updated:       status.Updated,
		Unchanged:     status.Unchanged,
		SwitchDeleted: status.SwitchDeleted,
		Purged:        status.Purged,
		Retried:       status.Retried,
	}

	indexTemplate := template.Index(h.dnsHandler.DnsCfg, domains, view)
	w.WriteHeader(http.StatusOK)
	err := indexTemplate.Render(r.Context(), w)
	if err != nil {
		slog.Warn("failed to render index page", "err", err)
	}
}

// GetStatus returns the current sync status as JSON. The Web poller and
// acceptance checks use it to observe the running state and terminal counts.
func (h Handler) GetStatus(w http.ResponseWriter, _ *http.Request) {
	status := h.dnsHandler.Status()
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if err := json.NewEncoder(w).Encode(status); err != nil {
		slog.Warn("failed to encode sync status", "err", err)
	}
}

// PostSync triggers a synchronous convergence round and returns its final
// status. It is used by operators/tests that want to drive a round over HTTP;
// the scheduler-driven rounds use the same serialized RunContext path.
func (h Handler) PostSync(w http.ResponseWriter, r *http.Request) {
	report := h.dnsHandler.RunContext(r.Context())
	status := h.dnsHandler.Status()

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	if report != nil && report.State == dns.StatePartial {
		w.WriteHeader(http.StatusMultiStatus)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	if err := json.NewEncoder(w).Encode(status); err != nil {
		slog.Warn("failed to encode sync status after trigger", "err", err)
	}
}

func timeOrZero(t *time.Time) time.Time {
	if t == nil {
		return time.Time{}
	}
	return *t
}
