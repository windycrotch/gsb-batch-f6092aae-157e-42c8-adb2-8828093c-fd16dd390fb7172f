package api_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Tarow/dockdns/internal/api"
	"github.com/Tarow/dockdns/internal/config"
	"github.com/Tarow/dockdns/internal/dns"
)

// ddhAPIMock is a minimal thread-safe dns.Provider for the API tests.
type ddhAPIMock struct {
	mu      sync.Mutex
	records map[string]dns.Record
	nextID  int

	blockKey  string
	started   chan struct{}
	release   chan struct{}
	startOnce sync.Once
}

func newDDHAPIMock() *ddhAPIMock {
	return &ddhAPIMock{records: map[string]dns.Record{}}
}

func (m *ddhAPIMock) key(name, typ string) string { return strings.ToLower(name) + "|" + typ }

func (m *ddhAPIMock) List() ([]dns.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]dns.Record, 0, len(m.records))
	for _, r := range m.records {
		out = append(out, r)
	}
	return out, nil
}

func (m *ddhAPIMock) Get(name, typ string) (dns.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	r, ok := m.records[m.key(name, typ)]
	if !ok {
		return dns.Record{}, nil
	}
	return r, nil
}

func (m *ddhAPIMock) Create(r dns.Record) (dns.Record, error) {
	if m.blockKey == m.key(r.Name, r.Type) && m.started != nil {
		m.startOnce.Do(func() { close(m.started) })
		select {
		case <-m.release:
		case <-time.After(10 * time.Second):
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.nextID++
	r.ID = "api-rec-" + itoaDDH(m.nextID)
	m.records[m.key(r.Name, r.Type)] = r
	return r, nil
}

func (m *ddhAPIMock) Update(r dns.Record) (dns.Record, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records[m.key(r.Name, r.Type)] = r
	return r, nil
}

func (m *ddhAPIMock) Delete(r dns.Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.records, m.key(r.Name, r.Type))
	return nil
}

func itoaDDH(n int) string {
	if n == 0 {
		return "0"
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	return string(b[i:])
}

func ddhAPITestHandler(t *testing.T, mock *ddhAPIMock, domains config.Domains) *dns.Handler {
	t.Helper()
	cfg := config.DNS{EnableIP4: true, EnableIP6: false, DefaultTTL: 300}
	h := dns.NewHandler(map[string]dns.Provider{"example.com": mock}, cfg, domains, nil)
	return &h
}

func TestDDHAPI_StatusJSONAfterRound(t *testing.T) {
	t.Parallel()

	mock := newDDHAPIMock()
	h := ddhAPITestHandler(t, mock, config.Domains{
		{Name: "web.example.com", IP4: "1.2.3.4", TTL: 300},
	})
	h.Run()

	ah := api.NewHandler(h)
	req := httptest.NewRequest(http.MethodGet, "/api/status", nil)
	rec := httptest.NewRecorder()
	ah.GetStatus(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status code = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.Contains(ct, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var status dns.SyncStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
		t.Fatalf("invalid JSON: %v body=%s", err, rec.Body.String())
	}
	if status.State != dns.StateSucceeded || status.Running {
		t.Errorf("status state=%s running=%v, want success/not running", status.State, status.Running)
	}
	if status.Total != 1 || status.Succeeded != 1 || status.Failed != 0 {
		t.Errorf("counts total=%d succeeded=%d failed=%d, want 1/1/0", status.Total, status.Succeeded, status.Failed)
	}
	if status.FinishedAt == nil {
		t.Error("FinishedAt is null in status JSON")
	}
}

func TestDDHAPI_IndexContainsStatusPanelAndDomains(t *testing.T) {
	t.Parallel()

	mock := newDDHAPIMock()
	h := ddhAPITestHandler(t, mock, config.Domains{
		{Name: "panel.example.com", IP4: "5.6.7.8", TTL: 300, Comment: "panel-test"},
	})
	h.Run()

	ah := api.NewHandler(h)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	ah.GetIndex(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("index code = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`id="sync-status-panel"`,
		`id="sync-badge"`,
		`id="sync-finished-at"`,
		`id="sync-success-count"`,
		`id="sync-failed-count"`,
		`id="sync-total-count"`,
		"同步完成",
		"最近完成时间",
		"成功记录",
		"失败记录",
		"panel.example.com",
		"./static/status.js",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("index HTML missing %q", want)
		}
	}
}

func TestDDHAPI_StatusShowsRunningThenTerminal(t *testing.T) {
	t.Parallel()

	mock := newDDHAPIMock()
	mock.blockKey = "web.example.com|A"
	mock.started = make(chan struct{})
	mock.release = make(chan struct{})
	h := ddhAPITestHandler(t, mock, config.Domains{
		{Name: "web.example.com", IP4: "1.2.3.4", TTL: 300},
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go h.RunContext(ctx)

	select {
	case <-mock.started:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked Create never started")
	}

	ah := api.NewHandler(h)
	deadline := time.Now().Add(2 * time.Second)
	sawRunning := false
	for time.Now().Before(deadline) {
		req := httptest.NewRequest(http.MethodGet, "/api/status", nil)
		rec := httptest.NewRecorder()
		ah.GetStatus(rec, req)
		var status dns.SyncStatus
		if err := json.Unmarshal(rec.Body.Bytes(), &status); err == nil && status.Running {
			sawRunning = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !sawRunning {
		t.Fatal("status endpoint never reported running")
	}

	close(mock.release)

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		req := httptest.NewRequest(http.MethodGet, "/api/status", nil)
		rec := httptest.NewRecorder()
		ah.GetStatus(rec, req)
		var status dns.SyncStatus
		if err := json.Unmarshal(rec.Body.Bytes(), &status); err == nil && !status.Running {
			if status.State != dns.StateSucceeded {
				t.Fatalf("terminal state = %s, want success", status.State)
			}
			if status.Succeeded != 1 || status.Failed != 0 {
				t.Fatalf("terminal counts = %+v", status)
			}
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("status did not reach terminal state within 5s")
}

func TestDDHAPI_PostSyncTriggersRound(t *testing.T) {
	t.Parallel()

	mock := newDDHAPIMock()
	h := ddhAPITestHandler(t, mock, config.Domains{
		{Name: "post.example.com", IP4: "9.9.9.9", TTL: 300},
	})
	ah := api.NewHandler(h)

	req := httptest.NewRequest(http.MethodPost, "/api/sync", nil)
	rec := httptest.NewRecorder()
	ah.PostSync(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("PostSync code = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	var status dns.SyncStatus
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if status.State != dns.StateSucceeded || status.Succeeded != 1 {
		t.Errorf("post-sync status = %+v", status)
	}
}
