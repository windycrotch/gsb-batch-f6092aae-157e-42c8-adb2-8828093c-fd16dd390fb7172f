// Package verify contains black-box acceptance, concurrency and budget
// checks for the Plex SSO gateway. It drives the real internal.Server over
// HTTP against an in-process mock Plex API, exactly like an external verifier
// would. Heavyweight soak/percentile checks are gated behind environment
// variables so ordinary `go test ./...` stays fast and deterministic.
package verify

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"time"
)

// MockMode controls the failure/latency behaviour of the mock Plex API.
type MockMode string

const (
	MockOK         MockMode = "ok"
	MockTokenFail  MockMode = "token-fail"  // GET /pins/{id} -> 500
	MockTokenEmpty MockMode = "token-empty" // pin XML without authToken
	MockUserFail   MockMode = "user-fail"   // GET /users/account -> 500
	MockAccessFail MockMode = "access-fail" // GET /api/resources -> 500
	MockNoAccess   MockMode = "no-access"   // resources lists no matching server
	MockSlowToken  MockMode = "slow-token"  // token exchange delayed
)

// MockPlex is a configurable in-process Plex API fake.
type MockPlex struct {
	server *httptest.Server

	mu        sync.Mutex
	mode      MockMode
	delay     time.Duration
	pinSeq    atomic.Int64
	started   chan struct{} // closed once a slow token request arrives
	startOnce sync.Once

	tokenCalls atomic.Int64
	userCalls  atomic.Int64
}

// NewMockPlex starts the mock. The returned URL is the Plex API base URL.
func NewMockPlex(mode MockMode) *MockPlex {
	m := &MockPlex{
		mode:    mode,
		started: make(chan struct{}),
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.handle))
	return m
}

func (m *MockPlex) URL() string { return m.server.URL }

func (m *MockPlex) Close() { m.server.Close() }

func (m *MockPlex) SetMode(mode MockMode) {
	m.mu.Lock()
	m.mode = mode
	m.mu.Unlock()
}

func (m *MockPlex) SetDelay(d time.Duration) {
	m.mu.Lock()
	m.delay = d
	m.mu.Unlock()
}

// SlowStarted returns a channel closed when the slow token endpoint is hit.
func (m *MockPlex) SlowStarted() <-chan struct{} { return m.started }

func (m *MockPlex) currentMode() (MockMode, time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.mode, m.delay
}

func (m *MockPlex) handle(w http.ResponseWriter, r *http.Request) {
	mode, delay := m.currentMode()

	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/api/v2/pins":
		n := m.pinSeq.Add(1)
		id := fmt.Sprintf("pin-%d", n)
		code := fmt.Sprintf("code-%d", n)
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprintf(w, `<pin id="%s" code="%s"/>`, id, code)
		return

	case r.Method == http.MethodGet && hasPrefix(r.URL.Path, "/api/v2/pins/"):
		m.tokenCalls.Add(1)
		if mode == MockSlowToken {
			m.startOnce.Do(func() { close(m.started) })
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
			}
		}
		switch mode {
		case MockTokenFail:
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `<error>boom</error>`)
			return
		case MockTokenEmpty:
			w.Header().Set("Content-Type", "application/xml")
			id := r.URL.Path[len("/api/v2/pins/"):]
			fmt.Fprintf(w, `<pin id="%s" code="c"/>`, id)
			return
		default:
			id := r.URL.Path[len("/api/v2/pins/"):]
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<pin id="%s" code="c" authToken="tok-%s"/>`, id, id)
			return
		}

	case r.Method == http.MethodGet && r.URL.Path == "/users/account":
		m.userCalls.Add(1)
		if mode == MockUserFail {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `<error>user boom</error>`)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<user email="alice@example.com"/>`)
		return

	case r.Method == http.MethodGet && r.URL.Path == "/api/resources":
		if mode == MockAccessFail {
			w.WriteHeader(http.StatusInternalServerError)
			fmt.Fprint(w, `<error>resources boom</error>`)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		if mode == MockNoAccess {
			fmt.Fprint(w, `<MediaContainer><Device clientIdentifier="other-server" owned="1" home="0"/></MediaContainer>`)
			return
		}
		fmt.Fprint(w, `<MediaContainer><Device clientIdentifier="srv-1" owned="1" home="0"/></MediaContainer>`)
		return

	default:
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprintf(w, "mock: not found %s %s", r.Method, r.URL.Path)
	}
}

func hasPrefix(s, prefix string) bool {
	return len(s) >= len(prefix) && s[:len(prefix)] == prefix
}
