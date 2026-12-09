package verify

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func percentile(durs []time.Duration, p float64) time.Duration {
	if len(durs) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), durs...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1)*p + 0.5)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func percentiles(durs []time.Duration) (p95, p99 time.Duration) {
	return percentile(durs, 0.95), percentile(durs, 0.99)
}

type memStats struct {
	heapAlloc uint64
	sys       uint64
}

func readMemStats(m *memStats) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	m.heapAlloc = ms.HeapAlloc
	m.sys = ms.Sys
}

func runtimeGC() { runtime.GC() }

// BenchmarkAuthHotPath measures the authentication hot path (cookie parse +
// HMAC verification + registry revocation lookup + email policy) with a valid
// registered session, invoking the real handler in-process.
//
// Run: go test ./verify/ -bench BenchmarkAuthHotPath -benchtime=30s -count=3
func BenchmarkAuthHotPath(b *testing.B) {
	logrus.SetLevel(logrus.ErrorLevel)
	e := setupEnv(b, MockOK, nil)
	auth := e.loginFull()

	host := e.host
	handler := e.server.Handler()

	b.ResetTimer()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			req, err := http.NewRequest(http.MethodGet, "http://"+host+"/app", nil)
			if err != nil {
				b.Fatal(err)
			}
			req.Header.Set("X-Forwarded-Proto", "http")
			req.Header.Set("X-Forwarded-Host", host)
			req.Header.Set("X-Forwarded-Method", http.MethodGet)
			req.AddCookie(auth)

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("expected 200, got %d", rec.Code)
			}
		}
	})
}

// BenchmarkCallbackHappyPath measures a full callback (mock Plex token + user
// round trips over loopback plus the registry commit) under parallel load.
func BenchmarkCallbackHappyPath(b *testing.B) {
	logrus.SetLevel(logrus.ErrorLevel)
	e := setupEnv(b, MockOK, nil)

	// Pre-create one flow per iteration group is expensive; instead each
	// iteration initiates a fresh flow (including a mock pin call) and then
	// completes the callback. This benchmarks the end-to-end callback cost.
	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, csrf := e.initiateLogin(nil, "/protected")
		resp := e.callback(csrf)
		if resp.StatusCode != http.StatusTemporaryRedirect {
			b.Fatalf("callback status %d", resp.StatusCode)
		}
	}
}
