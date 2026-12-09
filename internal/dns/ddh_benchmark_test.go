package dns_test

import (
	"testing"

	"github.com/Tarow/dockdns/internal/config"
)

// BenchmarkDDH_SyncSteadyState200 measures a steady-state round (records
// already converged): one List per zone plus in-memory comparison, no writes.
func BenchmarkDDH_SyncSteadyState200(b *testing.B) {
	domains := ddhDomains200()
	cfg := config.DNS{EnableIP4: true, EnableIP6: true, DefaultTTL: 300, PurgeUnknown: true}

	mock := newDDHMockProvider()
	h := ddhNewHandler(mock, cfg, domains)
	h.Run() // converge once outside the timed region

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		h.Run()
	}
}

// BenchmarkDDH_SyncConvergence200 measures a first convergence round against
// a fresh empty mock provider: 200 domains x 2 records = 400 creates.
func BenchmarkDDH_SyncConvergence200(b *testing.B) {
	domains := ddhDomains200()
	cfg := config.DNS{EnableIP4: true, EnableIP6: true, DefaultTTL: 300, PurgeUnknown: true}

	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		mock := newDDHMockProvider()
		h := ddhNewHandler(mock, cfg, domains)
		h.Run()
	}
}
