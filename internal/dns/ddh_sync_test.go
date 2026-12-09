package dns_test

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"sort"
	"testing"
	"time"

	"github.com/Tarow/dockdns/internal/config"
	"github.com/Tarow/dockdns/internal/dns"
)

func ddhNewHandler(mock *ddhMockProvider, dnsCfg config.DNS, domains config.Domains) *dns.Handler {
	h := dns.NewHandler(
		map[string]dns.Provider{"example.com": mock},
		dnsCfg,
		domains,
		nil, // no Docker daemon: domains come solely from the static slice
	)
	return &h
}

func ddhDNSConfig(purge bool) config.DNS {
	return config.DNS{
		EnableIP4:    true,
		EnableIP6:    true,
		DefaultTTL:   300,
		PurgeUnknown: purge,
	}
}

func ddhDNSConfigV4Only(purge bool) config.DNS {
	return config.DNS{
		EnableIP4:    true,
		EnableIP6:    false,
		DefaultTTL:   300,
		PurgeUnknown: purge,
	}
}

func ddhDomains200() config.Domains {
	const n = 200
	domains := make(config.Domains, 0, n)
	for i := 0; i < n; i++ {
		domains = append(domains, config.DomainRecord{
			Name:    fmt.Sprintf("d%03d.example.com", i),
			IP4:     fmt.Sprintf("10.%d.%d.2", (i>>8)&0xff, i&0xff),
			IP6:     fmt.Sprintf("2001:db8::%x", i+1),
			TTL:     300,
			Comment: fmt.Sprintf("host-%d", i),
		})
	}
	return domains
}

// A1/A8: within one round every (domain, type) key is written at most once,
// even when the static configuration contains duplicate domain entries.
func TestDDH_DedupPerRound(t *testing.T) {
	t.Parallel()

	domains := config.Domains{
		{Name: "dup.example.com", IP4: "1.1.1.1", IP6: "2001:db8::1", TTL: 300},
		{Name: "dup.example.com", IP4: "1.1.1.1", IP6: "2001:db8::1", TTL: 300},
		{Name: "other.example.com", IP4: "2.2.2.2", IP6: "2001:db8::2", TTL: 300},
	}
	mock := newDDHMockProvider()
	h := ddhNewHandler(mock, ddhDNSConfig(false), domains)

	rep := h.RunContext(context.Background())
	if rep.State != dns.StateSucceeded {
		t.Fatalf("expected success, got %s (failures=%+v)", rep.State, rep.Failures)
	}
	if rep.TargetCount != 4 { // dup|A + dup|AAAA (deduped) + other|A + other|AAAA
		t.Fatalf("TargetCount = %d, want 4", rep.TargetCount)
	}
	if got := mock.CreateCallCount("dup.example.com", "A"); got != 1 {
		t.Errorf("dup A Create calls = %d, want 1", got)
	}
	if got := mock.CreateCallCount("dup.example.com", "AAAA"); got != 1 {
		t.Errorf("dup AAAA Create calls = %d, want 1", got)
	}
	if got := mock.CreateCallCount("other.example.com", "A"); got != 1 {
		t.Errorf("other A Create calls = %d, want 1", got)
	}
	if got := mock.CreateCallCount("other.example.com", "AAAA"); got != 1 {
		t.Errorf("other AAAA Create calls = %d, want 1", got)
	}
	if mock.Count() != 4 {
		t.Errorf("mock record count = %d, want 4", mock.Count())
	}
}

// A1: switching a name from A/AAAA to CNAME removes the old address records
// (even with purgeUnknown disabled) and leaves exactly the CNAME.
func TestDDH_SwitchAddressToCNAMERemovesOldTypes(t *testing.T) {
	t.Parallel()

	mock := newDDHMockProvider().seed(
		dns.Record{ID: "seed-a", Name: "web.example.com", Type: "A", Content: "1.1.1.1", TTL: 300},
		dns.Record{ID: "seed-aaaa", Name: "web.example.com", Type: "AAAA", Content: "2001:db8::1", TTL: 300},
	)
	domains := config.Domains{
		{Name: "web.example.com", CName: "target.example.net", TTL: 300},
	}
	h := ddhNewHandler(mock, ddhDNSConfig(false), domains)

	rep := h.RunContext(context.Background())
	if rep.State != dns.StateSucceeded {
		t.Fatalf("expected success, got %s failures=%+v", rep.State, rep.Failures)
	}
	if rep.SwitchDeleted != 2 {
		t.Errorf("SwitchDeleted = %d, want 2", rep.SwitchDeleted)
	}
	if rep.Created != 1 {
		t.Errorf("Created = %d, want 1", rep.Created)
	}
	if _, ok := mock.RecordForKey("web.example.com", "A"); ok {
		t.Error("A record for web.example.com survived the CNAME switch")
	}
	if _, ok := mock.RecordForKey("web.example.com", "AAAA"); ok {
		t.Error("AAAA record for web.example.com survived the CNAME switch")
	}
	cname, ok := mock.RecordForKey("web.example.com", "CNAME")
	if !ok {
		t.Fatal("CNAME record for web.example.com was not created")
	}
	if cname.Content != "target.example.net" {
		t.Errorf("CNAME content = %q, want target.example.net", cname.Content)
	}
	if mock.DeleteCalls != 2 {
		t.Errorf("Delete calls = %d, want 2", mock.DeleteCalls)
	}
}

// A1: switching back from CNAME to A removes the CNAME and creates the A.
func TestDDH_SwitchCNAMEToAddressRemovesCNAME(t *testing.T) {
	t.Parallel()

	mock := newDDHMockProvider().seed(
		dns.Record{ID: "seed-cname", Name: "api.example.com", Type: "CNAME", Content: "old.target.example", TTL: 300},
	)
	cfg := ddhDNSConfig(false)
	cfg.EnableIP6 = false
	domains := config.Domains{
		{Name: "api.example.com", IP4: "5.5.5.5", TTL: 300},
	}
	h := ddhNewHandler(mock, cfg, domains)

	rep := h.RunContext(context.Background())
	if rep.State != dns.StateSucceeded {
		t.Fatalf("expected success, got %s failures=%+v", rep.State, rep.Failures)
	}
	if rep.SwitchDeleted != 1 || rep.Created != 1 {
		t.Errorf("SwitchDeleted=%d Created=%d, want 1/1", rep.SwitchDeleted, rep.Created)
	}
	if _, ok := mock.RecordForKey("api.example.com", "CNAME"); ok {
		t.Error("old CNAME survived the switch to A")
	}
	a, ok := mock.RecordForKey("api.example.com", "A")
	if !ok || a.Content != "5.5.5.5" {
		t.Fatalf("A record missing or wrong: %+v ok=%v", a, ok)
	}
}

// A2: one record failure does not affect the others; the round is partial and
// the next round retries exactly the failed key without recreating successes.
func TestDDH_PartialFailureIsolationAndRetry(t *testing.T) {
	t.Parallel()

	mock := newDDHMockProvider()
	mock.FailCreate["bad.example.com|A"] = 1 // fail only the first attempt
	domains := config.Domains{
		{Name: "good1.example.com", IP4: "1.1.1.1", IP6: "2001:db8::1", TTL: 300},
		{Name: "bad.example.com", IP4: "3.3.3.3", IP6: "2001:db8::3", TTL: 300},
		{Name: "good2.example.com", IP4: "2.2.2.2", IP6: "2001:db8::2", TTL: 300},
	}
	h := ddhNewHandler(mock, ddhDNSConfig(false), domains)

	r1 := h.RunContext(context.Background())
	if r1.State != dns.StatePartial {
		t.Fatalf("round 1 state = %s, want partial; failures=%+v", r1.State, r1.Failures)
	}
	// bad fails only on its A key; its AAAA and all good records converge.
	if r1.Failed != 1 || r1.Succeeded != 5 || r1.TargetCount != 6 {
		t.Errorf("round1 counts: failed=%d succeeded=%d total=%d, want 1/5/6",
			r1.Failed, r1.Succeeded, r1.TargetCount)
	}
	if len(r1.Failures) != 1 || r1.Failures[0].Name != "bad.example.com" || r1.Failures[0].Type != "A" || r1.Failures[0].Phase != "create" {
		t.Fatalf("unexpected failures: %+v", r1.Failures)
	}
	if _, ok := mock.RecordForKey("good1.example.com", "A"); !ok {
		t.Error("good1 record was not created despite unrelated failure")
	}
	if _, ok := mock.RecordForKey("good2.example.com", "AAAA"); !ok {
		t.Error("good2 AAAA record was not created despite unrelated failure")
	}
	if _, ok := mock.RecordForKey("bad.example.com", "AAAA"); !ok {
		t.Error("bad AAAA record was not created even though its A failed")
	}
	status := h.Status()
	if status.Running {
		t.Error("status still reports running after Run returned")
	}
	if status.State != dns.StatePartial {
		t.Errorf("status state = %s, want partial", status.State)
	}
	if status.Failed != 1 || status.Succeeded != 5 {
		t.Errorf("status counts failed=%d succeeded=%d", status.Failed, status.Succeeded)
	}
	if status.FinishedAt == nil {
		t.Error("status FinishedAt is nil after round")
	}

	// Second round: the injected failure is consumed; the failed A key retries
	// and converges. Successful keys compare equal and are not written again.
	r2 := h.RunContext(context.Background())
	if r2.State != dns.StateSucceeded {
		t.Fatalf("round 2 state = %s, want success; failures=%+v", r2.State, r2.Failures)
	}
	if r2.Failed != 0 {
		t.Errorf("round2 failed = %d, want 0", r2.Failed)
	}
	if r2.Retried != 1 {
		t.Errorf("round2 Retried = %d, want 1", r2.Retried)
	}
	if got := mock.CreateCallCount("bad.example.com", "A"); got != 2 {
		t.Errorf("bad A Create calls = %d, want 2 (one failed + one retry)", got)
	}
	if got := mock.CreateCallCount("good1.example.com", "A"); got != 1 {
		t.Errorf("good1 A Create calls = %d, want 1 (must not be recreated)", got)
	}
	if got := mock.CreateCallCount("bad.example.com", "AAAA"); got != 1 {
		t.Errorf("bad AAAA Create calls = %d, want 1 (must not be recreated)", got)
	}
	bad, ok := mock.RecordForKey("bad.example.com", "A")
	if !ok || bad.Content != "3.3.3.3" {
		t.Fatalf("retried bad record wrong: %+v ok=%v", bad, ok)
	}
}

// A3 + timeout incident: a Create that times out client-side but commits
// server-side must (a) survive the same round's purge because its domain had a
// failure, and (b) be observed as already-in-sync next round, so Create is
// never called twice for it.
func TestDDH_AmbiguousTimeoutPurgeBarrierAndNoDuplicate(t *testing.T) {
	t.Parallel()

	mock := newDDHMockProvider()
	mock.FailCreate["bad.example.com|A"] = 1
	mock.PersistOnCreateError["bad.example.com|A"] = true
	// A non-configured record sharing the failing domain's name: the gate
	// must preserve it even though purgeUnknown is enabled.
	mock.seed(
		dns.Record{ID: "txt-bad", Name: "bad.example.com", Type: "TXT", Content: "v=spf1 -all"},
		// A truly unknown name with no configuration: ordinary purge still runs.
		dns.Record{ID: "orphan", Name: "orphan.other.org", Type: "A", Content: "9.9.9.9"},
	)
	domains := config.Domains{
		{Name: "good.example.com", IP4: "1.1.1.1", TTL: 300},
		{Name: "bad.example.com", IP4: "3.3.3.3", TTL: 300},
	}
	h := ddhNewHandler(mock, ddhDNSConfigV4Only(true), domains)

	r1 := h.RunContext(context.Background())
	if r1.State != dns.StatePartial {
		t.Fatalf("round1 state = %s want partial; failures=%+v", r1.State, r1.Failures)
	}
	// The timed-out Create actually committed.
	badA, ok := mock.RecordForKey("bad.example.com", "A")
	if !ok || badA.Content != "3.3.3.3" {
		t.Fatalf("committed bad A missing/wrong: %+v ok=%v", badA, ok)
	}
	// The failing domain's unrelated record is protected by the per-domain barrier.
	if _, ok := mock.RecordForKey("bad.example.com", "TXT"); !ok {
		t.Error("purge deleted records of a domain with a write failure")
	}
	// The unrelated orphan name is still cleaned in the same round.
	if _, ok := mock.RecordForKey("orphan.other.org", "A"); ok {
		t.Error("genuinely unknown orphan record was not purged")
	}
	if r1.Purged != 1 {
		t.Errorf("round1 Purged = %d, want 1 (the orphan)", r1.Purged)
	}

	// Round 2: failure injection exhausted; the committed record compares equal
	// (no second Create), the domain is healthy again and its TXT is purged.
	r2 := h.RunContext(context.Background())
	if r2.State != dns.StateSucceeded {
		t.Fatalf("round2 state = %s want success; failures=%+v", r2.State, r2.Failures)
	}
	if got := mock.CreateCallCount("bad.example.com", "A"); got != 1 {
		t.Errorf("bad A Create calls across both rounds = %d, want exactly 1 (no duplicate)", got)
	}
	if _, ok := mock.RecordForKey("bad.example.com", "TXT"); ok {
		t.Error("TXT of now-healthy domain should be purged in round 2")
	}
	if mock.Count() != 2 { // good A + bad A
		t.Errorf("final record count = %d, want 2", mock.Count())
	}
}

// A8/H1: overlapping concurrent Run calls are serialized by the Handler and
// never produce duplicate writes or records.
func TestDDH_ConcurrentRunsDoNotDuplicate(t *testing.T) {
	t.Parallel()

	mock := newDDHMockProvider()
	domains := make(config.Domains, 0, 10)
	for i := 0; i < 10; i++ {
		domains = append(domains, config.DomainRecord{
			Name: fmt.Sprintf("h%02d.example.com", i), IP4: fmt.Sprintf("10.0.0.%d", i+1), TTL: 300,
		})
	}
	h := ddhNewHandler(mock, ddhDNSConfigV4Only(false), domains)

	const goroutines = 12
	errs := make(chan error, goroutines)
	done := make(chan struct{}, goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			rep := h.RunContext(context.Background())
			if rep.State == dns.StateFailed {
				errs <- fmt.Errorf("concurrent round failed: %+v", rep.Failures)
			}
		}()
	}
	for i := 0; i < goroutines; i++ {
		select {
		case err := <-errs:
			t.Error(err)
		case <-done:
		}
	}
	close(errs)
	for err := range errs {
		t.Error(err)
	}

	for i := 0; i < 10; i++ {
		key := fmt.Sprintf("h%02d.example.com", i)
		if got := mock.CreateCallCount(key, "A"); got != 1 {
			t.Errorf("%s A Create calls = %d, want 1 under concurrent runs", key, got)
		}
	}
	if mock.Count() != 10 {
		t.Errorf("record count = %d, want 10", mock.Count())
	}
}

// A7: canceling the round context while a provider call is in flight stops the
// round within the budget and reports the completed statistics; later domains
// are not touched.
func TestDDH_CancellationStopsRoundWithinBudget(t *testing.T) {
	t.Parallel()

	mock := newDDHMockProvider()
	mock.BlockCreateKey = "first.example.com|A"
	mock.CreateStarted = make(chan struct{})
	mock.ReleaseCreate = make(chan struct{})

	domains := config.Domains{
		{Name: "first.example.com", IP4: "1.1.1.1", TTL: 300},
		{Name: "second.example.com", IP4: "2.2.2.2", TTL: 300},
		{Name: "third.example.com", IP4: "3.3.3.3", TTL: 300},
	}
	h := ddhNewHandler(mock, ddhDNSConfigV4Only(false), domains)

	ctx, cancel := context.WithCancel(context.Background())
	reportCh := make(chan *dns.RoundReport, 1)
	go func() {
		reportCh <- h.RunContext(ctx)
	}()

	select {
	case <-mock.CreateStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked Create never started")
	}

	// The UI status must already report running while the round is in flight.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if h.Status().Running {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !h.Status().Running {
		t.Fatal("status did not transition to running")
	}

	cancel()
	close(mock.ReleaseCreate)

	select {
	case rep := <-reportCh:
		if rep.State != dns.StateInterrupted || !rep.Interrupted {
			t.Fatalf("report state=%s interrupted=%v, want interrupted", rep.State, rep.Interrupted)
		}
		if rep.FinishedAt.IsZero() {
			t.Fatal("interrupted report missing completion timestamp")
		}
		if rep.Succeeded < 1 {
			t.Errorf("interrupted report should count the completed first record, succeeded=%d", rep.Succeeded)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("RunContext did not stop within 5s of cancellation")
	}

	if got := mock.CreateCallCount("second.example.com", "A"); got != 0 {
		t.Errorf("second domain Create calls = %d, want 0 after cancellation", got)
	}
	if got := mock.CreateCallCount("third.example.com", "A"); got != 0 {
		t.Errorf("third domain Create calls = %d, want 0 after cancellation", got)
	}
}

// Degraded mode: a failing List falls back to per-key Get and the round still
// converges.
func TestDDH_ListFailureFallsBackToGet(t *testing.T) {
	t.Parallel()

	mock := newDDHMockProvider()
	mock.FailListRemaining = 1
	domains := config.Domains{
		{Name: "fallback.example.com", IP4: "7.7.7.7", TTL: 300},
	}
	h := ddhNewHandler(mock, ddhDNSConfigV4Only(false), domains)

	rep := h.RunContext(context.Background())
	if rep.State != dns.StateSucceeded {
		t.Fatalf("expected success via Get fallback, got %s failures=%+v", rep.State, rep.Failures)
	}
	if got := mock.CreateCallCount("fallback.example.com", "A"); got != 1 {
		t.Errorf("Create calls = %d, want 1", got)
	}
	if mock.GetCalls["fallback.example.com|A"] == 0 {
		t.Error("expected per-key Get fallback to be used")
	}
}

// A5/A6: 200 domains x 2 records over 50 rounds: P95 stays under 800ms, the
// record set never grows after convergence, writes happen only in round one,
// and no goroutines accumulate.
func TestDDH_Stability50Rounds_200DomainsP95(t *testing.T) {
	mock := newDDHMockProvider()
	h := ddhNewHandler(mock, ddhDNSConfig(true), ddhDomains200())

	const rounds = 50
	const wantRecords = 200 * 2

	beforeGoroutines := runtime.NumGoroutine()
	latencies := make([]time.Duration, 0, rounds)

	for round := 1; round <= rounds; round++ {
		start := time.Now()
		rep := h.RunContext(context.Background())
		latencies = append(latencies, time.Since(start))

		if rep.State != dns.StateSucceeded {
			t.Fatalf("round %d state=%s failures=%+v", round, rep.State, rep.Failures)
		}
		if got := mock.Count(); got != wantRecords {
			t.Fatalf("round %d record count = %d, want %d (unexpected growth/shrink)", round, got, wantRecords)
		}
	}

	var totalCreates, totalUpdates int
	for _, c := range mock.CreateCalls {
		totalCreates += c
	}
	for _, c := range mock.UpdateCalls {
		totalUpdates += c
	}
	if totalCreates != wantRecords {
		t.Errorf("total Create calls over 50 rounds = %d, want %d (writes must converge after round 1)",
			totalCreates, wantRecords)
	}
	if totalUpdates != 0 {
		t.Errorf("total Update calls over 50 rounds = %d, want 0", totalUpdates)
	}

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p95Index := int(math.Ceil(0.95*float64(len(latencies)))) - 1
	p95 := latencies[p95Index]
	t.Logf("50-round latency: p50=%v p95=%v max=%v", latencies[len(latencies)/2], p95, latencies[len(latencies)-1])
	if p95 > 800*time.Millisecond {
		t.Errorf("P95 round latency %v exceeds 800ms budget", p95)
	}

	runtime.GC()
	time.Sleep(200 * time.Millisecond)
	afterGoroutines := runtime.NumGoroutine()
	t.Logf("goroutines before=%d after=%d", beforeGoroutines, afterGoroutines)
	if afterGoroutines > beforeGoroutines+2 {
		t.Errorf("goroutine leak suspected: before=%d after=%d", beforeGoroutines, afterGoroutines)
	}
}
