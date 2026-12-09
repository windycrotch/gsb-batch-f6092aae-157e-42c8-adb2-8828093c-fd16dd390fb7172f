package webservice

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"sync"
	"testing"
	"time"
)

func sharedPortRule(t *testing.T, id, domainName, target string) Rule {
	t.Helper()
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return Rule{ID: id, Name: id, Domain: domainName, Network: "tcp4", ListenAddress: "127.0.0.1", ListenPort: port, Target: target, TimeoutSec: 1}
}

// TestMultiDomainCommitIsAtomic proves that one submission publishes every
// domain at once: a reader never observes a mixture of old and new targets.
func TestMultiDomainCommitIsAtomic(t *testing.T) {
	oldUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "old") }))
	defer oldUp.Close()
	newUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "new") }))
	defer newUp.Close()

	ports := make([]int, 3)
	for i := range ports {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		ports[i] = l.Addr().(*net.TCPAddr).Port
		l.Close()
	}
	// Four domains share one port; a fifth sits on its own address.
	var rules []Rule
	shared := ports[0]
	for i := 0; i < 4; i++ {
		rules = append(rules, Rule{ID: fmt.Sprintf("shared-%d", i), Name: fmt.Sprintf("shared-%d", i), Domain: fmt.Sprintf("host%d.example", i), Network: "tcp4", ListenAddress: "127.0.0.1", ListenPort: shared, Target: oldUp.URL, TimeoutSec: 1})
	}
	rules = append(rules, Rule{ID: "solo", Name: "solo", Domain: "solo.example", Network: "tcp4", ListenAddress: "127.0.0.1", ListenPort: ports[1], Target: oldUp.URL, TimeoutSec: 1})

	m := NewManager()
	defer m.Close()
	if err := m.Apply(rules, nil); err != nil {
		t.Fatal(err)
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			next := make([]Rule, len(rules))
			for j, r := range rules {
				next[j] = r
				next[j].Target = newUp.URL
			}
			if err := m.Apply(next, nil); err != nil {
				t.Errorf("apply: %v", err)
				return
			}
			nextOld := make([]Rule, len(rules))
			for j, r := range rules {
				nextOld[j] = r
			}
			if err := m.Apply(nextOld, nil); err != nil {
				t.Errorf("apply: %v", err)
				return
			}
		}
		close(stop)
	}()

	// Every sampled snapshot must be internally consistent: all domains point
	// at the same generation. A mixed reading means a partial commit was visible.
	mixed := make(chan string, 1)
	reads := make(chan int, 1)
	wg.Add(1)
	go func() {
		defer wg.Done()
		count := 0
		for {
			snap := m.current.Load()
			state := map[string]string{}
			for key, sites := range snap.routes {
				for host, s := range sites {
					state[key+"/"+host] = s.rule.Target
				}
			}
			values := map[string]bool{}
			for _, target := range state {
				values[target] = true
			}
			if len(values) != 1 {
				select {
				case mixed <- fmt.Sprint(values):
				default:
				}
			}
			if len(state) != len(rules) {
				select {
				case mixed <- fmt.Sprintf("route count %d != %d", len(state), len(rules)):
				default:
				}
			}
			count++
			select {
			case <-stop:
				reads <- count
				return
			default:
			}
		}
	}()
	wg.Wait()
	select {
	case problem := <-mixed:
		t.Fatalf("snapshot mixed generations: %s", problem)
	default:
	}
	if count := <-reads; count < 1 {
		t.Fatal("no snapshots sampled")
	}
}

// TestFailedSubmissionKeepsOldServiceAndReleasesPort verifies a rollback
// leaves the previous service usable and returns every staged socket before
// Apply returns, including sockets removed from the next configuration.
func TestFailedSubmissionKeepsOldServiceAndReleasesPort(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "ok") }))
	defer up.Close()
	base := sharedPortRule(t, "base", "base.example", up.URL)
	m := NewManager()
	defer m.Close()
	if err := m.Apply([]Rule{base}, nil); err != nil {
		t.Fatal(err)
	}
	if got := body(t, request(t, base, base.Domain, "/")); got != "ok" {
		t.Fatal(got)
	}

	extra := sharedPortRule(t, "extra", "extra.example", up.URL)
	next := []Rule{base, extra}
	if err := m.Apply(next, func() error { return errors.New("save failed") }); err == nil {
		t.Fatal("save failure ignored")
	}
	// The staged socket must be free before the call returned.
	l, err := net.Listen(extra.Network, extra.address())
	if err != nil {
		t.Fatal("staged listener leaked past submission return", err)
	}
	l.Close()
	if got := body(t, request(t, base, base.Domain, "/")); got != "ok" {
		t.Fatal("old service degraded after failed submission", got)
	}
	status := m.Status()
	if len(status) != 1 || !status[0].Listening || status[0].ID != "base" {
		t.Fatalf("status desynchronized after failure: %+v", status)
	}

	// A submission that drops the existing listener must release its port
	// before returning, so a later submission can reuse it immediately.
	if err := m.Apply(nil, nil); err != nil {
		t.Fatal(err)
	}
	l, err = net.Listen(base.Network, base.address())
	if err != nil {
		t.Fatal("disabled port still held after submission return", err)
	}
	l.Close()
	if status := m.Status(); len(status) != 0 {
		t.Fatalf("status lists removed rule: %+v", status)
	}
}

// TestStatusMirrorsAccessibility checks that the reported listening state
// matches whether the domain actually answers, both before and after commit.
func TestStatusMirrorsAccessibility(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "ok") }))
	defer up.Close()
	a := sharedPortRule(t, "a", "a.example", up.URL)
	b := sharedPortRule(t, "b", "b.example", up.URL)
	m := NewManager()
	defer m.Close()
	if err := m.Apply([]Rule{a, b}, nil); err != nil {
		t.Fatal(err)
	}
	for _, r := range []Rule{a, b} {
		if got := request(t, r, r.Domain, "/").StatusCode; got != 200 {
			t.Fatalf("%s not reachable: %d", r.ID, got)
		}
	}
	for _, s := range m.Status() {
		if !s.Listening {
			t.Fatalf("%s reported down while reachable", s.ID)
		}
	}
}

// portIndex puts the first five rules on one shared port and spreads the rest.
func portIndex(i int) int {
	if i < 5 {
		return 0
	}
	return 1 + (i-5)%4
}

// TestSubmitPerformanceBudget measures the sampled latency from Apply return
// to every domain answering, plus concurrent status polling.
func TestSubmitPerformanceBudget(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "ok") }))
	defer up.Close()
	targets := []string{up.URL, up.URL + "/v2", up.URL + "/v3"}
	// Five domains share one port; the other 15 rules spread across four
	// further ports, matching the stated 20-rule / 5-shared-domain budget.
	build := func(gen int) []Rule {
		ports := make([]int, 0, 5)
		for i := 0; i < 5; i++ {
			l, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			ports = append(ports, l.Addr().(*net.TCPAddr).Port)
			l.Close()
		}
		var rules []Rule
		for i := 0; i < 20; i++ {
			rules = append(rules, Rule{
				ID: fmt.Sprintf("r-%d", i), Name: fmt.Sprintf("r-%d", i), Domain: fmt.Sprintf("d%d.example", i),
				Network: "tcp4", ListenAddress: "127.0.0.1", ListenPort: ports[portIndex(i)], Target: targets[(i+gen)%len(targets)], TimeoutSec: 1,
			})
		}
		return rules
	}
	m := NewManager()
	defer m.Close()
	if err := m.Apply(build(0), nil); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()

	var samples []time.Duration
	for gen := 1; gen <= 25; gen++ {
		rules := build(gen)
		start := time.Now()
		if err := m.Apply(rules, nil); err != nil {
			t.Fatal(err)
		}
		for {
			var wg sync.WaitGroup
			var mu sync.Mutex
			missing := 0
			for _, r := range rules {
				wg.Add(1)
				go func(r Rule) {
					defer wg.Done()
					req, _ := http.NewRequest("GET", "http://"+r.address()+"/", nil)
					req.Host = r.Domain
					res, err := client.Do(req)
					if err != nil {
						mu.Lock()
						missing++
						mu.Unlock()
						return
					}
					res.Body.Close()
				}(r)
			}
			wg.Wait()
			if missing == 0 {
				break
			}
			if time.Since(start) > 3*time.Second {
				t.Fatalf("%d rules never became reachable", missing)
			}
			time.Sleep(time.Millisecond)
		}
		samples = append(samples, time.Since(start))
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	p95 := samples[(len(samples)*95+99)/100-1]
	t.Logf("submit-to-reachable: median=%v p95=%v max=%v", samples[len(samples)/2], p95, samples[len(samples)-1])
	if p95 > 300*time.Millisecond {
		t.Fatalf("submit-to-reachable P95 %v exceeds 300ms", p95)
	}

	var wg sync.WaitGroup
	var statusMu sync.Mutex
	var statusSamples []time.Duration
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var local []time.Duration
			for j := 0; j < 20; j++ {
				start := time.Now()
				m.Status()
				local = append(local, time.Since(start))
			}
			statusMu.Lock()
			statusSamples = append(statusSamples, local...)
			statusMu.Unlock()
		}()
	}
	wg.Wait()
	sort.Slice(statusSamples, func(i, j int) bool { return statusSamples[i] < statusSamples[j] })
	statusP95 := statusSamples[(len(statusSamples)*95+99)/100-1]
	t.Logf("status query under 50 concurrent callers: p95=%v max=%v", statusP95, statusSamples[len(statusSamples)-1])
	if statusP95 > 100*time.Millisecond {
		t.Fatalf("status query P95 %v exceeds 100ms", statusP95)
	}
}

// TestConfigSwitchKeepsInflightTransfer starts a request against the old
// target, switches the same domain mid-flight, and verifies the transfer
// finishes against the old upstream while later requests see the new one.
func TestConfigSwitchKeepsInflightTransfer(t *testing.T) {
	release := make(chan struct{})
	reached := make(chan struct{}, 1)
	oldUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case reached <- struct{}{}:
		default:
		}
		<-release
		fmt.Fprint(w, "old-target")
	}))
	defer oldUp.Close()
	newUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { fmt.Fprint(w, "new-target") }))
	defer newUp.Close()
	r := sharedPortRule(t, "switch", "switch.example", oldUp.URL)
	r.TimeoutSec = 30 // the upstream deliberately holds the response open
	r.AuthEnabled = true
	r.Username = "reader"
	r.Password = "old-secret"
	rules, err := Prepare([]Rule{r}, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := NewManager()
	defer m.Close()
	if err := m.Apply(rules, nil); err != nil {
		t.Fatal(err)
	}
	inflight, _ := http.NewRequest("GET", "http://"+r.address(), nil)
	inflight.Host = r.Domain
	inflight.SetBasicAuth("reader", "old-secret")
	client := &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 10 * time.Second}
	defer client.CloseIdleConnections()
	type result struct {
		body string
		err  error
	}
	done := make(chan result, 1)
	go func() {
		res, err := client.Do(inflight)
		if err != nil {
			done <- result{err: err}
			return
		}
		done <- result{body: body(t, res)}
	}()
	// Wait until the request has passed authentication and reached the old
	// upstream, so the switch really happens mid-transfer.
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request never reached the old upstream")
	}
	next := r
	next.Target = newUp.URL
	next.Password = "new-secret"
	nextRules, err := Prepare([]Rule{next}, rules)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(nextRules, nil); err != nil {
		t.Fatal(err)
	}
	// New requests already see the new credential + target.
	check, _ := http.NewRequest("GET", "http://"+r.address(), nil)
	check.Host = r.Domain
	check.SetBasicAuth("reader", "new-secret")
	if res, err := client.Do(check); err != nil || body(t, res) != "new-target" {
		t.Fatalf("new generation not applied: %v %v", err, res)
	}
	old, _ := http.NewRequest("GET", "http://"+r.address(), nil)
	old.Host = r.Domain
	old.SetBasicAuth("reader", "old-secret")
	if res, err := client.Do(old); err != nil || res.StatusCode != 401 {
		t.Fatalf("old credential still accepted: %v %v", err, res)
	}
	close(release)
	res := <-done
	if res.err != nil || res.body != "old-target" {
		t.Fatal("in-flight transfer switched target or credentials", res.err, res.body)
	}
}

// TestSpeedTestSurvivesCredentialSwitch issues a speed-test session, then
// changes the domain's login mid-run. The transfer begun under the old
// credentials must keep working, and the session must not be re-checked
// against the new password.
func TestSpeedTestSurvivesCredentialSwitch(t *testing.T) {
	r := sharedPortRule(t, "speed", "speed.example", "")
	r.Type = "speedtest"
	r.Target = ""
	r.TimeoutSec = 0
	r.AuthEnabled = true
	r.Username = "reader"
	r.Password = "old-secret"
	rules, err := Prepare([]Rule{r}, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The admission budget is process-global; isolate this test from any
	// session left behind by earlier tests in the same binary.
	previousAdmission := speedSlots
	speedSlots = &speedAdmission{sessions: map[string]*speedSession{}}
	defer func() { speedSlots = previousAdmission }()
	m := NewManager()
	defer m.Close()
	if err := m.Apply(rules, nil); err != nil {
		t.Fatal(err)
	}
	client := &http.Client{Timeout: 5 * time.Second}
	defer client.CloseIdleConnections()

	start := func(password string) (*http.Response, string) {
		t.Helper()
		// A same-origin POST: Origin must match Host or admission rejects it.
		req, _ := http.NewRequest("POST", "http://"+r.address()+"?dws_test=start", nil)
		req.Host = r.Domain
		req.Header.Set("Origin", "http://"+r.Domain)
		req.SetBasicAuth("reader", password)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != 200 {
			return res, ""
		}
		var payload struct {
			Session string `json:"session"`
		}
		json.NewDecoder(res.Body).Decode(&payload)
		res.Body.Close()
		return res, payload.Session
	}
	res, token := start("old-secret")
	res.Body.Close()
	if token == "" {
		t.Fatal("no session issued")
	}

	next := r
	next.Password = "new-secret"
	nextRules, err := Prepare([]Rule{next}, rules)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Apply(nextRules, nil); err != nil {
		t.Fatal(err)
	}

	// The old login is gone for new visitors...
	oldStart, _ := start("old-secret")
	if oldStart.StatusCode != 401 {
		t.Fatalf("old credential still starts a session: %d", oldStart.StatusCode)
	}
	oldStart.Body.Close()
	// ...but the in-flight session's transfers continue without re-auth.
	transfer, _ := http.NewRequest("GET", "http://"+r.address()+"?dws_test=download&bytes=2048&session="+token, nil)
	transfer.Host = r.Domain
	out, err := client.Do(transfer)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Body.Close()
	if out.StatusCode != 200 {
		t.Fatalf("in-flight session transfer rejected after switch: %d", out.StatusCode)
	}
	if n, _ := io.Copy(io.Discard, out.Body); n != 2048 {
		t.Fatalf("transfer truncated: %d", n)
	}

	// Stopping with the token also works without the (now stale) login, so the
	// slot is never stranded after a credential change.
	stop, _ := http.NewRequest("POST", "http://"+r.address()+"?dws_test=stop&session="+token, nil)
	stop.Host = r.Domain
	stop.Header.Set("Origin", "http://"+r.Domain)
	stopRes, err := client.Do(stop)
	if err != nil {
		t.Fatal(err)
	}
	stopRes.Body.Close()
	if stopRes.StatusCode != 204 {
		t.Fatalf("token stop rejected after switch: %d", stopRes.StatusCode)
	}

	// Without a session token the same transfer endpoint still requires auth.
	bare, _ := http.NewRequest("GET", "http://"+r.address()+"?dws_test=download&bytes=8", nil)
	bare.Host = r.Domain
	bareRes, err := client.Do(bare)
	if err != nil {
		t.Fatal(err)
	}
	defer bareRes.Body.Close()
	if bareRes.StatusCode != 401 {
		t.Fatalf("token bypassed authentication: %d", bareRes.StatusCode)
	}
}
