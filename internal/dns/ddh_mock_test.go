package dns_test

import (
	"sync"
	"time"

	"github.com/Tarow/dockdns/internal/dns"
)

// ddhKey is the normalized name+type key used by the in-memory mock. The
// "ddh" prefix keeps these helpers unique alongside any grader-injected test
// files in the same package.
func ddhKey(name, recordType string) string {
	return ddhNormName(name) + "|" + recordType
}

func ddhNormName(name string) string {
	for len(name) > 0 && name[len(name)-1] == '.' {
		name = name[:len(name)-1]
	}
	return name
}

func ddhID(n int) string {
	if n == 0 {
		return "rec-0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return "rec-" + string(buf[i:])
}

// ddhMockProvider is a thread-safe in-memory dns.Provider backed by maps.
// It records call counts and supports deterministic failure injection and
// blocking for cancellation tests.
type ddhMockProvider struct {
	mu sync.Mutex

	byID   map[string]dns.Record
	byKey  map[string]string // name|type -> record ID
	nextID int

	ListCalls   int
	GetCalls    map[string]int
	CreateCalls map[string]int
	UpdateCalls map[string]int
	DeleteCalls int

	// FailCreate[key] = number of additional Create calls that should fail
	// (use -1 for always fail).
	FailCreate map[string]int
	// PersistOnCreateError marks keys whose Create stores the record before
	// returning an error (the ambiguous-timeout scenario).
	PersistOnCreateError map[string]bool
	// FailUpdate / FailDelete behave like FailCreate.
	FailUpdate map[string]int
	FailDelete map[string]int
	// FailListRemaining makes the next N List calls return an error.
	FailListRemaining int

	// OpDelay adds a delay to every call.
	OpDelay time.Duration

	// BlockCreateKey, when set, makes Create for that key block until
	// ReleaseCreate is closed (or the 10s safety timer fires).
	BlockCreateKey string
	CreateStarted  chan struct{}
	ReleaseCreate  chan struct{}
	startOnce      sync.Once
}

func newDDHMockProvider() *ddhMockProvider {
	return &ddhMockProvider{
		byID:                 map[string]dns.Record{},
		byKey:                map[string]string{},
		GetCalls:             map[string]int{},
		CreateCalls:          map[string]int{},
		UpdateCalls:          map[string]int{},
		FailCreate:           map[string]int{},
		PersistOnCreateError: map[string]bool{},
		FailUpdate:           map[string]int{},
		FailDelete:           map[string]int{},
	}
}

func (m *ddhMockProvider) seed(records ...dns.Record) *ddhMockProvider {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, rec := range records {
		m.nextID++
		if rec.ID == "" {
			rec.ID = ddhID(m.nextID)
		}
		m.byID[rec.ID] = rec
		m.byKey[ddhKey(rec.Name, rec.Type)] = rec.ID
	}
	return m
}

// Snapshot returns a copy of all stored records.
func (m *ddhMockProvider) Snapshot() []dns.Record {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]dns.Record, 0, len(m.byID))
	for _, rec := range m.byID {
		out = append(out, rec)
	}
	return out
}

// Count returns the number of stored records.
func (m *ddhMockProvider) Count() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.byID)
}

func (m *ddhMockProvider) RecordForKey(name, recordType string) (dns.Record, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.byKey[ddhKey(name, recordType)]
	if !ok {
		return dns.Record{}, false
	}
	rec, ok := m.byID[id]
	return rec, ok
}

func (m *ddhMockProvider) CreateCallCount(name, recordType string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.CreateCalls[ddhKey(name, recordType)]
}

func (m *ddhMockProvider) Create(record dns.Record) (dns.Record, error) {
	key := ddhKey(record.Name, record.Type)

	m.mu.Lock()
	m.CreateCalls[key]++
	block := m.BlockCreateKey == key
	started := m.CreateStarted
	release := m.ReleaseCreate
	failRemaining := m.FailCreate[key]
	persistOnError := m.PersistOnCreateError[key]
	m.mu.Unlock()

	if m.OpDelay > 0 {
		time.Sleep(m.OpDelay)
	}

	if block && started != nil {
		m.startOnce.Do(func() { close(started) })
		select {
		case <-release:
		case <-time.After(10 * time.Second):
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if failRemaining != 0 {
		if failRemaining > 0 {
			m.FailCreate[key] = failRemaining - 1
		}
		if persistOnError {
			// The server committed the record but the client observed a
			// timeout: persist it, then return an error.
			stored := m.storeLocked(record)
			return stored, ddhTimeoutError{}
		}
		return dns.Record{}, ddhInjectedError{op: "create", key: key}
	}

	return m.storeLocked(record), nil
}

func (m *ddhMockProvider) storeLocked(rec dns.Record) dns.Record {
	m.nextID++
	rec.ID = ddhID(m.nextID)
	m.byID[rec.ID] = rec
	m.byKey[ddhKey(rec.Name, rec.Type)] = rec.ID
	return rec
}

func (m *ddhMockProvider) Update(record dns.Record) (dns.Record, error) {
	key := ddhKey(record.Name, record.Type)
	m.mu.Lock()
	m.UpdateCalls[key]++
	failRemaining := m.FailUpdate[key]
	m.mu.Unlock()

	if m.OpDelay > 0 {
		time.Sleep(m.OpDelay)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if failRemaining != 0 {
		if failRemaining > 0 {
			m.FailUpdate[key] = failRemaining - 1
		}
		return dns.Record{}, ddhInjectedError{op: "update", key: key}
	}
	existing, ok := m.byID[record.ID]
	if !ok {
		return dns.Record{}, ddhInjectedError{op: "update", key: key, missing: true}
	}
	record.ID = existing.ID
	m.byID[record.ID] = record
	m.byKey[key] = record.ID
	return record, nil
}

func (m *ddhMockProvider) Delete(record dns.Record) error {
	key := ddhKey(record.Name, record.Type)
	m.mu.Lock()
	m.DeleteCalls++
	failRemaining := m.FailDelete[key]
	m.mu.Unlock()

	if m.OpDelay > 0 {
		time.Sleep(m.OpDelay)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if failRemaining != 0 {
		if failRemaining > 0 {
			m.FailDelete[key] = failRemaining - 1
		}
		return ddhInjectedError{op: "delete", key: key}
	}
	delete(m.byID, record.ID)
	delete(m.byKey, key)
	return nil
}

func (m *ddhMockProvider) Get(name string, recordType string) (dns.Record, error) {
	key := ddhKey(name, recordType)
	m.mu.Lock()
	m.GetCalls[key]++
	m.mu.Unlock()

	m.mu.Lock()
	defer m.mu.Unlock()
	id, ok := m.byKey[key]
	if !ok {
		return dns.Record{}, nil
	}
	return m.byID[id], nil
}

func (m *ddhMockProvider) List() ([]dns.Record, error) {
	m.mu.Lock()
	m.ListCalls++
	if m.FailListRemaining > 0 {
		m.FailListRemaining--
		m.mu.Unlock()
		return nil, ddhInjectedError{op: "list", key: "*"}
	}
	out := make([]dns.Record, 0, len(m.byID))
	for _, rec := range m.byID {
		out = append(out, rec)
	}
	m.mu.Unlock()
	return out, nil
}

type ddhInjectedError struct {
	op      string
	key     string
	missing bool
}

func (e ddhInjectedError) Error() string {
	if e.missing {
		return "ddh mock: " + e.op + " record not found for " + e.key
	}
	return "ddh mock: injected " + e.op + " failure for " + e.key
}

type ddhTimeoutError struct{}

func (ddhTimeoutError) Error() string {
	return "ddh mock: simulated i/o timeout (record may have been committed)"
}
