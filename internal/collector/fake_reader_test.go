package collector

import (
	"context"
	"errors"
	"sync"
	"time"
)

// fakeReader is an in-memory redisReader used to test caching, single-flight
// and failure isolation without a real server.
type fakeReader struct {
	mu         sync.Mutex
	data       map[string]map[string]map[string]string // db -> key -> fields
	keys       map[string]map[string]struct{}          // db -> key -> present (for scan)
	failKeys   map[string]string                       // db/key -> error message
	calls      map[string]int                          // operation counters
	totalCalls int
	delay      time.Duration
	block      chan struct{}
}

func newFakeReader() *fakeReader {
	return &fakeReader{
		data:     map[string]map[string]map[string]string{},
		keys:     map[string]map[string]struct{}{},
		failKeys: map[string]string{},
		calls:    map[string]int{},
	}
}

func (f *fakeReader) seed(db, key string, fields map[string]string) {
	f.mu.Lock()
	defer f.mu.Unlock()

	if f.data[db] == nil {
		f.data[db] = map[string]map[string]string{}
	}
	if f.keys[db] == nil {
		f.keys[db] = map[string]struct{}{}
	}

	f.data[db][key] = fields
	f.keys[db][key] = struct{}{}
	f.totalCalls = 0
}

func (f *fakeReader) failOn(db, key, message string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failKeys[db+"/"+key] = message
}

func (f *fakeReader) recoverAll() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failKeys = map[string]string{}
}

func (f *fakeReader) setDelay(delay time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delay = delay
}

func (f *fakeReader) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.totalCalls
}

func (f *fakeReader) record(db, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.calls[db+"/"+key]++
	f.totalCalls++

	if message, ok := f.failKeys[db+"/"+key]; ok {
		return errors.New(message)
	}

	return nil
}

func (f *fakeReader) wait(ctx context.Context) error {
	f.mu.Lock()
	block := f.block
	delay := f.delay
	f.mu.Unlock()

	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}

func (f *fakeReader) HgetAllFromDb(ctx context.Context, dbName, key string) (map[string]string, error) {
	if err := f.record(dbName, key); err != nil {
		return nil, err
	}

	if err := f.wait(ctx); err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	return f.data[dbName][key], nil
}

func (f *fakeReader) HgetAllManyFromDb(ctx context.Context, dbName string, keys []string) (map[string]map[string]string, error) {
	result := make(map[string]map[string]string, len(keys))

	for _, key := range keys {
		if err := f.record(dbName, key); err != nil {
			return nil, err
		}

		if err := f.wait(ctx); err != nil {
			return nil, err
		}

		f.mu.Lock()
		result[key] = f.data[dbName][key]
		f.mu.Unlock()
	}

	return result, nil
}

func (f *fakeReader) ScanKeysFromDb(ctx context.Context, dbName, pattern string) ([]string, error) {
	if err := f.record(dbName+"|scan", pattern); err != nil {
		return nil, err
	}

	if err := f.wait(ctx); err != nil {
		return nil, err
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	var keys []string
	for key := range f.keys[dbName] {
		if matchGlob(pattern, key) {
			keys = append(keys, key)
		}
	}

	return keys, nil
}

// matchGlob supports the only pattern shape used by the collectors: a literal
// prefix followed by a trailing '*'.
func matchGlob(pattern, key string) bool {
	if pattern == "*" {
		return true
	}

	prefix := pattern
	if len(pattern) > 0 && pattern[len(pattern)-1] == '*' {
		prefix = pattern[:len(pattern)-1]
	}

	return len(key) >= len(prefix) && key[:len(prefix)] == prefix
}

var _ redisReader = (*fakeReader)(nil)
