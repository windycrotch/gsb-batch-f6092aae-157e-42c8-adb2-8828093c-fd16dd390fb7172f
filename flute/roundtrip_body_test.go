package flute_test

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/suzuki-shunsuke/flute/v2/flute"
)

const stageBody = `{"name": "foo", "email": "foo@example.com"}`

// TestTransport_RoundTrip_BodyConsistentAcrossStages checks that the matcher,
// tester, and response stages all see the same request body even when custom
// Match/Test/Response functions consume the body.
func TestTransport_RoundTrip_BodyConsistentAcrossStages(t *testing.T) {
	var matchBody, testBody string
	transport := flute.Transport{
		T: t,
		Services: []flute.Service{
			{
				Endpoint: "http://example.com",
				Routes: []flute.Route{
					{
						Name: "create a user",
						Matcher: flute.Matcher{
							Method:     http.MethodPost,
							Path:       "/users",
							BodyString: stageBody,
							Match: func(req *http.Request) (bool, error) {
								b, err := io.ReadAll(req.Body)
								if err != nil {
									return false, err
								}
								matchBody = string(b)
								return true, nil
							},
						},
						Tester: flute.Tester{
							BodyString: stageBody,
							Test: func(t *testing.T, req *http.Request, _ flute.Service, _ flute.Route) {
								b, err := io.ReadAll(req.Body)
								require.NoError(t, err)
								testBody = string(b)
							},
						},
						Response: flute.Response{
							Response: func(req *http.Request) (*http.Response, error) {
								b, err := io.ReadAll(req.Body)
								if err != nil {
									return nil, err
								}
								return &http.Response{
									StatusCode: http.StatusOK,
									Body:       io.NopCloser(bytes.NewReader(b)),
								}, nil
							},
						},
					},
				},
			},
		},
	}

	req, err := http.NewRequest(http.MethodPost, "http://example.com/users", strings.NewReader(stageBody))
	require.NoError(t, err)
	resp, err := transport.RoundTrip(req)
	require.NoError(t, err)
	respBody, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	resp.Body.Close()

	assert.Equal(t, stageBody, matchBody, "the custom matcher should see the full body")
	assert.Equal(t, stageBody, testBody, "the custom tester should see the full body")
	assert.Equal(t, stageBody, string(respBody), "the response function should see the full body")
}

type trackReadCloser struct {
	io.Reader
	closed *atomic.Bool
}

func (t *trackReadCloser) Close() error {
	t.closed.Store(true)
	return nil
}

// TestTransport_RoundTrip_RequestBodyClosed checks that the original request
// body is closed after RoundTrip and doesn't leak.
func TestTransport_RoundTrip_RequestBodyClosed(t *testing.T) {
	newTransport := func() flute.Transport {
		return flute.Transport{
			Services: []flute.Service{
				{
					Endpoint: "http://example.com",
					Routes: []flute.Route{
						{
							Matcher: flute.Matcher{
								Method:     http.MethodPost,
								Path:       "/users",
								BodyString: stageBody,
							},
							Response: flute.Response{
								Base:       http.Response{StatusCode: http.StatusCreated},
								BodyString: `{"id": 10}`,
							},
						},
					},
				},
			},
		}
	}

	t.Run("body without GetBody", func(t *testing.T) {
		closed := &atomic.Bool{}
		transport := newTransport()
		req := &http.Request{
			URL:    &url.URL{Scheme: "http", Host: "example.com", Path: "/users"},
			Method: http.MethodPost,
			Body:   &trackReadCloser{Reader: strings.NewReader(stageBody), closed: closed},
		}
		resp, err := transport.RoundTrip(req)
		require.NoError(t, err)
		resp.Body.Close()
		assert.True(t, closed.Load(), "the original request body should be closed")
	})

	t.Run("body with GetBody", func(t *testing.T) {
		closed := &atomic.Bool{}
		transport := newTransport()
		req, err := http.NewRequest(http.MethodPost, "http://example.com/users", nil)
		require.NoError(t, err)
		req.Body = &trackReadCloser{Reader: strings.NewReader(stageBody), closed: closed}
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(strings.NewReader(stageBody)), nil
		}
		resp, err := transport.RoundTrip(req)
		require.NoError(t, err)
		resp.Body.Close()
		assert.True(t, closed.Load(), "the original request body should be closed")
	})
}

// TestTransport_RoundTrip_RetrySameRequest checks that the same request
// object can be retried and every attempt matches and returns the response.
func TestTransport_RoundTrip_RetrySameRequest(t *testing.T) {
	newTransport := func() flute.Transport {
		return flute.Transport{
			Services: []flute.Service{
				{
					Endpoint: "http://example.com",
					Routes: []flute.Route{
						{
							Matcher: flute.Matcher{
								Method:     http.MethodPost,
								Path:       "/users",
								BodyString: stageBody,
							},
							Response: flute.Response{
								Base:       http.Response{StatusCode: http.StatusCreated},
								BodyString: `{"id": 10}`,
							},
						},
					},
				},
			},
		}
	}

	t.Run("request created by http.NewRequest", func(t *testing.T) {
		transport := newTransport()
		req, err := http.NewRequest(http.MethodPost, "http://example.com/users", strings.NewReader(stageBody))
		require.NoError(t, err)
		for i := range 3 {
			resp, err := transport.RoundTrip(req)
			require.NoError(t, err, "attempt %d", i)
			assert.Equal(t, http.StatusCreated, resp.StatusCode, "attempt %d", i)
			resp.Body.Close()
		}
	})

	t.Run("manually built request without GetBody", func(t *testing.T) {
		transport := newTransport()
		req := &http.Request{
			URL:    &url.URL{Scheme: "http", Host: "example.com", Path: "/users"},
			Method: http.MethodPost,
			Body:   io.NopCloser(strings.NewReader(stageBody)),
		}
		for i := range 3 {
			resp, err := transport.RoundTrip(req)
			require.NoError(t, err, "attempt %d", i)
			assert.Equal(t, http.StatusCreated, resp.StatusCode, "attempt %d", i)
			resp.Body.Close()
		}
	})
}

// TestTransport_RoundTrip_Concurrent checks that concurrent requests through
// the same Transport don't interfere with each other: matching, testing, and
// response bodies must be correct for every request.
func TestTransport_RoundTrip_Concurrent(t *testing.T) {
	const (
		numRoutes    = 8
		numGoroutine = 32
		numLoop      = 500
	)
	routes := make([]flute.Route, numRoutes)
	for i := range routes {
		i := i
		routes[i] = flute.Route{
			Name: fmt.Sprintf("route-%d", i),
			Matcher: flute.Matcher{
				Method:     http.MethodPost,
				Path:       fmt.Sprintf("/route-%d", i),
				BodyString: fmt.Sprintf(`{"id": %d}`, i),
			},
			Tester: flute.Tester{
				BodyString: fmt.Sprintf(`{"id": %d}`, i),
			},
			Response: flute.Response{
				Base:       http.Response{StatusCode: http.StatusOK},
				BodyString: fmt.Sprintf(`{"result": %d}`, i),
			},
		}
	}
	transport := flute.Transport{
		T: t,
		Services: []flute.Service{
			{
				Endpoint: "http://example.com",
				Routes:   routes,
			},
		},
	}

	var wg sync.WaitGroup
	for g := range numGoroutine {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := range numLoop {
				id := (g + i) % numRoutes
				req, err := http.NewRequest(
					http.MethodPost,
					fmt.Sprintf("http://example.com/route-%d", id),
					strings.NewReader(fmt.Sprintf(`{"id": %d}`, id)),
				)
				if err != nil {
					t.Error(err)
					return
				}
				resp, err := transport.RoundTrip(req)
				if err != nil {
					t.Error(err)
					return
				}
				b, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil {
					t.Error(err)
					return
				}
				if exp := fmt.Sprintf(`{"result": %d}`, id); string(b) != exp {
					t.Errorf("goroutine %d loop %d: response body should be %q but got %q", g, i, exp, string(b))
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

// TestTransport_RoundTrip_ConcurrentSameRequest checks that requests created
// by http.NewRequest (which sets GetBody) can be reused concurrently.
func TestTransport_RoundTrip_ConcurrentSameRequest(t *testing.T) {
	transport := flute.Transport{
		Services: []flute.Service{
			{
				Endpoint: "http://example.com",
				Routes: []flute.Route{
					{
						Matcher: flute.Matcher{
							Method:     http.MethodPost,
							Path:       "/users",
							BodyString: stageBody,
						},
						Response: flute.Response{
							Base:       http.Response{StatusCode: http.StatusCreated},
							BodyString: `{"id": 10}`,
						},
					},
				},
			},
		},
	}

	const numGoroutine = 32
	var wg sync.WaitGroup
	for range numGoroutine {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, err := http.NewRequest(http.MethodPost, "http://example.com/users", strings.NewReader(stageBody))
			if err != nil {
				t.Error(err)
				return
			}
			for range 50 {
				resp, err := transport.RoundTrip(req)
				if err != nil {
					t.Error(err)
					return
				}
				b, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil {
					t.Error(err)
					return
				}
				if string(b) != `{"id": 10}` {
					t.Errorf("unexpected response body: %q", string(b))
					return
				}
			}
		}()
	}
	wg.Wait()
}

// TestTransport_RoundTrip_ConcurrentSameRouteStableBody checks that the
// response body of a route hit concurrently is stable.
func TestTransport_RoundTrip_ConcurrentSameRouteStableBody(t *testing.T) {
	const body = `{"message": "hello"}`
	transport := flute.Transport{
		Services: []flute.Service{
			{
				Endpoint: "http://example.com",
				Routes: []flute.Route{
					{
						Matcher: flute.Matcher{
							Method: http.MethodGet,
							Path:   "/hello",
						},
						Response: flute.Response{
							Base:       http.Response{StatusCode: http.StatusOK},
							BodyString: body,
						},
					},
				},
			},
		},
	}

	const numGoroutine = 32
	bodies := make([]string, numGoroutine)
	var wg sync.WaitGroup
	for g := range numGoroutine {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			req, err := http.NewRequest(http.MethodGet, "http://example.com/hello", nil)
			if err != nil {
				t.Error(err)
				return
			}
			resp, err := transport.RoundTrip(req)
			if err != nil {
				t.Error(err)
				return
			}
			b, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil {
				t.Error(err)
				return
			}
			bodies[g] = string(b)
		}(g)
	}
	wg.Wait()
	for g, b := range bodies {
		assert.Equal(t, body, b, "goroutine %d", g)
	}
}

type echoRoundTripper struct{}

func (echoRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	var b []byte
	if req.Body != nil {
		var err error
		b, err = io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		req.Body.Close()
	}
	return &http.Response{
		Request:    req,
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(bytes.NewReader(b)),
	}, nil
}

// TestTransport_RoundTrip_FallbackSeesBody checks that the fallback Transport
// receives the request with the body intact even though the matcher already
// read it.
func TestTransport_RoundTrip_FallbackSeesBody(t *testing.T) {
	transport := flute.Transport{
		Services: []flute.Service{
			{
				Endpoint: "http://example.com",
				Routes: []flute.Route{
					{
						Matcher: flute.Matcher{
							Method:     http.MethodPost,
							Path:       "/other",
							BodyString: `{"unrelated": true}`,
						},
					},
				},
			},
		},
		Transport: echoRoundTripper{},
	}

	req, err := http.NewRequest(http.MethodPost, "http://example.com/users", strings.NewReader(stageBody))
	require.NoError(t, err)
	resp, err := transport.RoundTrip(req)
	require.NoError(t, err)
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, stageBody, string(b), "the fallback transport should see the full body")
}

// TestTransport_RoundTrip_NoMatchedRoute checks that a request matching no
// route gets a 404 response when no fallback Transport is configured.
func TestTransport_RoundTrip_NoMatchedRoute(t *testing.T) {
	transport := flute.Transport{
		Services: []flute.Service{
			{
				Endpoint: "http://example.com",
				Routes: []flute.Route{
					{
						Matcher: flute.Matcher{
							Method: http.MethodGet,
							Path:   "/users",
						},
					},
				},
			},
		},
	}
	req, err := http.NewRequest(http.MethodPost, "http://example.com/posts?draft=true", strings.NewReader(stageBody))
	require.NoError(t, err)
	resp, err := transport.RoundTrip(req)
	require.NoError(t, err)
	b, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	resp.Body.Close()
	assert.Equal(t, http.StatusNotFound, resp.StatusCode)
	assert.JSONEq(t, `{"message": "no route matches the request"}`, string(b))
}

// newLargeTransport returns a Transport with numSvc services and numRoutes
// routes per service. The returned request URL matches the last route of the
// last service, which is the worst case for the route traversal.
func newLargeTransport(numSvc, numRoutes int) (flute.Transport, string) {
	services := make([]flute.Service, numSvc)
	for i := range services {
		routes := make([]flute.Route, numRoutes)
		for j := range routes {
			routes[j] = flute.Route{
				Name: fmt.Sprintf("route-%d-%d", i, j),
				Matcher: flute.Matcher{
					Method:     http.MethodPost,
					Path:       fmt.Sprintf("/route-%d", j),
					BodyString: stageBody,
				},
				Response: flute.Response{
					Base:       http.Response{StatusCode: http.StatusOK},
					BodyString: `{"ok": true}`,
				},
			}
		}
		services[i] = flute.Service{
			Endpoint: fmt.Sprintf("http://svc-%d.example.com", i),
			Routes:   routes,
		}
	}
	return flute.Transport{Services: services}, fmt.Sprintf("http://svc-%d.example.com/route-%d", numSvc-1, numRoutes-1)
}

func newLargeRequest(rawURL string) *http.Request {
	u, err := url.Parse(rawURL)
	if err != nil {
		panic(err)
	}
	return &http.Request{
		URL:    u,
		Method: http.MethodPost,
		Body:   io.NopCloser(strings.NewReader(stageBody)),
		Header: http.Header{"Content-Type": []string{"application/json"}},
	}
}

func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	i := int(p*float64(len(sorted))) - 1
	if i < 0 {
		i = 0
	}
	return sorted[i]
}

// TestTransport_RoundTrip_Latency checks the performance requirements:
//   - P95 of a single RoundTrip is 2ms or less with 200 services * 20 routes
//   - P99 is 20ms or less when 32 goroutines run 500 loops each
func TestTransport_RoundTrip_Latency(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping the latency test in the short mode")
	}
	transport, rawURL := newLargeTransport(200, 20)

	// warm up
	for range 100 {
		resp, err := transport.RoundTrip(newLargeRequest(rawURL))
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}

	const n = 2000
	durs := make([]time.Duration, n)
	for i := range durs {
		req := newLargeRequest(rawURL)
		start := time.Now()
		resp, err := transport.RoundTrip(req)
		durs[i] = time.Since(start)
		require.NoError(t, err)
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	p95 := percentile(durs, 0.95)
	t.Logf("single RoundTrip: p50=%v p95=%v p99=%v max=%v",
		percentile(durs, 0.5), p95, percentile(durs, 0.99), durs[len(durs)-1])
	assert.LessOrEqual(t, p95, 2*time.Millisecond, "P95 of a single RoundTrip should be 2ms or less")

	const (
		numGoroutine = 32
		numLoop      = 500
	)
	results := make([][]time.Duration, numGoroutine)
	var wg sync.WaitGroup
	for g := range numGoroutine {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			ds := make([]time.Duration, numLoop)
			for i := range ds {
				req := newLargeRequest(rawURL)
				start := time.Now()
				resp, err := transport.RoundTrip(req)
				ds[i] = time.Since(start)
				if err != nil {
					t.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
			}
			results[g] = ds
		}(g)
	}
	wg.Wait()
	flat := make([]time.Duration, 0, numGoroutine*numLoop)
	for _, ds := range results {
		flat = append(flat, ds...)
	}
	sort.Slice(flat, func(i, j int) bool { return flat[i] < flat[j] })
	p99 := percentile(flat, 0.99)
	t.Logf("concurrent RoundTrip (%d goroutines x %d loops): p50=%v p95=%v p99=%v max=%v",
		numGoroutine, numLoop, percentile(flat, 0.5), percentile(flat, 0.95), p99, flat[len(flat)-1])
	assert.LessOrEqual(t, p99, 20*time.Millisecond, "P99 of concurrent RoundTrips should be 20ms or less")
}

// BenchmarkTransport_RoundTrip_200Services measures a single RoundTrip with
// 200 services and 20 routes per service.
func BenchmarkTransport_RoundTrip_200Services(b *testing.B) {
	transport, rawURL := newLargeTransport(200, 20)
	b.ResetTimer()
	for range b.N {
		resp, err := transport.RoundTrip(newLargeRequest(rawURL))
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
}

// BenchmarkTransport_RoundTrip_200Services_Parallel measures concurrent
// RoundTrips with 200 services and 20 routes per service.
func BenchmarkTransport_RoundTrip_200Services_Parallel(b *testing.B) {
	transport, rawURL := newLargeTransport(200, 20)
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			resp, err := transport.RoundTrip(newLargeRequest(rawURL))
			if err != nil {
				b.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	})
}
