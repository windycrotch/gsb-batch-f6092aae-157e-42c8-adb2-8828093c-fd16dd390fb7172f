// Command loadgen is a locally reproducible SSE load generator for the
// sse-rate-limited example (and any compatible server).
//
// It reproduces the operations pressure profile:
//
//   - BASELINE long-lived streams (default 200)
//   - CHURN short-lived connect/disconnect cycles per second (default 50)
//   - DURATION seconds of continuous mixed load (default 60)
//   - all traffic can be pinned to one egress IP via X-Forwarded-For to
//     demonstrate the shared per-IP quota and its exact reclaim behaviour
//
// Run the server first:
//
//	go run .                      # in examples/sse-rate-limited (server dir)
//
// Then in another terminal:
//
//	go run ./loadgen
//	go run ./loadgen -url http://127.0.0.1:8080 -baseline 200 -churn 50 -duration 60s
//
// Flags:
//
//	-url       server base URL
//	-baseline  number of long-lived streams held for the whole run
//	-churn     connect/disconnect cycles per second
//	-duration  test duration
//	-ip        fixed X-Forwarded-For value ("" -> simulated rotating IPs)
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	baseURL := flag.String("url", "http://127.0.0.1:8080", "server base URL")
	baseline := flag.Int("baseline", 200, "long-lived streams held open")
	churn := flag.Int("churn", 50, "connect/disconnect cycles per second")
	duration := flag.Duration("duration", 60*time.Second, "test duration")
	fixedIP := flag.String("ip", "", "fixed X-Forwarded-For IP; empty = rotating simulated IPs")
	flag.Parse()

	host := trimScheme(*baseURL)
	path := "/events"

	var live atomic.Int64
	var connectsOK, rejects, dialErrors atomic.Int64
	latencies := newRing(1 << 16)
	rejectLatencies := newRing(1024)

	// 1. Establish baseline streams.
	log.Printf("opening %d baseline streams ...", *baseline)
	baselineConns := make([]net.Conn, 0, *baseline)
	for i := 0; i < *baseline; i++ {
		ip := *fixedIP
		if ip == "" {
			ip = fmt.Sprintf("203.0.113.%d", 10+(i%8))
		}
		conn, lat, status := dial(host, path, ip)
		if status != http.StatusOK || conn == nil {
			log.Fatalf("baseline connect %d failed: status=%d", i, status)
		}
		baselineConns = append(baselineConns, conn)
		latencies.add(lat)
		live.Add(1)
		connectsOK.Add(1)
	}
	log.Printf("baseline established; starting %d connect/disconnect cycles/s for %s",
		*churn, *duration)

	stop := make(chan struct{})
	var wg sync.WaitGroup

	// 2. Churn load.
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(time.Second / time.Duration(*churn))
		defer ticker.Stop()
		i := 0
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				i++
				ip := *fixedIP
				if ip == "" {
					ip = fmt.Sprintf("203.0.113.%d", 20+(i%4))
				}
				wg.Add(1)
				go func(i int) {
					defer wg.Done()
					conn, lat, status := dial(host, path, ip)
					switch {
					case status == http.StatusTooManyRequests:
						rejects.Add(1)
						rejectLatencies.add(lat)
						return
					case conn == nil:
						dialErrors.Add(1)
						return
					}
					latencies.add(lat)
					connectsOK.Add(1)
					live.Add(1)
					hold := time.Duration(40+(i%17)*10) * time.Millisecond
					select {
					case <-time.After(hold):
					case <-stop:
					}
					conn.Close()
					live.Add(-1)
				}(i)
			}
		}
	}()

	// 3. Periodic stats line against the server's own bookkeeping.
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				resp, err := http.Get(*baseURL + "/stats")
				if err != nil {
					log.Printf("stats: %v", err)
					continue
				}
				buf, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
				resp.Body.Close()
				log.Printf("live clients=%d  server stats=%s", live.Load(), strings.TrimSpace(string(buf)))
			}
		}
	}()

	time.Sleep(*duration)
	close(stop)
	wg.Wait()

	for _, c := range baselineConns {
		c.Close()
		live.Add(-1)
	}
	time.Sleep(500 * time.Millisecond) // give server watchers time to reclaim

	p95, p99, maxLat := latencies.percentiles()
	rp95, rp99, rmax := rejectLatencies.percentiles()

	fmt.Println()
	fmt.Println("================ loadgen report ================")
	fmt.Printf("duration=%s baseline=%d churn=%d/s\n", *duration, *baseline, *churn)
	fmt.Printf("connects ok=%d rejected(429)=%d dial errors=%d\n",
		connectsOK.Load(), rejects.Load(), dialErrors.Load())
	fmt.Printf("connect latency: P95=%v P99=%v max=%v (targets 50ms / 120ms)\n", p95, p99, maxLat)
	if rejects.Load() > 0 {
		fmt.Printf("429 latency:     P95=%v P99=%v max=%v (target max 10ms)\n", rp95, rp99, rmax)
	}
	fmt.Println("Compare active_streams vs your actual clients via GET /stats;")
	fmt.Println("watch the OS process RSS — it must stay flat (growth <= 32 MiB).")
}

func trimScheme(u string) string {
	for _, p := range []string{"http://", "https://"} {
		if len(u) > len(p) && u[:len(p)] == p {
			return u[len(p):]
		}
	}
	return u
}

func dial(host, path, xff string) (net.Conn, time.Duration, int) {
	conn, err := net.DialTimeout("tcp", host, 5*time.Second)
	if err != nil {
		return nil, 0, 0
	}
	start := time.Now()
	fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: %s\r\nX-Forwarded-For: %s\r\nAccept: text/event-stream\r\n\r\n",
		path, host, xff)
	br := bufio.NewReader(conn)
	resp, err := http.ReadResponse(br, nil)
	lat := time.Since(start)
	if err != nil {
		conn.Close()
		return nil, lat, 0
	}
	if resp.StatusCode != http.StatusOK {
		// Raw TCP client: the (buffered) 429 body needs no explicit close;
		// closing the conn also avoids blocking on an open chunked body.
		conn.Close()
		return nil, lat, resp.StatusCode
	}
	return conn, lat, http.StatusOK
}

type ring struct {
	mu    sync.Mutex
	vals  []time.Duration
	next  int
	count int
}

func newRing(cap int) *ring { return &ring{vals: make([]time.Duration, cap)} }

func (r *ring) add(d time.Duration) {
	r.mu.Lock()
	r.vals[r.next] = d
	r.next = (r.next + 1) % len(r.vals)
	r.count++
	r.mu.Unlock()
}

func (r *ring) percentiles() (p95, p99, max time.Duration) {
	r.mu.Lock()
	n := r.count
	if n > len(r.vals) {
		n = len(r.vals)
	}
	sample := make([]time.Duration, n)
	copy(sample, r.vals[:n])
	r.mu.Unlock()
	sort.Slice(sample, func(i, j int) bool { return sample[i] < sample[j] })
	if len(sample) == 0 {
		return 0, 0, 0
	}
	return sample[(len(sample)*95)/100], sample[(len(sample)*99)/100], sample[len(sample)-1]
}
