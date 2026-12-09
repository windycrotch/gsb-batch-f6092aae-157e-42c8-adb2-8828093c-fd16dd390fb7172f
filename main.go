package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/herrberk/go-http2-streaming/http2"
)

const (
	shutdownTimeout = 10 * time.Second

	benchRounds      = 3
	benchConcurrency = 8
	benchPayloadSize = 1 << 20 // 1 MiB per stream

	p95Budget        = 300 * time.Millisecond
	minThroughputBps = 40 * 1024 * 1024 // 40 MB/s
	maxRSSGrowth     = 32 * 1024 * 1024 // 32 MB
)

func main() {
	mode := "demo"
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	switch mode {
	case "server":
		runServer()
	case "bench":
		os.Exit(runBench())
	case "post":
		os.Exit(runPost())
	case "demo":
		runDemo()
	default:
		log.Fatalf("unknown mode %q (want: server | bench | post | demo)", mode)
	}
}

// runPost is a standalone client: "post <addr> <sizeMiB>" uploads a
// deterministic payload to a running server and verifies the echo.
func runPost() int {
	if len(os.Args) < 4 {
		log.Fatalf("usage: post <addr> <sizeMiB>")
	}
	addr := os.Args[2]
	var sizeMiB int
	if _, err := fmt.Sscanf(os.Args[3], "%d", &sizeMiB); err != nil || sizeMiB <= 0 {
		log.Fatalf("invalid size %q", os.Args[3])
	}
	data := makePayload(0, 1, sizeMiB<<20)

	client := http2.NewClient()
	defer client.Close()
	start := time.Now()
	n, err := client.Post(context.Background(), "https://"+addr+"/", data)
	if err != nil {
		log.Printf("FAIL: posted %d bytes, got %d back: %v", len(data), n, err)
		return 1
	}
	log.Printf("OK: sent %d bytes, received %d, echo verified byte-for-byte in %s",
		len(data), n, time.Since(start).Round(time.Millisecond))
	return 0
}

// runServer starts the echo server and blocks until SIGINT/SIGTERM, then
// shuts down gracefully: stop accepting new requests, let in-flight ones
// finish within shutdownTimeout, cancel the rest, release the port.
func runServer() {
	addr := ":10000"
	if len(os.Args) > 2 {
		addr = os.Args[2]
	}
	srv, err := http2.NewServer(addr)
	if err != nil {
		log.Fatalf("server init: %v", err)
	}
	srv.Start()
	log.Printf("HTTP/2 echo server listening on %s", srv.Addr())

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	sig := <-sigCh
	log.Printf("received %v, shutting down (grace period %s)...", sig, shutdownTimeout)

	start := time.Now()
	if err := srv.Shutdown(shutdownTimeout); err != nil {
		log.Printf("shutdown: %v", err)
	}
	log.Printf("shutdown complete in %s; port released, exiting", time.Since(start).Round(time.Millisecond))
}

// runDemo reproduces the original example: one client POSTs test.json to a
// local server and reports byte counts, then the server shuts down.
func runDemo() {
	data, err := os.ReadFile("./test.json")
	if err != nil {
		log.Fatalf("read test.json: %v", err)
	}

	srv, err := http2.NewServer("127.0.0.1:10000")
	if err != nil {
		log.Fatalf("server init: %v", err)
	}
	srv.Start()

	client := http2.NewClient()
	received, err := client.Post(context.Background(), "https://"+srv.Addr()+"/", data)
	client.Close()

	log.Printf("Total Bytes Sent: %d", len(data))
	log.Printf("Total Bytes Received: %d", received)
	if err != nil {
		log.Printf("echo failed: %v", err)
	} else {
		log.Printf("echo verified: received == sent")
	}

	if err := srv.Shutdown(shutdownTimeout); err != nil {
		log.Printf("shutdown: %v", err)
	}
}

// runBench measures the service against the performance budget:
// 8 concurrent streams x 1 MiB each, 3 rounds, checking per-request P95
// latency, aggregate throughput, and RSS growth across rounds.
// It returns the process exit code (0 = within budget).
func runBench() int {
	srv, err := http2.NewServer("127.0.0.1:0")
	if err != nil {
		log.Fatalf("server init: %v", err)
	}
	srv.Start()
	url := "https://" + srv.Addr() + "/"

	client := http2.NewClient()

	rssBefore := currentRSS()
	var baselineRSS uint64
	var allLat []time.Duration
	worstThroughput := float64(1 << 62)
	failures := 0

	for r := 0; r < benchRounds; r++ {
		lats := make([]time.Duration, benchConcurrency)
		errs := make([]error, benchConcurrency)

		start := time.Now()
		var wg sync.WaitGroup
		for i := 0; i < benchConcurrency; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				data := makePayload(r, i, benchPayloadSize)
				t0 := time.Now()
				n, err := client.Post(context.Background(), url, data)
				lats[i] = time.Since(t0)
				if err != nil {
					errs[i] = fmt.Errorf("stream %d: %w", i, err)
				} else if n != benchPayloadSize {
					errs[i] = fmt.Errorf("stream %d: got %d bytes, want %d", i, n, benchPayloadSize)
				}
			}(i)
		}
		wg.Wait()
		elapsed := time.Since(start)

		roundBytes := float64(benchConcurrency * benchPayloadSize * 2) // upload + echo
		throughput := roundBytes / elapsed.Seconds()
		if throughput < worstThroughput {
			worstThroughput = throughput
		}
		allLat = append(allLat, lats...)

		roundErrs := 0
		for _, e := range errs {
			if e != nil {
				log.Printf("round %d: %v", r+1, e)
				roundErrs++
			}
		}
		failures += roundErrs

		rss := currentRSS()
		if r == 0 {
			baselineRSS = rss
		}
		log.Printf("round %d: %d/%d ok, wall=%s, throughput=%.1f MB/s, RSS=%.1f MB",
			r+1, benchConcurrency-roundErrs, benchConcurrency,
			elapsed.Round(time.Millisecond), throughput/(1<<20), float64(rss)/(1<<20))
	}

	client.Close()
	if err := srv.Shutdown(shutdownTimeout); err != nil {
		log.Printf("shutdown: %v", err)
	}

	sort.Slice(allLat, func(i, j int) bool { return allLat[i] < allLat[j] })
	p95 := allLat[p95Index(len(allLat))]
	rssAfter := currentRSS()
	growth := int64(rssAfter) - int64(baselineRSS)

	log.Printf("requests: %d, failures: %d", len(allLat), failures)
	log.Printf("P95 latency: %s (budget %s)", p95.Round(time.Millisecond), p95Budget)
	log.Printf("min round throughput: %.1f MB/s (budget >= %d MB/s)", worstThroughput/(1<<20), minThroughputBps/(1<<20))
	log.Printf("RSS: before=%.1f MB, after round 1=%.1f MB, after round 3=%.1f MB, growth vs round 1=%.1f MB (budget <= %d MB)",
		float64(rssBefore)/(1<<20), float64(baselineRSS)/(1<<20), float64(rssAfter)/(1<<20),
		float64(growth)/(1<<20), maxRSSGrowth/(1<<20))

	ok := true
	switch {
	case failures > 0:
		log.Printf("FAIL: %d request(s) failed", failures)
		ok = false
	case p95 > p95Budget:
		log.Printf("FAIL: P95 %s exceeds %s", p95, p95Budget)
		ok = false
	case worstThroughput < minThroughputBps:
		log.Printf("FAIL: throughput %.1f MB/s below %d MB/s", worstThroughput/(1<<20), minThroughputBps/(1<<20))
		ok = false
	case growth > maxRSSGrowth:
		log.Printf("FAIL: RSS growth %.1f MB exceeds %d MB", float64(growth)/(1<<20), maxRSSGrowth/(1<<20))
		ok = false
	}
	if !ok {
		return 1
	}
	log.Printf("PASS: all performance budgets met")
	return 0
}

func p95Index(n int) int {
	i := (95*n + 99) / 100 // ceil(0.95*n)
	if i > n {
		i = n
	}
	if i < 1 {
		i = 1
	}
	return i - 1
}

// makePayload builds a deterministic, distinct-per-(round, stream) payload
// so any cross-talk between streams shows up as a byte mismatch.
func makePayload(round, stream, size int) []byte {
	b := make([]byte, size)
	header := fmt.Sprintf("{\"round\":%d,\"stream\":%d,\"data\":\"", round, stream)
	copy(b, header)
	for i := len(header); i < size-2; i++ {
		b[i] = byte('A' + (i*31+stream*7+round*13)%26)
	}
	b[size-2] = '"'
	b[size-1] = '}'
	return b
}

// currentRSS returns the process working-set size in bytes (Windows).
func currentRSS() uint64 {
	type processMemoryCounters struct {
		cb                         uint32
		PageFaultCount             uint32
		PeakWorkingSetSize         uintptr
		WorkingSetSize             uintptr
		QuotaPeakPagedPoolUsage    uintptr
		QuotaPagedPoolUsage        uintptr
		QuotaPeakNonPagedPoolUsage uintptr
		QuotaNonPagedPoolUsage     uintptr
		PagefileUsage              uintptr
		PeakPagefileUsage          uintptr
	}
	var (
		psapi                = syscall.NewLazyDLL("psapi.dll")
		getProcessMemoryInfo = psapi.NewProc("GetProcessMemoryInfo")
		mem                  processMemoryCounters
	)
	handle, _ := syscall.GetCurrentProcess()
	mem.cb = uint32(unsafe.Sizeof(mem))
	r, _, err := getProcessMemoryInfo.Call(uintptr(handle), uintptr(unsafe.Pointer(&mem)), uintptr(mem.cb))
	if r == 0 {
		log.Printf("GetProcessMemoryInfo failed: %v", err)
		return 0
	}
	return uint64(mem.WorkingSetSize)
}
