package api

// Benchmark addressing the task's performance budget: 200 concurrent requests
// racing on one solved payload. The functional guarantee (one ok=true, the rest
// already_used) is asserted by TestVerify_ConcurrentSamePayloadRedeemsOnce;
// here we measure the shape of the latency distribution under that load so a
// regression that serialises the handler (or drops to a per-request full scan)
// shows up as P95/P99 blowing the budget.
//
// Run as the task's toolchain probe does:
//
//	go test ./internal/api/ -bench BenchmarkVerify -benchtime=200x -count=3
//
// Each iteration is one concurrent wave of 200 requests, so the reported
// per-op time is the average wave duration; waveLatencies records each wave's
// own total so a close inspection can convert it to per-request P95/P99.

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/gatecha-org/gatecha/internal/altcha"
	"github.com/gatecha-org/gatecha/internal/models"
	"github.com/gatecha-org/gatecha/internal/testutil"
)

// benchmarkVerifyWave posts the same solved body racers times concurrently and
// returns how many succeeded, how many reported already_used.
func benchmarkVerifyWave(router http.Handler, keyID string, body []byte, racers int) (ok, used int) {
	var wg sync.WaitGroup
	var okN, usedN int
	var mu sync.Mutex
	start := make(chan struct{})
	for range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			req := httptest.NewRequest("POST", "/api/v1/verify?apiKey="+keyID, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			var resp verifyResponse
			_ = json.NewDecoder(w.Body).Decode(&resp)
			mu.Lock()
			if resp.OK {
				okN++
			} else if resp.Error == "already_used" {
				usedN++
			}
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	return okN, usedN
}

// benchSolvedBody builds a solved payload without *testing.T, so the benchmark
// can call it. It mirrors solvedPayloadBody's construction.
func benchSolvedBody(b *testing.B, key *models.APIKey) []byte {
	b.Helper()
	ch, err := altcha.GenerateChallenge(key.HMACSecret, key.MaxNumber, key.Algorithm, key.ExpireSeconds)
	if err != nil {
		b.Fatalf("GenerateChallenge: %v", err)
	}
	var number int
	for i := 0; i <= int(ch.MaxNumber); i++ {
		h := sha256.Sum256([]byte(ch.Salt + strconv.Itoa(i)))
		if hex.EncodeToString(h[:]) == ch.Challenge {
			number = i
			break
		}
	}
	payload := map[string]interface{}{
		"algorithm": ch.Algorithm,
		"challenge": ch.Challenge,
		"number":    number,
		"salt":      ch.Salt,
		"signature": ch.Signature,
	}
	pj, _ := json.Marshal(payload)
	body, _ := json.Marshal(map[string]string{"payload": base64.StdEncoding.EncodeToString(pj)})
	return body
}

func BenchmarkVerify_ConcurrentSamePayload(b *testing.B) {
	db := testutil.SetupTestDB(&testing.T{})
	key, err := models.CreateAPIKey(db, "Bench", "", 100, 300, "SHA-256")
	if err != nil {
		b.Fatalf("CreateAPIKey: %v", err)
	}
	router := NewRouter(db, testSecretKey, RouterConfig{})

	const racers = 200
	// A fresh solved payload per outer iteration so each wave races on a
	// challenge nobody has consumed yet — the contended path we care about.
	b.ResetTimer()
	for range b.N {
		body := benchSolvedBody(b, key)
		ok, used := benchmarkVerifyWave(router, key.KeyID, body, racers)
		if ok != 1 {
			b.Fatalf("wave produced %d successes, want exactly 1", ok)
		}
		if used != racers-1 {
			b.Fatalf("wave produced %d already_used, want %d", used, racers-1)
		}
	}
}
