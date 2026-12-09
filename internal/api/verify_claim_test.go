package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gatecha-org/gatecha/internal/models"
	"github.com/gatecha-org/gatecha/internal/testutil"
)

// A payload solved once can be redeemed exactly once. Every concurrent copy of
// the same request must be told already_used; verifications_ok must move by 1.
//
// The requests are fired together behind a start barrier so they genuinely
// overlap in the handler, not because Go schedules them close together.
func TestVerify_ConcurrentSamePayloadRedeemsOnce(t *testing.T) {
	router, db := setupTestRouter(t)
	key, _ := models.CreateAPIKey(db, "Concurrent", "", 100, 300, "SHA-256")
	body := solvedPayloadBody(t, key)

	const racers = 200
	var succeeded, alreadyUsed, other atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan string, racers)

	post := func() {
		defer wg.Done()
		<-start
		req := httptest.NewRequest("POST", "/api/v1/verify?apiKey="+key.KeyID, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		router.ServeHTTP(w, req)

		var resp verifyResponse
		if err := json.NewDecoder(w.Body).Decode(&resp); err != nil {
			errs <- "decode: " + err.Error()
			return
		}
		switch {
		case resp.OK:
			succeeded.Add(1)
		case resp.Error == "already_used":
			alreadyUsed.Add(1)
		default:
			other.Add(1)
			errs <- "unexpected error: " + resp.Error
		}
	}

	for range racers {
		wg.Add(1)
		go post()
	}
	close(start)
	wg.Wait()
	close(errs)
	for msg := range errs {
		t.Error(msg)
	}

	if got := succeeded.Load(); got != 1 {
		t.Errorf("ok=true responses = %d, want exactly 1", got)
	}
	if got := alreadyUsed.Load(); got != racers-1 {
		t.Errorf("already_used responses = %d, want %d", got, racers-1)
	}
	if got := other.Load(); got != 0 {
		t.Errorf("responses with neither ok nor already_used = %d", got)
	}

	stats, err := models.GetKeyStats(db, key.ID, 1)
	if err != nil {
		t.Fatalf("GetKeyStats: %v", err)
	}
	if len(stats) == 0 {
		t.Fatal("expected a stat row")
	}
	if got := stats[0].VerificationsOK; got != 1 {
		t.Errorf("verifications_ok = %d, want 1", got)
	}
	// Every request that loses the race records a failure, so
	// verifications_fail moves by racers-1. Assert it exactly, so a change
	// that silently stops counting losers (or double-counts the loser path)
	// is caught.
	if got := stats[0].VerificationsFail; got != racers-1 {
		t.Errorf("verifications_fail = %d, want %d", got, racers-1)
	}
}

// Once a payload has been redeemed, a later submission carrying far friendlier
// interaction signals must still be refused: a better sample cannot buy a
// second redemption of a spent challenge.
func TestVerify_AlreadyUsedPayloadRejectedDespiteBetterSignals(t *testing.T) {
	router, db := setupTestRouter(t)
	key, _ := models.CreateAPIKey(db, "Replay", "", 100, 300, "SHA-256")
	if err := models.UpdateAPIKeyFields(db, key.ID, map[string]any{"his_enforce": true}); err != nil {
		t.Fatalf("enable enforcement: %v", err)
	}

	// First redemption, with no signals at all, succeeds and consumes. Keep
	// the exact body so the retry replays the same spent payload.
	body := solvedPayloadBody(t, key)
	if raw := postVerify(t, router, key, body); raw["ok"] != true {
		t.Fatalf("first redemption ok = %v, want true (error %v)", raw["ok"], raw["error"])
	}

	// Same solved payload, now with a perfectly human-looking sample.
	var payloadBody map[string]interface{}
	if err := json.Unmarshal(body, &payloadBody); err != nil {
		t.Fatalf("unmarshal spent body: %v", err)
	}
	payloadBody["his_signals"] = humanSignals()
	retry, err := json.Marshal(payloadBody)
	if err != nil {
		t.Fatalf("marshal retry body: %v", err)
	}

	raw := postVerify(t, router, key, retry)
	if raw["ok"] == true {
		t.Fatal("a spent payload must not be redeemed again, however human the signals")
	}
	if raw["error"] != "already_used" {
		t.Errorf("error = %v, want already_used", raw["error"])
	}

	stats, _ := models.GetKeyStats(db, key.ID, 1)
	if len(stats) == 0 {
		t.Fatal("expected a stat row")
	}
	if stats[0].VerificationsOK != 1 {
		t.Errorf("verifications_ok = %d, want 1", stats[0].VerificationsOK)
	}
}

// A request that presents no verify secret gets no client_ip_trusted field:
// there was no claim to judge, and ordinary integrations should see an
// unchanged response.
func TestVerify_NoSecretOmitsClientIPTrusted(t *testing.T) {
	router, db := setupTestRouter(t)
	key, _ := models.CreateAPIKey(db, "Plain", "", 100, 60, "SHA-256")

	raw := postVerify(t, router, key, solvedPayloadBody(t, key))
	if _, present := raw["client_ip_trusted"]; present {
		t.Errorf("client_ip_trusted present without a verify secret: %v", raw)
	}
}

// With a matching secret and a valid client_ip, the address is honoured and
// the response says so.
func TestVerify_ValidSecretReportsTrusted(t *testing.T) {
	router, db := setupTestRouter(t)
	key, _ := models.CreateAPIKey(db, "Trusted", "", 100, 60, "SHA-256")
	secret := issueVerifySecret(t, router, key.ID)

	var body map[string]interface{}
	if err := json.Unmarshal(solvedPayloadBody(t, key), &body); err != nil {
		t.Fatalf("unmarshal solved body: %v", err)
	}
	body["client_ip"] = "203.0.113.1"
	encoded, _ := json.Marshal(body)

	req := httptest.NewRequest("POST", "/api/v1/verify?apiKey="+key.KeyID, bytes.NewReader(encoded))
	req.RemoteAddr = backendIP + ":1234"
	req.Header.Set("Authorization", bearerPrefix+secret)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	var raw map[string]interface{}
	json.NewDecoder(w.Body).Decode(&raw)
	if raw["ok"] != true {
		t.Fatalf("ok = %v, want true (error %v)", raw["ok"], raw["error"])
	}
	if raw["client_ip_trusted"] != true {
		t.Errorf("client_ip_trusted = %v, want true", raw["client_ip_trusted"])
	}
}

// A replaced or revoked secret no longer matches. The verification itself must
// still complete — refusing would turn a rotation into an outage — but the
// response must report client_ip_trusted:false so the operator can see the
// address was ignored and knows to update the backend.
func TestVerify_StaleSecretStillVerifiesButReportsUntrusted(t *testing.T) {
	router, db := setupTestRouter(t)
	key, _ := models.CreateAPIKey(db, "Stale", "", 100, 60, "SHA-256")
	stale := issueVerifySecret(t, router, key.ID)
	issueVerifySecret(t, router, key.ID) // replace it: `stale` is now wrong

	var body map[string]interface{}
	if err := json.Unmarshal(solvedPayloadBody(t, key), &body); err != nil {
		t.Fatalf("unmarshal solved body: %v", err)
	}
	body["client_ip"] = "203.0.113.1"
	encoded, _ := json.Marshal(body)

	req := httptest.NewRequest("POST", "/api/v1/verify?apiKey="+key.KeyID, bytes.NewReader(encoded))
	req.RemoteAddr = backendIP + ":1234"
	req.Header.Set("Authorization", bearerPrefix+stale)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var raw map[string]interface{}
	json.NewDecoder(w.Body).Decode(&raw)
	if raw["ok"] != true {
		t.Fatalf("a stale secret must not fail verification: ok=%v error=%v", raw["ok"], raw["error"])
	}
	if raw["client_ip_trusted"] != false {
		t.Errorf("client_ip_trusted = %v, want false for a stale secret", raw["client_ip_trusted"])
	}
}

// The trust verdict also rides on a failed verification: a backend probing
// right after a rotation is likely to hit the failure path first.
func TestVerify_StaleSecretHintOnFailure(t *testing.T) {
	router, db := setupTestRouter(t)
	key, _ := models.CreateAPIKey(db, "Stale fail", "", 100, 60, "SHA-256")
	stale := issueVerifySecret(t, router, key.ID)
	issueVerifySecret(t, router, key.ID)

	req := httptest.NewRequest("POST", "/api/v1/verify?apiKey="+key.KeyID,
		bytes.NewReader([]byte(`{"payload":"x","client_ip":"203.0.113.1"}`)))
	req.RemoteAddr = backendIP + ":1234"
	req.Header.Set("Authorization", bearerPrefix+stale)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	var raw map[string]interface{}
	json.NewDecoder(w.Body).Decode(&raw)
	if raw["ok"] != false {
		t.Fatalf("ok = %v, want false for an invalid payload", raw["ok"])
	}
	if raw["client_ip_trusted"] != false {
		t.Errorf("client_ip_trusted = %v, want false on the failure path too", raw["client_ip_trusted"])
	}
}

// The most likely moment an operator notices a stale secret is when the busy
// form starts answering 429. The 429 body must carry the same verdict, so the
// change is visible there and not only on a verification reply.
func TestVerify_RateLimitBodyCarriesTrustHint(t *testing.T) {
	db := testutil.SetupTestDB(t)
	key, _ := models.CreateAPIKey(db, "site", "", 0, 0, "")
	router := NewRouter(db, testSecretKey, RouterConfig{RateLimitEnabled: true, RateLimitAPI: 2, RateLimitLogin: 5})
	issueVerifySecret(t, router, key.ID)

	// A stale secret means client_ip is not trusted, so every request draws on
	// the backend's own bucket. Spending it then makes the next one a 429.
	stale := models.VerifySecretPrefix + "deadbeefdeadbeefdeadbeefdeadbeef"
	for range 3 {
		w := verifyFromBackend(router, key.KeyID, stale, clientIPBody("203.0.113.9"))
		if w.Code == http.StatusOK {
			continue
		}
		if w.Code != http.StatusTooManyRequests {
			t.Fatalf("unexpected status %d: %s", w.Code, w.Body.String())
		}
		var raw map[string]interface{}
		if err := json.NewDecoder(w.Body).Decode(&raw); err != nil {
			t.Fatalf("decode 429 body: %v", err)
		}
		if raw["client_ip_trusted"] != false {
			t.Errorf("429 client_ip_trusted = %v, want false for a stale secret", raw["client_ip_trusted"])
		}
		return
	}
	t.Fatal("backend bucket never exhausted: expected a 429 within the budget")
}
