package models_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gatecha-org/gatecha/internal/models"
	"github.com/gatecha-org/gatecha/internal/testutil"
)

func TestIsConsumed_NotConsumed(t *testing.T) {
	db := testutil.SetupTestDB(t)

	consumed, err := models.IsConsumed(db, "test-challenge-hash")
	if err != nil {
		t.Fatalf("IsConsumed failed: %v", err)
	}
	if consumed {
		t.Error("expected not consumed")
	}
}

func TestMarkConsumed(t *testing.T) {
	db := testutil.SetupTestDB(t)
	key, _ := models.CreateAPIKey(db, "Test", "", 0, 0, "")

	expiresAt := time.Now().Add(5 * time.Minute)
	if err := models.MarkConsumed(db, "test-hash", key.ID, expiresAt); err != nil {
		t.Fatalf("MarkConsumed failed: %v", err)
	}

	consumed, err := models.IsConsumed(db, "test-hash")
	if err != nil {
		t.Fatalf("IsConsumed failed: %v", err)
	}
	if !consumed {
		t.Error("expected consumed after marking")
	}
}

func TestMarkConsumed_Duplicate(t *testing.T) {
	db := testutil.SetupTestDB(t)
	key, _ := models.CreateAPIKey(db, "Test", "", 0, 0, "")

	expiresAt := time.Now().Add(5 * time.Minute)
	models.MarkConsumed(db, "dup-hash", key.ID, expiresAt)

	// Second insert should be ignored (INSERT OR IGNORE)
	err := models.MarkConsumed(db, "dup-hash", key.ID, expiresAt)
	if err != nil {
		t.Fatalf("duplicate MarkConsumed should not error: %v", err)
	}
}

func TestCleanupExpired(t *testing.T) {
	db := testutil.SetupTestDB(t)
	key, _ := models.CreateAPIKey(db, "Test", "", 0, 0, "")

	// Insert an expired challenge
	past := time.Now().Add(-1 * time.Hour)
	models.MarkConsumed(db, "expired-hash", key.ID, past)

	// Insert a valid challenge
	future := time.Now().Add(1 * time.Hour)
	models.MarkConsumed(db, "valid-hash", key.ID, future)

	deleted, err := models.CleanupExpired(db)
	if err != nil {
		t.Fatalf("CleanupExpired failed: %v", err)
	}
	if deleted != 1 {
		t.Errorf("expected 1 deleted, got %d", deleted)
	}

	consumed, _ := models.IsConsumed(db, "expired-hash")
	if consumed {
		t.Error("expected expired challenge to be cleaned up")
	}

	consumed, _ = models.IsConsumed(db, "valid-hash")
	if !consumed {
		t.Error("expected valid challenge to remain")
	}
}

// The first claim of a fresh challenge wins, and a second claim of the same
// one loses. This is the primitive the verify handler relies on to let exactly
// one concurrent submission redeem a payload.
func TestClaimConsumed_FirstWinsSecondLoses(t *testing.T) {
	db := testutil.SetupTestDB(t)
	key, _ := models.CreateAPIKey(db, "Test", "", 0, 0, "")
	expiresAt := time.Now().Add(5 * time.Minute)

	first, err := models.ClaimConsumed(db, "claim-hash", key.ID, expiresAt)
	if err != nil {
		t.Fatalf("first ClaimConsumed: %v", err)
	}
	if !first {
		t.Fatal("first claim of a fresh challenge must win")
	}

	second, err := models.ClaimConsumed(db, "claim-hash", key.ID, expiresAt)
	if err != nil {
		t.Fatalf("second ClaimConsumed: %v", err)
	}
	if second {
		t.Error("second claim of an already-claimed challenge must lose")
	}

	consumed, _ := models.IsConsumed(db, "claim-hash")
	if !consumed {
		t.Error("a claimed challenge must read as consumed")
	}
}

// Concurrent claims of one challenge: exactly one winner, however many
// goroutines race. Run with -race this also proves the decision is not a
// data race on our side. SQLite is capped at a single connection (database.Open
// and the test helper both do this), so the inserts serialise at the driver;
// the point is that the winner is decided by the unique index and the
// affected-row count, never by a preceding read that every caller could share.
func TestClaimConsumed_ConcurrentSingleWinner(t *testing.T) {
	db := testutil.SetupTestDB(t)
	key, _ := models.CreateAPIKey(db, "Test", "", 0, 0, "")
	expiresAt := time.Now().Add(5 * time.Minute)

	const racers = 50
	var wins, losses atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make(chan error, racers)
	for range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			won, err := models.ClaimConsumed(db, "race-hash", key.ID, expiresAt)
			if err != nil {
				errs <- err
				return
			}
			if won {
				wins.Add(1)
			} else {
				losses.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("ClaimConsumed errored under concurrency: %v", err)
	}

	if wins.Load() != 1 {
		t.Errorf("winners = %d, want exactly 1", wins.Load())
	}
	if losses.Load() != racers-1 {
		t.Errorf("losers = %d, want %d", losses.Load(), racers-1)
	}

	var rows int64
	db.Model(&models.ConsumedChallenge{}).Where("challenge = ?", "race-hash").Count(&rows)
	if rows != 1 {
		t.Errorf("consumed rows = %d, want 1", rows)
	}
}

// Running the cleanup twice must not error and must not resurrect anything:
// the second pass finds nothing expired and removes nothing.
func TestCleanupExpired_Idempotent(t *testing.T) {
	db := testutil.SetupTestDB(t)
	key, _ := models.CreateAPIKey(db, "Test", "", 0, 0, "")
	models.MarkConsumed(db, "old-hash", key.ID, time.Now().Add(-time.Hour))

	first, err := models.CleanupExpired(db)
	if err != nil {
		t.Fatalf("first CleanupExpired: %v", err)
	}
	if first != 1 {
		t.Errorf("first pass deleted %d, want 1", first)
	}

	second, err := models.CleanupExpired(db)
	if err != nil {
		t.Fatalf("second CleanupExpired must not error: %v", err)
	}
	if second != 0 {
		t.Errorf("second pass deleted %d, want 0", second)
	}
}
