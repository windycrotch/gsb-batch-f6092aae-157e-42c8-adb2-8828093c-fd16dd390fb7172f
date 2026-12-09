package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/OmniTrustILM/cbom-lens/internal/dscvr/store"

	"github.com/stretchr/testify/require"
)

// TestRecoverInterrupted marks discoveries left in progress by a dead process
// as failed, while never touching rows already in a terminal state.
func TestRecoverInterrupted(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, err := store.InitDB(ctx, ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	// one interrupted discovery, one finished OK, one finished failed
	require.NoError(t, store.Start(ctx, db, "uuid-interrupted"))
	require.NoError(t, store.Start(ctx, db, "uuid-ok"))
	require.NoError(t, store.FinishOK(ctx, db, "uuid-ok", "upload-key"))
	require.NoError(t, store.Start(ctx, db, "uuid-failed"))
	require.NoError(t, store.FinishErr(ctx, db, "uuid-failed", "boom"))

	require.NoError(t, store.RecoverInterrupted(ctx, db))

	interrupted, err := store.Get(ctx, db, "uuid-interrupted")
	require.NoError(t, err)
	require.False(t, interrupted.InProgress)
	require.NotNil(t, interrupted.Success)
	require.False(t, *interrupted.Success)
	require.NotNil(t, interrupted.FailureReason)
	require.Equal(t, store.InterruptedFailureReason, *interrupted.FailureReason)

	// a previously successful result must not be rewritten
	ok, err := store.Get(ctx, db, "uuid-ok")
	require.NoError(t, err)
	require.False(t, ok.InProgress)
	require.NotNil(t, ok.Success)
	require.True(t, *ok.Success)
	require.NotNil(t, ok.UploadKey)
	require.Equal(t, "upload-key", *ok.UploadKey)
	require.Nil(t, ok.FailureReason)

	// a previously failed result keeps its original reason
	failed, err := store.Get(ctx, db, "uuid-failed")
	require.NoError(t, err)
	require.False(t, failed.InProgress)
	require.NotNil(t, failed.Success)
	require.False(t, *failed.Success)
	require.Equal(t, "boom", *failed.FailureReason)

	// the execution slot is free afterwards
	_, err = store.GetInProgress(ctx, db)
	require.ErrorIs(t, err, store.ErrNotFound)
}

// TestRecoverInterrupted_EmptyDB is a no-op without any rows.
func TestRecoverInterrupted_EmptyDB(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, err := store.InitDB(ctx, ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	require.NoError(t, store.RecoverInterrupted(ctx, db))
}

// TestRecoverInterrupted_Idempotent: running recovery twice changes nothing
// the second time because no row remains in progress.
func TestRecoverInterrupted_Idempotent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, err := store.InitDB(ctx, ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	require.NoError(t, store.Start(ctx, db, "uuid-1"))
	require.NoError(t, store.RecoverInterrupted(ctx, db))
	require.NoError(t, store.RecoverInterrupted(ctx, db))

	row, err := store.Get(ctx, db, "uuid-1")
	require.NoError(t, err)
	require.False(t, row.InProgress)
	require.NotNil(t, row.Success)
	require.False(t, *row.Success)
	require.Equal(t, store.InterruptedFailureReason, *row.FailureReason)
}

// TestRecoverInterrupted_FreesSlotForNewDiscovery: after recovery a fresh
// discovery can be started and concluded normally.
func TestRecoverInterrupted_FreesSlotForNewDiscovery(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, err := store.InitDB(ctx, ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	require.NoError(t, store.Start(ctx, db, "stale-uuid"))
	require.NoError(t, store.RecoverInterrupted(ctx, db))

	require.NoError(t, store.Start(ctx, db, "fresh-uuid"))
	inProgress, err := store.GetInProgress(ctx, db)
	require.NoError(t, err)
	require.Equal(t, "fresh-uuid", inProgress.UUID)

	require.NoError(t, store.FinishOK(ctx, db, "fresh-uuid", "fresh-key"))
	_, err = store.GetInProgress(ctx, db)
	require.True(t, errors.Is(err, store.ErrNotFound))
}

// TestGetInProgress reports the single active discovery or ErrNotFound.
func TestGetInProgress(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	db, err := store.InitDB(ctx, ":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	_, err = store.GetInProgress(ctx, db)
	require.ErrorIs(t, err, store.ErrNotFound)

	require.NoError(t, store.Start(ctx, db, "uuid-active"))
	row, err := store.GetInProgress(ctx, db)
	require.NoError(t, err)
	require.Equal(t, "uuid-active", row.UUID)
	require.True(t, row.InProgress)

	require.NoError(t, store.FinishErr(ctx, db, "uuid-active", "nope"))
	_, err = store.GetInProgress(ctx, db)
	require.ErrorIs(t, err, store.ErrNotFound)
}
