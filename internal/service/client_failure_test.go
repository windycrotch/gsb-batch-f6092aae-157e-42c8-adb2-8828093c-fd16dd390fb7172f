package service

import (
	"errors"
	"net/url"
	"testing"

	"github.com/OmniTrustILM/cbom-lens/internal/model"

	"github.com/stretchr/testify/require"
)

func TestBOMRepoUploader_WithFailureCallback(t *testing.T) {
	parsed, err := url.Parse("http://repo.example.com")
	require.NoError(t, err)

	u, err := NewBOMRepoUploader(model.URL{URL: parsed}, "1.6")
	require.NoError(t, err)

	var got error
	var gotJob string
	u = u.WithFailureCallback(func(err error, jobName string) {
		got = err
		gotJob = jobName
	})

	wantErr := errors.New("scan exploded")
	u.NotifyFailure(wantErr, "job-1")

	require.Same(t, wantErr, got)
	require.Equal(t, "job-1", gotJob)
}

func TestBOMRepoUploader_NotifyFailureWithoutCallback(t *testing.T) {
	parsed, err := url.Parse("http://repo.example.com")
	require.NoError(t, err)

	u, err := NewBOMRepoUploader(model.URL{URL: parsed}, "1.6")
	require.NoError(t, err)

	// no callback configured: must be a no-op rather than panic
	require.NotPanics(t, func() {
		u.NotifyFailure(errors.New("boom"), "job-1")
	})
}

// TestBOMRepoUploader_CallbackChaining pins that both lifecycle callbacks can
// be attached in a single chain, matching the discovery-mode wiring.
func TestBOMRepoUploader_CallbackChaining(t *testing.T) {
	parsed, err := url.Parse("http://repo.example.com")
	require.NoError(t, err)

	u, err := NewBOMRepoUploader(model.URL{URL: parsed}, "1.6")
	require.NoError(t, err)

	var uploaded, failed bool
	u.
		WithUploadCallback(func(error, string, string) { uploaded = true }).
		WithFailureCallback(func(error, string) { failed = true })

	u.NotifyFailure(errors.New("x"), "job")
	require.False(t, uploaded)
	require.True(t, failed)
}
