package dscvr

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/OmniTrustILM/cbom-lens/internal/dscvr/mock"
	"github.com/OmniTrustILM/cbom-lens/internal/dscvr/store"
	"github.com/OmniTrustILM/cbom-lens/internal/model"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
)

func lifecycleCfg(t *testing.T, stateFile string) model.Service {
	t.Helper()
	lensURL, err := url.Parse("http://localhost:8080")
	require.NoError(t, err)
	coreURL, err := url.Parse("http://localhost:8081")
	require.NoError(t, err)
	repoURL, err := url.Parse("http://localhost:8082")
	require.NoError(t, err)
	return model.Service{
		Mode: model.ServiceModeDiscovery,
		Repository: &model.Repository{
			URL: model.URL{URL: repoURL},
		},
		Server: &model.LensServer{
			BaseURL:   model.URL{URL: lensURL},
			StateFile: stateFile,
		},
		Core: &model.Core{
			BaseURL: model.URL{URL: coreURL},
		},
	}
}

// TestNew_RecoversInterruptedDiscovery simulates a process dying while a
// discovery is in progress: the next process must mark it failed and free the
// execution slot instead of staying wedged forever.
func TestNew_RecoversInterruptedDiscovery(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state.db")
	cfg := lifecycleCfg(t, stateFile)
	ctrl := gomock.NewController(t)
	mockSv := mock.NewMockSupervisorContract(ctrl)

	ctx := context.Background()

	s1, err := New(ctx, cfg, mockSv, "test-job")
	require.NoError(t, err)
	ok, err := s1.startIf(ctx, "stale-uuid")
	require.NoError(t, err)
	require.True(t, ok)
	// close without finishing — simulates an abrupt process exit
	require.NoError(t, s1.db.Close())

	s2, err := New(ctx, cfg, mockSv, "test-job")
	require.NoError(t, err)
	t.Cleanup(func() { s2.Close(ctx) })

	row, err := store.Get(ctx, s2.db, "stale-uuid")
	require.NoError(t, err)
	require.False(t, row.InProgress)
	require.NotNil(t, row.Success)
	require.False(t, *row.Success)
	require.NotNil(t, row.FailureReason)
	require.Equal(t, store.InterruptedFailureReason, *row.FailureReason)
	require.False(t, s2.runningFlag)

	// the recovered failure must not permanently occupy the execution slot
	ok, err = s2.startIf(ctx, "fresh-uuid")
	require.NoError(t, err)
	require.True(t, ok)
}

// TestNew_DoesNotRewriteSuccessfulResult pins that restart recovery only
// touches in-progress rows: a completed successful discovery stays successful
// with its original upload credential.
func TestNew_DoesNotRewriteSuccessfulResult(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state.db")
	cfg := lifecycleCfg(t, stateFile)
	ctrl := gomock.NewController(t)
	mockSv := mock.NewMockSupervisorContract(ctrl)

	ctx := context.Background()

	s1, err := New(ctx, cfg, mockSv, "test-job")
	require.NoError(t, err)
	ok, err := s1.startIf(ctx, "good-uuid")
	require.NoError(t, err)
	require.True(t, ok)

	uploadKey := `{"serialNumber":"urn:uuid:1","version":1}`
	s1.UploadedCallback(nil, "test-job", uploadKey)
	require.NoError(t, s1.db.Close())

	s2, err := New(ctx, cfg, mockSv, "test-job")
	require.NoError(t, err)
	t.Cleanup(func() { s2.Close(ctx) })

	row, err := store.Get(ctx, s2.db, "good-uuid")
	require.NoError(t, err)
	require.False(t, row.InProgress)
	require.NotNil(t, row.Success)
	require.True(t, *row.Success)
	require.NotNil(t, row.UploadKey)
	require.Equal(t, uploadKey, *row.UploadKey)
	require.Nil(t, row.FailureReason)
}

// TestServer_FailureCallback_ReleasesSlot pins that a scan failure (subprocess
// error, non-zero exit) is persisted with a readable reason and frees the slot.
func TestServer_FailureCallback_ReleasesSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	s := setupTestServer(t, ctrl)
	t.Cleanup(func() { require.NoError(t, s.db.Close()) })
	ctx := context.Background()

	ok, err := s.startIf(ctx, "uuid-failed-scan")
	require.NoError(t, err)
	require.True(t, ok)

	s.FailureCallback(errors.New("exit code 7"), s.jobName)

	s.mx.Lock()
	require.False(t, s.runningFlag)
	require.Empty(t, s.uuid)
	s.mx.Unlock()

	row, err := store.Get(ctx, s.db, "uuid-failed-scan")
	require.NoError(t, err)
	require.False(t, row.InProgress)
	require.NotNil(t, row.Success)
	require.False(t, *row.Success)
	require.NotNil(t, row.FailureReason)
	require.Equal(t, "exit code 7", *row.FailureReason)

	// the next discovery must be accepted immediately
	ok, err = s.startIf(ctx, "uuid-next")
	require.NoError(t, err)
	require.True(t, ok)
}

// TestServer_UploadFailure_ReleasesSlot pins that an upload failure is stored
// with the error text as failure reason and frees the execution slot.
func TestServer_UploadFailure_ReleasesSlot(t *testing.T) {
	ctrl := gomock.NewController(t)
	s := setupTestServer(t, ctrl)
	t.Cleanup(func() { require.NoError(t, s.db.Close()) })
	ctx := context.Background()

	ok, err := s.startIf(ctx, "uuid-upload-fail")
	require.NoError(t, err)
	require.True(t, ok)

	s.UploadedCallback(errors.New("repository unreachable"), s.jobName, "")

	s.mx.Lock()
	require.False(t, s.runningFlag)
	s.mx.Unlock()

	row, err := store.Get(ctx, s.db, "uuid-upload-fail")
	require.NoError(t, err)
	require.False(t, row.InProgress)
	require.NotNil(t, row.Success)
	require.False(t, *row.Success)
	require.Equal(t, "repository unreachable", *row.FailureReason)
}

// TestServer_Shutdown_ForcesFailureAfterGrace: a discovery still in progress
// when the grace period elapses is marked failed and persisted before exit.
func TestServer_Shutdown_ForcesFailureAfterGrace(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state.db")
	cfg := lifecycleCfg(t, stateFile)
	ctrl := gomock.NewController(t)
	mockSv := mock.NewMockSupervisorContract(ctrl)
	ctx := context.Background()

	s, err := New(ctx, cfg, mockSv, "test-job")
	require.NoError(t, err)
	s.WithShutdownGrace(50 * time.Millisecond)

	ok, err := s.startIf(ctx, "uuid-shutdown")
	require.NoError(t, err)
	require.True(t, ok)

	start := time.Now()
	s.Shutdown(ctx)
	require.Less(t, time.Since(start), time.Second)

	// reopen the state file to verify the terminal state was durable
	db, err := store.InitDB(ctx, stateFile)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	row, err := store.Get(ctx, db, "uuid-shutdown")
	require.NoError(t, err)
	require.False(t, row.InProgress)
	require.NotNil(t, row.Success)
	require.False(t, *row.Success)
	require.Equal(t, store.InterruptedFailureReason, *row.FailureReason)
}

// TestServer_Shutdown_AllowsCompletionWithinGrace: a discovery that finishes
// during the grace period keeps its real (successful) outcome.
func TestServer_Shutdown_AllowsCompletionWithinGrace(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state.db")
	cfg := lifecycleCfg(t, stateFile)
	ctrl := gomock.NewController(t)
	mockSv := mock.NewMockSupervisorContract(ctrl)
	ctx := context.Background()

	s, err := New(ctx, cfg, mockSv, "test-job")
	require.NoError(t, err)

	ok, err := s.startIf(ctx, "uuid-completes")
	require.NoError(t, err)
	require.True(t, ok)

	uploadKey := `{"serialNumber":"urn:uuid:2","version":1}`
	go func() {
		s.UploadedCallback(nil, "test-job", uploadKey)
	}()

	s.Shutdown(ctx)

	db, err := store.InitDB(ctx, stateFile)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	row, err := store.Get(ctx, db, "uuid-completes")
	require.NoError(t, err)
	require.False(t, row.InProgress)
	require.NotNil(t, row.Success)
	require.True(t, *row.Success)
	require.Equal(t, uploadKey, *row.UploadKey)
}

// TestServer_startIf_Concurrent pins that exactly one of many concurrent
// triggers acquires the execution slot.
func TestServer_startIf_Concurrent(t *testing.T) {
	ctrl := gomock.NewController(t)
	s := setupTestServer(t, ctrl)
	t.Cleanup(func() { require.NoError(t, s.db.Close()) })

	const n = 16
	var wg sync.WaitGroup
	results := make(chan bool, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ok, err := s.startIf(context.Background(), "uuid-concurrent")
			require.NoError(t, err)
			results <- ok
		}()
	}
	wg.Wait()
	close(results)

	var accepted int
	for ok := range results {
		if ok {
			accepted++
		}
	}
	require.Equal(t, 1, accepted)
}

// TestServer_discoverCertificate_ConcurrentRequests pins the HTTP-level
// contract: among concurrent triggers exactly one starts a scan (200), every
// other request is rejected explicitly (400) without queueing, and rejections
// come back well within the 200ms budget.
func TestServer_discoverCertificate_ConcurrentRequests(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockSv := mock.NewMockSupervisorContract(ctrl)
	s := setupTestServerWithSupervisor(t, mockSv)
	t.Cleanup(func() { require.NoError(t, s.db.Close()) })

	mockSv.EXPECT().Start(s.jobName).Times(1)

	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)

	body, err := json.Marshal(discoverCertificateRequest{
		Name: "test-discovery",
		Kind: s.kind,
	})
	require.NoError(t, err)

	const n = 10
	var wg sync.WaitGroup
	type callResult struct {
		status  int
		latency time.Duration
		err     error
	}
	results := make(chan callResult, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			resp, err := http.Post(ts.URL+"/v1/discoveryProvider/discover",
				"application/json", bytes.NewReader(body))
			latency := time.Since(start)
			if err != nil {
				results <- callResult{err: err}
				return
			}
			_ = resp.Body.Close()
			results <- callResult{status: resp.StatusCode, latency: latency}
		}()
	}
	wg.Wait()
	close(results)

	var accepted, rejected int
	for r := range results {
		require.NoError(t, r.err)
		switch r.status {
		case http.StatusOK:
			accepted++
		case http.StatusBadRequest:
			rejected++
			require.Less(t, r.latency, 200*time.Millisecond)
		default:
			t.Fatalf("unexpected status code %d", r.status)
		}
	}
	require.Equal(t, 1, accepted)
	require.Equal(t, n-1, rejected)
}

// TestServer_QueryStatusConsistency pins the end-to-end contract that the
// status returned by the query endpoint always matches the stored state in
// each phase: inProgress after acceptance, failed with a readable reason after
// a scan failure, and the slot is reusable afterwards.
func TestServer_QueryStatusConsistency(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockSv := mock.NewMockSupervisorContract(ctrl)
	s := setupTestServerWithSupervisor(t, mockSv)
	t.Cleanup(func() { require.NoError(t, s.db.Close()) })

	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)

	uuid := "uuid-status-consistency"
	ok, err := s.startIf(context.Background(), uuid)
	require.NoError(t, err)
	require.True(t, ok)

	status := queryDiscovery(t, ts, s.kind, uuid)
	require.Equal(t, "inProgress", status.Status)
	require.Empty(t, status.Meta)

	// scan fails before any upload
	s.FailureCallback(errors.New("exit code 42"), s.jobName)

	status = queryDiscovery(t, ts, s.kind, uuid)
	require.Equal(t, "failed", status.Status)
	require.Len(t, status.Meta, 1)
	require.Equal(t, lensResultMetadataFailureReasonAttrUUID, status.Meta[0].UUID)
	// after an HTTP JSON round trip, content elements are generic maps
	failureContent, ok := status.Meta[0].Content[0].(map[string]any)
	require.True(t, ok)
	require.Equal(t, "exit code 42", failureContent["data"])

	// the execution slot is free: another discovery is accepted
	ok, err = s.startIf(context.Background(), "uuid-after-failure")
	require.NoError(t, err)
	require.True(t, ok)
}

// TestServer_QueryCompletedReturnsRepositoryLink pins that a successful
// discovery returns an upload credential from which a repository link can be
// resolved, matching the handler's URI construction.
func TestServer_QueryCompletedReturnsRepositoryLink(t *testing.T) {
	ctrl := gomock.NewController(t)
	mockSv := mock.NewMockSupervisorContract(ctrl)
	s := setupTestServerWithSupervisor(t, mockSv)
	t.Cleanup(func() { require.NoError(t, s.db.Close()) })

	ts := httptest.NewServer(s.Handler())
	t.Cleanup(ts.Close)

	uuid := "uuid-completed-link"
	ok, err := s.startIf(context.Background(), uuid)
	require.NoError(t, err)
	require.True(t, ok)

	uploadKey := `{"serialNumber":"urn:uuid:abc","version":3,"stats":{}}`
	s.UploadedCallback(nil, s.jobName, uploadKey)

	status := queryDiscovery(t, ts, s.kind, uuid)
	require.Equal(t, "completed", status.Status)
	require.Len(t, status.Meta, 2)

	// first meta item is the base64 upload credential
	require.Equal(t, lensResultMetadataUploadKeyAttrUUID, status.Meta[0].UUID)
	credentialContent, ok := status.Meta[0].Content[0].(map[string]any)
	require.True(t, ok)
	credentialData, ok := credentialContent["data"].(map[string]any)
	require.True(t, ok)
	encoded, ok := credentialData["code"].(string)
	require.True(t, ok)
	decoded, err := base64.StdEncoding.DecodeString(encoded)
	require.NoError(t, err)
	require.JSONEq(t, uploadKey, string(decoded))

	// second meta item is the resolvable repository URI built from the
	// credential's serialNumber and version
	uriContent, ok := status.Meta[1].Content[0].(map[string]any)
	require.True(t, ok)
	require.Equal(t,
		"http://localhost:8082/api/v1/bom/urn:uuid:abc?version=3",
		uriContent["data"])
}

func queryDiscovery(t *testing.T, ts *httptest.Server, kind, uuid string) getDiscoveryResponse {
	t.Helper()
	body, err := json.Marshal(getDiscoveryRequest{Name: "test", Kind: kind})
	require.NoError(t, err)
	resp, err := http.Post(ts.URL+"/v1/discoveryProvider/discover/"+uuid,
		"application/json", bytes.NewReader(body))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var got getDiscoveryResponse
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	return got
}
