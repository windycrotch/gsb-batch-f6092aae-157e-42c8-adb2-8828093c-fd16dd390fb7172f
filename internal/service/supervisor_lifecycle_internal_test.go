package service

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/OmniTrustILM/cbom-lens/internal/model"

	"github.com/stretchr/testify/require"
)

// runTestBinary re-executes the current test binary with the hidden
// _LENS_TEST_EXIT_CODE protocol (see service_test.go TestMain) to obtain a
// real *os.ProcessState for the given exit code.
func runTestBinary(t *testing.T, exitCode int) *os.ProcessState {
	t.Helper()
	exe, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(exe, "-test.run", "^$")
	cmd.Env = append(os.Environ(), "_LENS_TEST_EXIT_CODE="+itoa(exitCode))
	err = cmd.Run()
	if exitCode != 0 {
		require.Error(t, err)
	}
	state := cmd.ProcessState
	require.NotNil(t, state)
	return state
}

func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var b [20]byte
	pos := len(b)
	for i > 0 {
		pos--
		b[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		b[pos] = '-'
	}
	return string(b[pos:])
}

func successProcessState(t *testing.T) *os.ProcessState {
	t.Helper()
	return runTestBinary(t, 0)
}

func failedProcessState(t *testing.T, exitCode int) *os.ProcessState {
	t.Helper()
	return runTestBinary(t, exitCode)
}

// recordingUploader is an uploader that records uploads and pre-upload failure
// notifications for asserting the supervisor's discovery lifecycle wiring.
type recordingUploader struct {
	mu        sync.Mutex
	uploads   int
	failures  []string
	uploadErr error
}

func (r *recordingUploader) Upload(_ context.Context, _ string, _ []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.uploads++
	return r.uploadErr
}

func (r *recordingUploader) NotifyFailure(err error, _ string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, err.Error())
}

func (r *recordingUploader) uploadCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.uploads
}

func (r *recordingUploader) failureReasons() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.failures...)
}

func newTestSupervisor(t *testing.T, uploader model.Uploader) *Supervisor {
	t.Helper()
	cfg := model.Config{Service: model.Service{Mode: model.ServiceModeDiscovery}}
	s, err := NewSupervisor(context.Background(), cfg)
	require.NoError(t, err)
	s = s.WithUploaders(context.Background(), uploader)
	s.WithShutdownGrace(50 * time.Millisecond)
	return s
}

// TestSupervisor_FailedScanNotifiesFailure: a scan ending with an error never
// reaches Upload, but the failure is reported so the discovery can be finalized
// as failed and its execution slot released.
func TestSupervisor_FailedScanNotifiesFailure(t *testing.T) {
	uploader := &recordingUploader{}
	s := newTestSupervisor(t, uploader)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = s.Do(ctx)
		close(done)
	}()

	s.results <- Result{JobName: "job-1", Err: errors.New("exit code 7")}

	require.Eventually(t, func() bool {
		return len(uploader.failureReasons()) == 1
	}, time.Second, 10*time.Millisecond)
	require.Contains(t, uploader.failureReasons()[0], "exit code 7")
	require.Equal(t, 0, uploader.uploadCount())

	cancel()
	<-done
}

// TestSupervisor_NonZeroExitNotifiesFailure: a non-zero process exit is a
// failure even when result.Err itself is nil.
func TestSupervisor_NonZeroExitNotifiesFailure(t *testing.T) {
	uploader := &recordingUploader{}
	s := newTestSupervisor(t, uploader)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = s.Do(ctx)
		close(done)
	}()

	s.results <- Result{JobName: "job-1", State: failedProcessState(t, 2)}

	require.Eventually(t, func() bool {
		return len(uploader.failureReasons()) == 1
	}, time.Second, 10*time.Millisecond)
	require.Contains(t, uploader.failureReasons()[0], "exit code 2")
	require.Equal(t, 0, uploader.uploadCount())

	cancel()
	<-done
}

// TestSupervisor_SuccessfulScanUploads: a successful scan is uploaded and no
// failure notification fires.
func TestSupervisor_SuccessfulScanUploads(t *testing.T) {
	uploader := &recordingUploader{}
	s := newTestSupervisor(t, uploader)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = s.Do(ctx)
		close(done)
	}()

	s.results <- Result{JobName: "job-1", State: successProcessState(t)}

	require.Eventually(t, func() bool {
		return uploader.uploadCount() == 1
	}, time.Second, 10*time.Millisecond)
	require.Empty(t, uploader.failureReasons())

	cancel()
	<-done
}

// TestSupervisor_ShutdownGraceFailsInFlightScan: when the context is canceled
// while a scan is still running and it does not finish within the grace
// period, the supervisor reports the interruption as a failure itself rather
// than leaving the discovery in progress.
func TestSupervisor_ShutdownGraceFailsInFlightScan(t *testing.T) {
	uploader := &recordingUploader{}
	s := newTestSupervisor(t, uploader)
	s.activeJob = "job-1"

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = s.Do(ctx)
		close(done)
	}()

	cancel()
	<-done

	reasons := uploader.failureReasons()
	require.Len(t, reasons, 1)
	require.Contains(t, reasons[0], "shutting down")
	require.Equal(t, 0, uploader.uploadCount())
}

// TestSupervisor_ShutdownAcceptsLateResult: a scan that finishes within the
// grace period is processed normally (uploaded) instead of being force-failed.
func TestSupervisor_ShutdownAcceptsLateResult(t *testing.T) {
	uploader := &recordingUploader{}
	s := newTestSupervisor(t, uploader)
	// use the full grace period so the result delivery below always lands
	// inside the window regardless of machine scheduling
	s.shutdownGrace = 5 * time.Second
	s.activeJob = "job-1"

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		_ = s.Do(ctx)
		close(done)
	}()

	// cancel first, then deliver the result before the grace elapses
	cancel()
	s.results <- Result{JobName: "job-1", State: successProcessState(t)}

	<-done
	require.Equal(t, 1, uploader.uploadCount())
	require.Empty(t, uploader.failureReasons())
}

// TestSupervisor_ShutdownWithoutActiveJobReturnsImmediately: with no scan in
// flight, cancellation must not emit any failure notification.
func TestSupervisor_ShutdownWithoutActiveJobReturnsImmediately(t *testing.T) {
	uploader := &recordingUploader{}
	s := newTestSupervisor(t, uploader)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err := s.Do(ctx)

	require.NoError(t, err)
	require.Less(t, time.Since(start), 500*time.Millisecond)
	require.Empty(t, uploader.failureReasons())
}
