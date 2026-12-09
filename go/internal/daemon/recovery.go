package daemon

import (
	"context"
	"fmt"
	"strings"
)

// recoveryJob coalesces concurrent recoveries of one stale session: the first
// caller re-attaches the tab once and publishes the replacing session; the
// others wait and replay their own calls on that same replacement.
type recoveryJob struct {
	done chan struct{}
	repl string // the session replacing the stale one; "" when re-attach failed
}

func shutdownErrorMap() map[string]any {
	return map[string]any{"error": "daemon is shutting down"}
}

func (d *Daemon) shuttingNow() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.shutting
}

// sessionTabLocked resolves the tab a session acts on. The attached current
// session aliases d.session/d.targetID; every other session is in the cache.
// Caller holds d.mu.
func (d *Daemon) sessionTabLocked(sid string) string {
	if sid == "" {
		return ""
	}
	if sid == d.session {
		return d.targetID
	}
	return d.tabTargets[sid]
}

// recoverAndReplay recovers a call whose session CDP reported missing. The
// recovery is anchored to the stale session's own tab: that tab is attached
// again (the new session is the replacement) and the call is retried only on
// it. A closed tab or a refused re-attach is reported as a failure instead of
// redirecting the call onto another agent's tab. Every caller is registered
// with the shutdown drain so a shutdown cancels and waits for all of them.
func (d *Daemon) recoverAndReplay(ctx context.Context, method string, params any, staleSID, staleMsg string) map[string]any {
	rctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r := d.beginRecovery(cancel) // nil when the shutdown barrier is already set
	if r == nil {
		return shutdownErrorMap()
	}
	defer d.finishRecovery(r)

	// Atomic single-flight election: lookup the replacement chain and an
	// in-flight job; if neither exists, this caller becomes the leader by
	// inserting its job, all under d.mu.
	d.mu.Lock()
	tid := d.sessionTabLocked(staleSID)
	repl := d.replaces[staleSID]
	job, jobExists := d.recoveryJobs[staleSID]
	if repl == "" && !jobExists {
		job = &recoveryJob{done: make(chan struct{})}
		d.recoveryJobs[staleSID] = job
	}
	d.mu.Unlock()

	// A previous recovery already mapped this exact stale session to its replacement.
	if repl != "" {
		return d.replayReplacement(rctx, method, params, repl, staleMsg)
	}
	// Another request is recovering the same stale session; join its result.
	if jobExists {
		select {
		case <-job.done:
			if d.shuttingNow() {
				return shutdownErrorMap()
			}
			if job.repl != "" {
				return d.replayReplacement(rctx, method, params, job.repl, staleMsg)
			}
			return map[string]any{"error": staleMsg}
		case <-rctx.Done():
			if d.shuttingNow() {
				return shutdownErrorMap()
			}
			return map[string]any{"error": rctx.Err().Error()}
		}
	}

	// Leader: remove the job once the recovery (and its result publication) is done.
	defer func() {
		d.mu.Lock()
		if d.recoveryJobs[staleSID] == job {
			delete(d.recoveryJobs, staleSID)
		}
		d.mu.Unlock()
		close(job.done)
	}()

	if tid == "" || d.shuttingNow() || rctx.Err() != nil {
		return shutdownErrorMap()
	}

	newSID, err := d.reattachTabForRecovery(rctx, tid, staleSID)
	if err != nil {
		if rctx.Err() != nil || d.shuttingNow() {
			return shutdownErrorMap()
		}
		d.logf(fmt.Sprintf("recovery of stale session %s on tab %s failed: %v", staleSID, tid, err))
		return map[string]any{"error": err.Error()}
	}
	d.enableDefaultDomains(rctx, newSID)
	job.repl = newSID
	if d.shuttingNow() || rctx.Err() != nil {
		return shutdownErrorMap()
	}
	return d.replayReplacement(rctx, method, params, newSID, staleMsg)
}

// reattachTabForRecovery attaches the SAME tab again, records the replacement
// chain (so delayed requests on older sessions converge here too) and moves
// the daemon's shared current-session alias when the stale session was it.
func (d *Daemon) reattachTabForRecovery(ctx context.Context, tid, staleSID string) (string, error) {
	d.attachMu.Lock()
	defer d.attachMu.Unlock()
	// Serialise against set_session moving the shared tab, as the old recovery did.
	lock(d.sessionState)
	defer unlock(d.sessionState)
	sid, err := d.attach(ctx, tid)
	if err != nil {
		return "", err
	}
	d.mu.Lock()
	d.recordReplacement(staleSID, sid)
	if staleSID == d.session {
		d.session, d.targetID = sid, tid
	}
	d.mu.Unlock()
	d.logf(fmt.Sprintf("recovered stale session %s -> %s on tab %s", staleSID, sid, tid))
	return sid, nil
}

// replayReplacement retries the original call on the session that replaces the
// stale one. If the replacement is itself gone, surface the original failure
// rather than chasing an unbounded chain or crossing to another tab. A cancel
// driven by the shutdown barrier reports the shutdown error.
func (d *Daemon) replayReplacement(ctx context.Context, method string, params any, repl, staleMsg string) map[string]any {
	res, err := d.send(ctx, method, params, repl)
	if err != nil {
		if d.shuttingNow() || ctx.Err() != nil {
			return shutdownErrorMap()
		}
		if strings.Contains(err.Error(), sessionNotFound) {
			return map[string]any{"error": staleMsg}
		}
		return map[string]any{"error": err.Error()}
	}
	return map[string]any{"result": res}
}
