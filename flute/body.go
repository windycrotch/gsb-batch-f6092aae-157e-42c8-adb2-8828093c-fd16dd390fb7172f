package flute

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
)

// snapshotRequestBody reads the request body once and returns its content.
//
// The original body is always closed exactly once, as the http.RoundTripper
// contract requires, so the body never leaks. If the request doesn't define
// GetBody, the body and GetBody are restored from the snapshot so that the
// same request object can be reused (e.g. retries). If GetBody is defined,
// the snapshot is taken from GetBody and the request is left untouched, which
// keeps concurrent reuse of requests created by http.NewRequest race free.
func snapshotRequestBody(req *http.Request) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}
	if req.GetBody != nil {
		rc, err := req.GetBody()
		if err != nil {
			return nil, fmt.Errorf("failed to get the request body: %w", err)
		}
		b, err := io.ReadAll(rc)
		rc.Close()
		// Close the original body per the RoundTripper contract.
		req.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("failed to read the request body: %w", err)
		}
		return b, nil
	}
	b, err := io.ReadAll(req.Body)
	// Close the original body per the RoundTripper contract.
	req.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("failed to read the request body: %w", err)
	}
	// Restore the body so that the request object can be reused.
	req.Body = io.NopCloser(bytes.NewReader(b))
	req.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(b)), nil
	}
	return b, nil
}

// cloneRequestWithBody returns a shallow copy of req whose Body is a fresh
// reader of body. RoundTrip works on this copy so that concurrent RoundTrips
// never share mutable body state and never interfere with each other.
func cloneRequestWithBody(req *http.Request, body []byte) *http.Request {
	creq := new(http.Request)
	*creq = *req
	if body == nil {
		creq.Body = nil
		creq.GetBody = nil
		return creq
	}
	creq.Body = io.NopCloser(bytes.NewReader(body))
	creq.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(body)), nil
	}
	return creq
}

// readBody reads req.Body fully and rewinds it, so that every subsequent
// reader (other matchers, testers, and response functions) sees the same
// body content.
func readBody(req *http.Request) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}
	b, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, fmt.Errorf("failed to read the request body: %w", err)
	}
	req.Body.Close()
	req.Body = io.NopCloser(bytes.NewReader(b))
	return b, nil
}

// rewindBody resets req.Body from req.GetBody. It is used between the match,
// test, and response stages so that even custom Match/Test/Response functions
// which consume the body don't starve the subsequent stages.
func rewindBody(req *http.Request) {
	if req.GetBody == nil {
		return
	}
	if req.Body != nil {
		req.Body.Close()
	}
	rc, err := req.GetBody()
	if err != nil {
		return
	}
	req.Body = rc
}
