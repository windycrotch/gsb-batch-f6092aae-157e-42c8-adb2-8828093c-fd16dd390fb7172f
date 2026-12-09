package http2

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net/http"
)

// ErrEchoMismatch is returned when the echoed bytes differ from the upload.
var ErrEchoMismatch = errors.New("echo payload mismatch")

// ErrShortEcho is returned when the echo ends before the full upload length.
var ErrShortEcho = errors.New("short echo")

// Client is an HTTP/2 client for the streaming echo service. A single
// Client multiplexes all requests over shared HTTP/2 connections and is
// safe for concurrent use.
type Client struct {
	hc *http.Client
	tr *http.Transport
}

// NewClient creates a Client. The server uses a self-signed certificate,
// so verification is skipped (loopback test service only).
func NewClient() *Client {
	tr := &http.Transport{
		TLSClientConfig:   &tls.Config{InsecureSkipVerify: true},
		ForceAttemptHTTP2: true,
	}
	return &Client{hc: &http.Client{Transport: tr}, tr: tr}
}

// Post streams data to url and reads the echo back, verifying it
// byte-for-byte against data. It returns the number of echo bytes
// received. See PostReader for cancellation semantics.
func (c *Client) Post(ctx context.Context, url string, data []byte) (received int64, err error) {
	return c.PostReader(ctx, url, bytes.NewReader(data), data)
}

// PostReader streams body to url and reads the echo back. If expected is
// non-nil, the echo is verified byte-for-byte against it and its length
// must match exactly. The response body is always closed before returning.
//
// If ctx is cancelled (or the server goes away) mid-exchange, PostReader
// returns promptly with a non-nil error wrapping the cause — it never
// hangs silently. (The stdlib HTTP/2 response body read is not
// context-aware once headers have arrived, so a watchdog closes the
// response body when ctx is done to interrupt the blocked read.)
func (c *Client) PostReader(ctx context.Context, url string, body io.Reader, expected []byte) (received int64, err error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, body)
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")

	resp, err := c.hc.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return 0, fmt.Errorf("post cancelled: %w", ctx.Err())
		}
		return 0, fmt.Errorf("post: %w", err)
	}
	// Guarantee the response body (and its stream resources) is released
	// on every path: success, mismatch, cancellation, server shutdown.
	defer resp.Body.Close()
	// Watchdog: interrupt a blocked body read when the context is done.
	stop := context.AfterFunc(ctx, func() { resp.Body.Close() })
	defer stop()

	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("unexpected status: %s", resp.Status)
	}

	buf := make([]byte, 32*1024)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			if expected != nil {
				end := received + int64(n)
				if end > int64(len(expected)) || !bytes.Equal(buf[:n], expected[received:end]) {
					return received, fmt.Errorf("%w at offset %d", ErrEchoMismatch, received)
				}
			}
			received += int64(n)
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			if ctx.Err() != nil {
				return received, fmt.Errorf("echo cancelled: %w", ctx.Err())
			}
			return received, fmt.Errorf("read echo: %w", rerr)
		}
	}

	if expected != nil && received != int64(len(expected)) {
		return received, fmt.Errorf("%w: got %d bytes, want %d", ErrShortEcho, received, len(expected))
	}
	return received, nil
}

// Close releases idle connections held by the client.
func (c *Client) Close() {
	c.tr.CloseIdleConnections()
}
