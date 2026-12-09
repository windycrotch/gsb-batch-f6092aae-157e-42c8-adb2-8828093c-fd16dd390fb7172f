package flute

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	noMatchedRouteMsgTpl = `no route matches the request.
url: %s
method: %s
query:
%s
header:
%s
body:
%s`
)

// RoundTrip implements http.RoundTripper.
// RoundTrip traverses the matched route and run the test and returns response.
//
// RoundTrip reads the request body only once and closes the original body.
// The matcher, tester, and response stages all see the same body content,
// and the request is handled on a per-call copy so that concurrent
// RoundTrips through the same Transport never interfere with each other.
func (transport Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	body, err := snapshotRequestBody(req)
	if err != nil {
		transport.logf("failed to read the request body: %v", err)
	}
	creq := cloneRequestWithBody(req, body)
	for _, service := range transport.Services {
		if !isMatchService(creq, service) {
			continue
		}
		for _, route := range service.Routes {
			b, err := isMatch(creq, route.Matcher)
			if err != nil {
				transport.logf("failed to check whether the route matches the request: %v", err)
			}
			if !b {
				continue
			}
			// test
			if transport.T != nil {
				rewindBody(creq)
				testRequest(transport.T, creq, service, route)
			}
			// return response
			rewindBody(creq)
			return createHTTPResponse(creq, route.Response)
		}
	}
	// no route matches the request
	if transport.Transport != nil {
		// hand the request over with the body intact
		rewindBody(creq)
		return transport.Transport.RoundTrip(creq)
	}
	return noMatchedRouteRoundTrip(transport.T, creq)
}

func (transport Transport) logf(format string, args ...any) {
	if transport.T != nil {
		transport.T.Logf(format, args...)
	} else {
		fmt.Fprintf(os.Stderr, format+"\n", args...)
	}
}

func makeNoMatchedRouteMsg(t *testing.T, req *http.Request) string {
	query := req.URL.Query()
	qArr := make([]string, len(query))
	i := 0
	for k, v := range query {
		qArr[i] = "  " + k + ": " + strings.Join(v, ", ")
		i++
	}

	hArr := make([]string, len(req.Header))
	j := 0
	for k, v := range req.Header {
		hArr[j] = "  " + k + ": " + strings.Join(v, ", ")
		j++
	}

	body := ""
	if req.Body != nil {
		b, err := readBody(req)
		if err != nil {
			assert.Nil(t, err, "failed to reqd the request body")
		} else {
			body = string(b)
		}
	}
	return fmt.Sprintf(
		noMatchedRouteMsgTpl,
		req.URL.String(),
		req.Method,
		strings.Join(qArr, "\n"),
		strings.Join(hArr, "\n"),
		body,
	)
}

func noMatchedRouteRoundTrip(t *testing.T, req *http.Request) (*http.Response, error) {
	if t != nil {
		require.Fail(t, makeNoMatchedRouteMsg(t, req))
	}
	return &http.Response{
		Request:    req,
		StatusCode: http.StatusNotFound,
		Body:       io.NopCloser(strings.NewReader(`{"message": "no route matches the request"}`)),
	}, nil
}
