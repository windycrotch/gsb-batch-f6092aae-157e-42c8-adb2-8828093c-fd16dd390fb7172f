package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/EvilFreelancer/tgfake/pkg/botapi"
	"github.com/EvilFreelancer/tgfake/pkg/webapp"
)

type webhookState struct {
	url            string
	secret         string
	token          string
	ip             string
	maxConnections int
	certificate    bool
	lastErrorDate  int64
	lastError      string
	version        int
	ctx            context.Context
	cancel         context.CancelFunc
	client         *http.Client
}

var webhookSecret = regexp.MustCompile(`^[A-Za-z0-9_-]*$`)

func (s *Server) setWebhook(w http.ResponseWriter, req *http.Request, method string, params url.Values) {
	rawURL := params.Get("url")
	if strings.EqualFold(method, "deleteWebhook") {
		rawURL = ""
	}
	problem := ""
	if rawURL != "" {
		u, err := url.Parse(rawURL)
		if err != nil || u.Hostname() == "" || (u.Scheme != "https" && u.Scheme != "http") {
			problem = "Bad Request: invalid webhook URL specified"
		} else if !webapp.IsLoopbackHost(u.Hostname()) && (!s.opts.AllowHTTPWebhook || u.Scheme != "http") {
			if u.Scheme != "https" {
				problem = "Bad Request: bad webhook: An HTTPS URL must be provided for webhook"
			} else if port := u.Port(); port != "" && port != "443" && port != "80" && port != "88" && port != "8443" {
				problem = "Bad Request: bad webhook: Webhook can be set up only on ports 80, 88, 443 or 8443"
			}
		}
		if problem == "" && len(params.Get("secret_token")) > 256 {
			problem = "Bad Request: secret token is too long"
		}
		if problem == "" && !webhookSecret.MatchString(params.Get("secret_token")) {
			problem = "Bad Request: secret token contains illegal characters"
		}
	}
	var allowed []string
	changeAllowed := params.Get("allowed_updates") != "" && params.Get("allowed_updates") != "null"
	if changeAllowed && json.Unmarshal([]byte(params.Get("allowed_updates")), &allowed) != nil {
		problem = "Bad Request: can't parse allowed_updates JSON array"
	}
	client := *s.opts.HTTPClient
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
	hasCertificate := false
	if rawURL != "" && req.MultipartForm != nil && len(req.MultipartForm.File["certificate"]) > 0 {
		file, err := req.MultipartForm.File["certificate"][0].Open()
		if err != nil {
			problem = "Bad Request: invalid certificate"
		} else {
			certificate, readErr := io.ReadAll(io.LimitReader(file, 3<<20))
			_ = file.Close()
			roots, _ := x509.SystemCertPool()
			if roots == nil {
				roots = x509.NewCertPool()
			}
			if readErr != nil || !roots.AppendCertsFromPEM(certificate) {
				problem = "Bad Request: invalid certificate"
			} else {
				transport := http.DefaultTransport.(*http.Transport).Clone()
				if existing, ok := client.Transport.(*http.Transport); ok {
					transport = existing.Clone()
				}
				if transport.TLSClientConfig == nil {
					transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
				} else {
					transport.TLSClientConfig = transport.TLSClientConfig.Clone()
				}
				transport.TLSClientConfig.RootCAs = roots
				client.Transport = transport
				hasCertificate = true
			}
		}
	}
	if problem != "" {
		s.writeError(w, method, params, 400, problem, 0)
		return
	}
	maxConnections := atoi(params.Get("max_connections"))
	if params.Get("max_connections") == "" {
		maxConnections = 40
	}
	maxConnections = max(1, min(100, maxConnections))
	token := s.Token()
	ctx, cancel := context.WithCancel(s.networkCtx)
	s.mu.Lock()
	if s.webhook.cancel != nil {
		s.webhook.cancel()
	}
	s.webhook = webhookState{url: rawURL, secret: params.Get("secret_token"), token: token, ip: params.Get("ip_address"), maxConnections: maxConnections, certificate: hasCertificate, version: s.webhook.version + 1, ctx: ctx, cancel: cancel, client: &client}
	if changeAllowed {
		s.allowed = append([]string(nil), allowed...)
	}
	if truthy(params.Get("drop_pending_updates")) {
		s.pending = nil
	}
	s.wakeLocked()
	s.mu.Unlock()
	s.writeResult(w, method, params, true)
}

func (s *Server) webhookInfo(w http.ResponseWriter, method string, params url.Values) {
	s.mu.Lock()
	state := s.webhook
	info := map[string]any{"url": state.url, "has_custom_certificate": state.certificate, "pending_update_count": len(s.pending), "allowed_updates": append([]string(nil), s.allowed...)}
	if state.url != "" {
		info["max_connections"] = state.maxConnections
		if state.ip != "" {
			info["ip_address"] = state.ip
		}
		if state.lastErrorDate != 0 {
			info["last_error_date"], info["last_error_message"] = state.lastErrorDate, state.lastError
		}
	}
	s.mu.Unlock()
	s.writeResult(w, method, params, info)
}

// webhookRetryBase is the pause after the first failed delivery of an update;
// every further failure doubles it up to webhookRetryMax. A receiver that keeps
// refusing requests is probed a few times per second at most early on and then
// once every couple of seconds, so a fast-failing endpoint can never spin the
// delivery loop or burn CPU.
const (
	webhookRetryBase = 100 * time.Millisecond
	webhookRetryMax  = 2 * time.Second
)

// webhookRetryDelay is the increasing pause before the next attempt of an
// update that has already failed failures times (failures counts the attempts
// already made).
func webhookRetryDelay(failures int) time.Duration {
	if failures < 1 {
		failures = 1
	}
	shift := min(failures-1, 10)
	return min(webhookRetryBase*time.Duration(1<<shift), webhookRetryMax)
}

// deliverWebhooks is the single delivery goroutine for the server. The queue is
// strict head-of-line: s.pending[0] is the oldest undelivered update and stays
// there until a receiver answers 2xx. A failed head is retried with growing
// delays; the retry streak is scoped to the webhook generation (version) and
// update id, so a new setWebhook/deleteWebhook supersedes it at once and the
// current state starts again from the backlog head.
func (s *Server) deliverWebhooks() {
	defer close(s.webhookDone)

	var (
		streakGen int // webhook version the streak below belongs to
		streakID  int // update id the streak below belongs to
		failures  int // failed attempts already made for streakID in streakGen
	)
	resetStreak := func() {
		streakGen, streakID, failures = 0, 0, 0
	}

	for {
		s.mu.Lock()
		state := s.webhook
		if state.url == "" || len(s.pending) == 0 {
			wake := s.wake
			s.mu.Unlock()
			resetStreak()
			select {
			case <-wake:
				continue
			case <-s.closing:
				return
			}
		}
		update := s.pending[0]
		s.mu.Unlock()

		if state.version != streakGen || update.UpdateID != streakID {
			streakGen, streakID, failures = state.version, update.UpdateID, 0
		}

		body, _ := json.Marshal(update)
		responseBody, err := s.postWebhook(state, body)

		s.mu.Lock()
		current := s.webhook.version == state.version
		switch {
		case err == nil:
			// A 2xx is definitive acceptance. Remove the update from the shared
			// backlog exactly once, by id, even if the webhook was replaced while
			// the call was in flight: a confirmed delivery is never posted again,
			// and the next queued update becomes the new address's head.
			s.dropUpdateLocked(update.UpdateID)
			if current {
				// The recovered state owns the info view: the error of this
				// generation is stale once its update got through.
				s.webhook.lastErrorDate = 0
				s.webhook.lastError = ""
			}
		case current && state.ctx.Err() == nil && !s.closed():
			// Only a failure of the generation still current is reported on
			// getWebhookInfo; a cancellation belongs to a replaced/deleted or
			// closing state and must not taint the new one.
			failures++
			s.webhook.lastErrorDate = s.now().Unix()
			s.webhook.lastError = err.Error()
		}
		s.mu.Unlock()

		if s.closed() {
			return
		}
		if err == nil {
			if current {
				// A receiver may answer with a Bot API call (webhook reply).
				s.webhookReply(state.ctx, state.token, responseBody)
			}
			resetStreak()
			continue
		}
		if !current || state.ctx.Err() != nil {
			// Superseded by a new setWebhook/deleteWebhook, or cancelled for
			// shutdown: serve the current state from the head immediately,
			// without carrying the old pause over.
			resetStreak()
			continue
		}

		timer := time.NewTimer(webhookRetryDelay(failures))
		select {
		case <-timer.C:
		case <-state.ctx.Done():
			timer.Stop()
			resetStreak()
			continue
		case <-s.closing:
			timer.Stop()
			return
		}
		timer.Stop()
	}
}

// postWebhook performs one POST of an update to the webhook and returns the
// response body. A transport error, a timeout or a non-2xx status is a delivery
// failure with a Telegram-style diagnostic.
func (s *Server) postWebhook(state webhookState, body []byte) ([]byte, error) {
	req, err := http.NewRequestWithContext(state.ctx, http.MethodPost, state.url, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if state.secret != "" {
		req.Header.Set("X-Telegram-Bot-Api-Secret-Token", state.secret)
	}
	response, err := state.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4<<20))
		return nil, fmt.Errorf("Wrong response from the webhook: %d %s", response.StatusCode, http.StatusText(response.StatusCode)) //nolint:staticcheck // Telegram's diagnostic starts with a capital letter.
	}
	responseBody, readErr := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if readErr != nil {
		// The receiver already answered 2xx, which is the acceptance signal
		// for a webhook delivery; the body is only an optional bot reply. A
		// body-read abort is typically the generation context being cancelled
		// by a concurrent switch or Close, and treating it as a failure would
		// redeliver an update the receiver has already accepted.
		return nil, nil
	}
	return responseBody, nil
}

// dropUpdateLocked removes the queued update with the given id. While a webhook
// is active the delivery goroutine is the only remover, but removal by id stays
// correct if Reset or drop_pending_updates replaced the queue first.
// Caller holds s.mu.
func (s *Server) dropUpdateLocked(id int) {
	for i, queued := range s.pending {
		if queued.UpdateID != id {
			continue
		}
		copy(s.pending[i:], s.pending[i+1:])
		s.pending[len(s.pending)-1] = botapi.Update{}
		s.pending = s.pending[:len(s.pending)-1]
		return
	}
}

type webhookResponse struct{ header http.Header }

func (w *webhookResponse) Header() http.Header            { return w.header }
func (w *webhookResponse) WriteHeader(status int)         {}
func (w *webhookResponse) Write(body []byte) (int, error) { return len(body), nil }

func (s *Server) webhookReply(ctx context.Context, token string, body []byte) {
	var params map[string]json.RawMessage
	if json.Unmarshal(body, &params) != nil {
		return
	}
	var method string
	if json.Unmarshal(params["method"], &method) != nil || method == "" || strings.ContainsAny(method, "/?#") {
		return
	}
	delete(params, "method")
	raw, _ := json.Marshal(params)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "/bot"+token+"/"+method, bytes.NewReader(raw))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	// A fault that loses the response aborts with http.ErrAbortHandler, which
	// only net/http recovers; here there is no connection, the call is filed.
	defer func() {
		if v := recover(); v != nil && v != http.ErrAbortHandler {
			panic(v)
		}
	}()
	s.serveBotAPI(&webhookResponse{header: make(http.Header)}, req)
}
