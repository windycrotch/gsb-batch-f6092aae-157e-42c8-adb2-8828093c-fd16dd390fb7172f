package webservice

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"sync"
	"time"
)

const speedSessionTTL = 75 * time.Second

// maxSpeedSessions is the global admission budget: at most two visitors may
// hold a session at any instant. maxSpeedStreams bounds each session's
// simultaneous transfers.
const maxSpeedSessions = 2
const maxSpeedStreams = 8

// speedIdleGrace reclaims a session whose visitor vanished (closed tab, dropped
// connection) without sending the stop beacon. Every admitted transfer renews
// lastSeen, so an active run is never reclaimed; once no transfer remains, the
// abandoned record is dropped within this window.
const speedIdleGrace = 5 * time.Second

type speedSession struct {
	ip, host string
	lastSeen time.Time
	expires  time.Time
	active   int
	closed   bool
}

func (s *speedSession) released(now time.Time) bool { return s.closed || !now.Before(s.expires) }
func (s *speedSession) idle(now time.Time) bool {
	return s.active == 0 && now.Sub(s.lastSeen) >= speedIdleGrace
}

type speedAdmission struct {
	mu       sync.Mutex
	sessions map[string]*speedSession
}

var speedSlots = &speedAdmission{sessions: map[string]*speedSession{}}

// prune drops every record that no longer holds a global slot or an active
// stream. Slots are counted separately in `holdsSlot`.
func (l *speedAdmission) prune(now time.Time) {
	for k, s := range l.sessions {
		// Keep records that still hold a slot or have a transfer in flight so
		// its `active` decrement can find them; the rest is collectable.
		if s.active == 0 && (s.released(now) || s.idle(now)) {
			delete(l.sessions, k)
		}
	}
}

// holdsSlot reports whether a session still consumes one of the two global
// slots: released or expired sessions no longer count, even if their last
// transfers are still draining.
func (l *speedAdmission) holdsSlot(s *speedSession, now time.Time) bool {
	return !s.released(now) && !s.idle(now)
}

func (l *speedAdmission) start(ip, host string, now time.Time) (string, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.prune(now)
	held := 0
	for _, s := range l.sessions {
		if !l.holdsSlot(s, now) {
			continue
		}
		held++
		if s.ip == ip {
			return "", false
		}
	}
	if held >= maxSpeedSessions {
		return "", false
	}
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		return "", false
	}
	token := hex.EncodeToString(b)
	l.sessions[token] = &speedSession{ip: ip, host: host, lastSeen: now, expires: now.Add(speedSessionTTL)}
	return token, true
}

// release ends a session. When no transfer is still draining the record is
// removed immediately so the next visitor can start at once; otherwise it is
// only marked closed and disappears as soon as the last transfer returns.
func (l *speedAdmission) release(token, ip, host string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if s := l.sessions[token]; s != nil && s.ip == ip && s.host == host {
		s.closed = true
	}
	l.prune(time.Now())
}

func (l *speedAdmission) enter(token, ip, host string, now time.Time) (func(), int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.prune(now)
	s := l.sessions[token]
	if s == nil || s.closed || !now.Before(s.expires) || s.ip != ip || s.host != host {
		return nil, http.StatusForbidden
	}
	if s.active >= maxSpeedStreams {
		return nil, http.StatusTooManyRequests
	}
	s.active++
	s.lastSeen = now
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			s.active--
			s.lastSeen = time.Now()
			l.prune(time.Now())
		})
	}, 0
}
func speedTestManaged(w http.ResponseWriter, r *http.Request) { speedSlots.serve(w, r) }

// speedTestTransferRequest reports whether a request carries a speed-test
// session token for a transfer or stop endpoint. Such a request is authorized
// by the token (random, IP-bound, host-bound) instead of the rule's login, so a
// run started before a credential change can finish and release its slot.
func speedTestTransferRequest(r *http.Request) bool {
	if r.URL.Query().Get("session") == "" {
		return false
	}
	switch r.URL.Query().Get("dws_test") {
	case "stop", "empty", "garbage", "ping", "download", "upload":
		return true
	}
	return false
}
func (l *speedAdmission) serve(w http.ResponseWriter, r *http.Request) {
	action := r.URL.Query().Get("dws_test")
	ip, host := clientAddress(r), r.Host
	if action == "start" || action == "stop" {
		w.Header().Set("Cache-Control", "no-store")
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "请求方法不支持", 405)
			return
		}
		if origin := r.Header.Get("Origin"); origin != "" {
			u, err := url.Parse(origin)
			if err != nil || u.Host != host {
				http.Error(w, "请求来源不匹配", 403)
				return
			}
		}
		if action == "stop" {
			l.release(r.URL.Query().Get("session"), ip, host)
			w.WriteHeader(204)
			return
		}
		token, ok := l.start(ip, host, time.Now())
		if !ok {
			w.Header().Set("Retry-After", "5")
			http.Error(w, "测速名额已满，或当前 IP 已有测速任务，请稍后重试。", 429)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{"session": token})
		return
	}
	switch action {
	case "empty", "garbage", "ping", "download", "upload":
		leave, code := l.enter(r.URL.Query().Get("session"), ip, host, time.Now())
		if code != 0 {
			w.Header().Set("Cache-Control", "no-store")
			if code == 429 {
				w.Header().Set("Retry-After", "5")
			}
			http.Error(w, "测速会话无效、已过期或并发请求过多，请重新开始测速。", code)
			return
		}
		defer leave()
	}
	speedTest(w, r)
}
