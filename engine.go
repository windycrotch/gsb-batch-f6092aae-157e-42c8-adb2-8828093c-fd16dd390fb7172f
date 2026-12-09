package vodka

import (
	"context"
	"html/template"
	"log"
	"net"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/julienschmidt/httprouter"
)

type RouterGroup struct {
	prefix      string
	middlewares []HandlerFunc
	engine      *Engine
}

// httprouter wrapper
type Engine struct {
	router         *httprouter.Router
	WSConfig       *WSConfig
	trustedProxies []*net.IPNet
	templates      map[string]*template.Template
	templatesMu    sync.RWMutex
	sse            sseRegistry

	// srv is the *http.Server owned by Run so Shutdown can drain it.
	srvMu sync.Mutex
	srv   *http.Server
	*RouterGroup
}

// creates a new router
func NewRouter() *Engine {
	router := httprouter.New()
	router.HandleOPTIONS = false
	engine := &Engine{
		router:   router,
		WSConfig: DefaultWSConfig(),
	}

	engine.RouterGroup = &RouterGroup{
		prefix:      "",
		middlewares: make([]HandlerFunc, 0),
		engine:      engine,
	}

	return engine
}

func DefaultRouter() *Engine {
	engine := NewRouter()
	engine.Use(Logger(), Recovery(), ErrorHandler())
	return engine
}

func (rg *RouterGroup) Group(prefix string, middlewares ...HandlerFunc) *RouterGroup {
	newMiddlewares := make([]HandlerFunc, len(rg.middlewares), len(rg.middlewares)+len(middlewares))
	copy(newMiddlewares, rg.middlewares)
	newMiddlewares = append(newMiddlewares, middlewares...)

	return &RouterGroup{
		prefix:      rg.prefix + prefix,
		middlewares: newMiddlewares,
		engine:      rg.engine,
	}
}

func (rg *RouterGroup) Use(middlewares ...HandlerFunc) {
	rg.middlewares = append(rg.middlewares, middlewares...)
}

// Runs the http server
func (e *Engine) Run(addr string) error {
	if addr == "" {
		addr = ":8080"
	}

	log.Printf(Green+"Pouring Vodka on %s\n"+Reset, addr)

	srv := &http.Server{Addr: addr, Handler: e}
	e.srvMu.Lock()
	e.srv = srv
	e.srvMu.Unlock()

	// Using net/http
	return srv.ListenAndServe()
}

// Shutdown gracefully stops a server started with Run. It first terminates
// every open SSE stream (each handler unblocks from SSEContext.Done() and
// releases its quota), then drains ordinary in-flight HTTP requests.
//
// SSE streams are force-finished with a 2s write deadline, and the default
// server Shutdown timeout is 3s, which satisfies the requirement that all
// streams end and release within 3 seconds of shutdown. Pass a custom context
// to change the overall bound.
//
// Because all limiters keep their counters in memory, a restarted process
// starts with zero SSE quota usage — no stale counts survive.
func (e *Engine) Shutdown(ctx context.Context) error {
	// 1. Stop all long-lived streams first so they cannot hold Shutdown open.
	e.CloseAllSSE()

	e.srvMu.Lock()
	srv := e.srv
	e.srv = nil
	e.srvMu.Unlock()

	if srv == nil {
		// Run was never used (e.g. engine served through httptest): closing
		// streams is all that is needed.
		return nil
	}

	// 2. Drain ordinary requests.
	if ctx == nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
	}
	return srv.Shutdown(ctx)
}

// LoadHTMLGlob parses and caches templates from a glob pattern
func (e *Engine) LoadHTMLGlob(pattern string) error {
	e.templatesMu.Lock()
	defer e.templatesMu.Unlock()

	if e.templates == nil {
		e.templates = make(map[string]*template.Template)
	}

	tmpl, err := template.ParseGlob(pattern)
	if err != nil {
		return err
	}

	// Store parsed templates
	for _, t := range tmpl.Templates() {
		e.templates[t.Name()] = t
	}
	return nil
}

// LoadHTMLFiles parses and caches specific template files
func (e *Engine) LoadHTMLFiles(files ...string) error {
	e.templatesMu.Lock()
	defer e.templatesMu.Unlock()

	if e.templates == nil {
		e.templates = make(map[string]*template.Template)
	}

	for _, file := range files {
		tmpl, err := template.ParseFiles(file)
		if err != nil {
			return err
		}
		for _, t := range tmpl.Templates() {
			e.templates[t.Name()] = t
		}
	}
	return nil
}

// getTemplate returns a cached template by name
func (e *Engine) getTemplate(name string) *template.Template {
	e.templatesMu.RLock()
	defer e.templatesMu.RUnlock()
	if e.templates == nil {
		return nil
	}
	return e.templates[name]
}

// Serve Static files
func (rg *RouterGroup) Static(relativePath string, root string) {
	urlPattern := path.Join(relativePath, "/*filepath")

	fileServer := http.FileServer(http.Dir(root))

	rg.engine.router.GET(urlPattern, func(w http.ResponseWriter, r *http.Request, params httprouter.Params) {
		filepath := params.ByName("filepath")
		fullPath := path.Join(root, filepath)

		// Check if the requested file actually exists on the disk
		info, err := os.Stat(fullPath)

		// If the file doesn't exist OR it's a directory, serve index.html (React's entry point)
		if os.IsNotExist(err) || info.IsDir() {
			http.ServeFile(w, r, path.Join(root, "index.html"))
			return
		}

		// Otherwise, serve the actual file (css, js, images)
		// We use StripPrefix so /static/js/main.js looks in ./public/js/main.js
		http.StripPrefix(rg.prefix+relativePath, fileServer).ServeHTTP(w, r)
	})
}

// SPA fallback
func (e *Engine) ServeSPA(root string) {
	fs := http.FileServer(http.Dir(root))

	e.router.NotFound = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Clean path to prevent directory traversal attacks
		cleanedPath := filepath.Clean(r.URL.Path)
		absolutePath := filepath.Join(root, cleanedPath)

		// Check if the actual file (like a .js or .css file) exists
		info, err := os.Stat(absolutePath)
		if os.IsNotExist(err) || info.IsDir() {
			// File not found? It's probably a React frontend route (like /dashboard).
			// Serve index.html and let React handle the routing.
			http.ServeFile(w, r, filepath.Join(root, "index.html"))
			return
		}

		fs.ServeHTTP(w, r)
	})

}

// ServeHTTP intercepts every request before it hits the router
func (e *Engine) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method == http.MethodOptions {
		e.handlePreFlight(w, req)
		return
	}
	e.router.ServeHTTP(w, req)
}

func (e *Engine) handlePreFlight(w http.ResponseWriter, req *http.Request) {
	c := contextPool.Get().(*Context)
	// Passing e.middlewares so global middlewares like AllowCORS execute
	c.Initialize(w, req, nil, e.middlewares, e)

	defer func() {
		c.Reset()
		contextPool.Put(c)
	}()

	c.Next()

	// If the middleware didn't abort (e.g. no CORS middleware), fallback to 204
	if !c.isAborted {
		c.Writer.WriteHeader(http.StatusNoContent)
	}
}

func (rg *RouterGroup) addRoute(method string, comp string, handler HandlerFunc) {
	absolutePath := rg.prefix + comp

	handlers := make([]HandlerFunc, 0, len(rg.middlewares)+1)
	handlers = append(handlers, rg.middlewares...)
	handlers = append(handlers, handler)

	rg.engine.router.Handle(method, absolutePath, func(w http.ResponseWriter, r *http.Request, params httprouter.Params) {

		if len(handlers) == 1 {
			c := contextPool.Get().(*Context)

			c.Writer = w
			c.Request = r
			c.Params = params
			c.engine = rg.engine

			handlers[0](c)

			c.Reset()
			contextPool.Put(c)
			return
		}

		c := contextPool.Get().(*Context)
		c.Initialize(w, r, params, handlers, rg.engine)

		defer func() {
			c.Reset()
			contextPool.Put(c)
		}()

		c.Next()
	})
}

func (rg *RouterGroup) GET(path string, handler HandlerFunc) {
	rg.addRoute(http.MethodGet, path, handler)
}

func (rg *RouterGroup) POST(path string, handler HandlerFunc) {
	rg.addRoute(http.MethodPost, path, handler)
}

func (rg *RouterGroup) PUT(path string, handler HandlerFunc) {
	rg.addRoute(http.MethodPut, path, handler)
}

func (rg *RouterGroup) DELETE(path string, handler HandlerFunc) {
	rg.addRoute(http.MethodDelete, path, handler)
}

func (rg *RouterGroup) PATCH(path string, handler HandlerFunc) {
	rg.addRoute(http.MethodPatch, path, handler)
}

func (rg *RouterGroup) HEAD(path string, handler HandlerFunc) {
	rg.addRoute(http.MethodHead, path, handler)
}

// AllowWSOrigins whitelists the given origins for WebSocket upgrade requests.
// Call this before registering WS routes.
//
//	app.AllowWSOrigins([]string{"https://userapp.com", "https://admin.com"})
func (e *Engine) AllowWSOrigins(origins []string) {
	e.WSConfig.CheckOrigin = func(r *http.Request) bool {
		origin := r.Header.Get("Origin")
		if origin == "" {
			return true
		}
		for _, o := range origins {
			if o == "*" || o == origin {
				return true
			}
		}
		return false
	}
}

// SSE registers a Server-Sent Events handler at the given path.
// The response is kept open and events are pushed to the client until it
// disconnects or the stream is closed server-side (SSEContext.Close,
// Engine.CloseAllSSE, Engine.Shutdown). Group middlewares run before the
// stream is opened; an aborted middleware prevents any stream resource from
// being created.
func (rg *RouterGroup) SSE(relativePath string, handler SSEHandlerFunc) {
	rg.openSSE(relativePath, nil, handler)
}

// SSELimited registers an SSE handler guarded by a per-client-IP concurrency
// limiter. All streams sharing one egress IP draw from the same quota.
//
// Quota lifecycle:
//   - A slot is acquired only after every middleware passed and immediately
//     before the stream opens. If acquisition fails, a 429 is returned with no
//     stream created and no slot occupied.
//   - The slot is released exactly once, when the stream finishes — whether
//     that is a client disconnect, a normal handler return, a failed write,
//     SSEContext.Close, CloseAllSSE or Shutdown.
//   - Existing streams are never affected when a new request is rejected.
func (rg *RouterGroup) SSELimited(relativePath string, limiter *SSELimiter, handler SSEHandlerFunc) {
	rg.openSSE(relativePath, limiter, handler)
}

func (rg *RouterGroup) openSSE(relativePath string, limiter *SSELimiter, handler SSEHandlerFunc) {
	absolutePath := rg.prefix + relativePath

	// Snapshot group middlewares at registration time.
	middlewares := make([]HandlerFunc, len(rg.middlewares))
	copy(middlewares, rg.middlewares)

	rg.engine.router.GET(absolutePath, func(w http.ResponseWriter, r *http.Request, params httprouter.Params) {
		// Run group middlewares (auth, generic rate limiting, etc.) before
		// opening the stream.
		if len(middlewares) > 0 {
			c := &Context{
				Writer:   w,
				Request:  r,
				Params:   params,
				handlers: middlewares,
				index:    -1,
				engine:   rg.engine,
			}
			c.Next()
			if c.isAborted {
				return
			}
		}

		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming not supported", http.StatusInternalServerError)
			return
		}

		// Concurrency quota: decide before any stream resource exists.
		var clientIP string
		if limiter != nil {
			ipCtx := &Context{Request: r, engine: rg.engine}
			clientIP = ipCtx.ClientIP()
			if !limiter.tryAcquire(clientIP) {
				limiter.rejected.Add(1)
				rejectSSE(w)
				return
			}
			limiter.allowed.Add(1)
		}

		// From here on every exit path must release the slot exactly once.
		released := false
		release := func() {
			if limiter != nil && !released {
				released = true
				limiter.release(clientIP)
			}
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no") // disable nginx buffering
		w.WriteHeader(http.StatusOK)
		flusher.Flush() // headers reach the client immediately -> fast connect latency

		// Register the live stream. The registry's teardown path (registry
		// removal + quota release) runs from the single finish() call, so
		// quota is reclaimed even for handlers that ignore Done() and only
		// exit via a failed write or server-side termination.
		stream := rg.engine.sse.add(w, release)

		sc := &SSEContext{
			Writer:  w,
			flusher: flusher,
			Keys:    make(map[string]any),
			Params:  params,
			Request: r,
			stream:  stream,
		}

		// Client disconnect watcher: net/http cancels the request context when
		// the TCP connection goes away. finish() then stops writes (2s write
		// deadline) and reclaims the slot regardless of what the handler does.
		go func() {
			select {
			case <-r.Context().Done():
				stream.finish()
			case <-stream.done:
			}
		}()

		// Deferred teardown covers panicking handlers too: the slot and
		// registry entry are reclaimed before net/http's own recovery closes
		// the connection, so a panic can never leak quota.
		defer stream.finish()
		func() {
			defer func() {
				if rec := recover(); rec != nil {
					log.Printf(Red+"[Vodka Panic Recovery] SSE handler panic: %v\n"+Reset, rec)
				}
			}()
			handler(sc)
		}()

		// Normal handler return / panic-free completion.
		stream.finish()
	})
}

// WS registers a WebSocket handler at the given path.
// Group middlewares (auth, rate limiting, etc.) run during the HTTP upgrade phase.
// If any middleware aborts the request, the upgrade is cancelled.
func (rg *RouterGroup) WS(relativePath string, handler WSHandlerFunc) {
	absolutePath := rg.prefix + relativePath

	cfg := rg.engine.WSConfig
	upgrader := websocket.Upgrader{
		ReadBufferSize:   cfg.ReadBufferSize,
		WriteBufferSize:  cfg.WriteBufferSize,
		HandshakeTimeout: cfg.HandshakeTimeout,
		CheckOrigin:      cfg.CheckOrigin,
	}

	// Snapshot group middlewares at registration time.
	middlewares := make([]HandlerFunc, len(rg.middlewares))
	copy(middlewares, rg.middlewares)

	rg.engine.router.GET(absolutePath, func(w http.ResponseWriter, r *http.Request, params httprouter.Params) {
		// Run group middlewares in the HTTP phase so auth/rate-limit middleware works.
		if len(middlewares) > 0 {
			c := &Context{
				Writer:   w,
				Request:  r,
				Params:   params,
				handlers: middlewares,
				index:    -1,
				engine:   rg.engine,
			}
			c.Next()
			if c.isAborted {
				return
			}
		}

		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			log.Printf(Red+"WS upgrade failed: %v"+Reset, err)
			return
		}
		defer conn.Close()

		wc := &WSContext{
			Conn:    conn,
			Keys:    make(map[string]any),
			Params:  params,
			Request: r,
		}

		handler(wc)
	})
}

// Sets trusted Proxies
func (e *Engine) SetTrustedProxies(proxies []string) error {
	var trusted []*net.IPNet

	for _, proxy := range proxies {
		if !strings.Contains(proxy, "/") {
			proxy += "/32" // attaches 32 to leave 0 bits, meaning only this ip is trusted
		}

		_, cidr, err := net.ParseCIDR(proxy)
		if err != nil {
			return err
		}

		trusted = append(trusted, cidr)
	}

	e.trustedProxies = trusted
	return nil
}

// helper to check if proxy is trusted
func (e *Engine) isTrustedProxy(ip net.IP) bool {
	for _, trusted := range e.trustedProxies {
		if trusted.Contains(ip) {
			return true
		}
	}

	return false
}
