package server

import (
	"context"
	"net/http"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/filesystem"
	"github.com/rs/zerolog/log"
	"github.com/tuxdotrs/trok/internal/web"
)

type TrokWeb struct {
	app  *fiber.App
	addr string
}

func NewTrokWeb(addr string) *TrokWeb {
	return &TrokWeb{
		app:  fiber.New(),
		addr: addr,
	}
}

func (t *TrokWeb) Start() {
	t.app.Use("/", filesystem.New(filesystem.Config{
		Root:       http.FS(web.EmbedDirStatic),
		PathPrefix: "dist",
		Browse:     true,
	}))

	t.app.Use("/assets", filesystem.New(filesystem.Config{
		Root:       http.FS(web.EmbedDirStatic),
		PathPrefix: "dist/assets",
		Browse:     true,
	}))

	// The web UI is auxiliary to the tunnel data plane. A bind failure (for
	// example the port is already taken by a leftover process) must not crash
	// the whole server; the tunnel listeners remain fully functional.
	if err := t.app.Listen(t.addr); err != nil {
		log.Error().Err(err).Str("addr", t.addr).Msg("unable to start trok web UI (tunnel server unaffected)")
	}
}

func (t *TrokWeb) Stop() {
	if t.app == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	if err := t.app.ShutdownWithContext(ctx); err != nil {
		log.Debug().Err(err).Msg("web server shutdown returned error")
	}
}
