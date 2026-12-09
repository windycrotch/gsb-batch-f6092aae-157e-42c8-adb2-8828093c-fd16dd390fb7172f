package api

import (
	"blaze/db"
	"blaze/internal/api/domain"
	"blaze/internal/api/routers"
	"blaze/internal/api/services"
	"blaze/pkg/httpx"
	"blaze/pkg/storage"
	"blaze/pkg/util"
	"database/sql"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	_ "github.com/mattn/go-sqlite3"
	"github.com/rs/zerolog/log"
)

// InitService builds the fully wired HTTP handler. The database handle is
// owned by the process for the lifetime of the server; tests that need to
// release the SQLite file (for example to reopen it) can use
// InitServiceWithDB.
func InitService() http.Handler {
	handler, _ := InitServiceWithDB()
	return handler
}

// InitServiceWithDB builds the HTTP handler and returns the underlying
// database handle so callers can close it during graceful shutdown or test
// cleanup.
func InitServiceWithDB() (http.Handler, *sql.DB) {
	util.InitLogger()
	env := InitEnv()
	router := chi.NewRouter()

	router.Use(cors.New(httpx.DefaultCorsOptions).Handler)
	router.Use(middleware.Timeout(20 * time.Second))
	router.Use(middleware.Recoverer)
	router.Use(httpx.LoggerMiddleware)
	router.NotFound(httpx.NotFoundHandler)

	dbClient, err := sql.Open("sqlite3", SQLiteDSN(env.DatabaseUrl))
	if err != nil {
		log.Fatal().Err(err).Msg("could not connect to database")
	}

	// Keep a small warm pool; every storage operation releases its rows and
	// connections (the batch path pins one connection and always commits
	// or rolls back), so pool size stays bounded and memory does not grow
	// with request count.
	dbClient.SetMaxIdleConns(8)

	db.RunMigrations(dbClient)

	todoDb := storage.NewTodoStorage(dbClient)

	todoService := services.NewTodoService(todoDb)

	routers.MountTodoRoutes(router, serviceErrorMap, todoService)
	routers.MountTodoBatchRoutes(router, serviceErrorMap, todoService)

	return router, dbClient
}

var serviceErrorMap = map[error]httpx.ApiError{
	httpx.ErrInvalidBody:   httpx.ErrBadRequest,
	domain.ErrTodoNotFound: httpx.ErrNotFound,
	domain.ErrInvalidBatch: httpx.ErrBadRequest,
}
