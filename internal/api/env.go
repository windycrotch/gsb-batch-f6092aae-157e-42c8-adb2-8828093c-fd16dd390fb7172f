package api

import (
	"strings"

	"blaze/pkg/util"
)

type EnvConfig struct {
	Environment string
	DatabaseUrl string
}

func InitEnv() EnvConfig {
	return EnvConfig{
		Environment: util.GetEnvOrDefault("ENVIRONMENT", "dev"),
		DatabaseUrl: util.GetEnvOrDefault("DATABASE_URL", "db.sqlite3"),
	}
}

// SQLiteDSN returns the configured database URL augmented with the pragmas
// the service relies on for safe concurrent writes: a busy timeout so
// cross-connection writers wait instead of failing immediately, and
// _txlock=immediate so database/sql transactions acquire the SQLite write
// lock at BEGIN (the batch storage also issues BEGIN IMMEDIATE explicitly
// on a pinned connection).
func SQLiteDSN(raw string) string {
	params := "_busy_timeout=5000&_txlock=immediate"
	if raw == "" {
		return params
	}
	if strings.Contains(raw, "?") {
		return raw + "&" + params
	}
	return raw + "?" + params
}
