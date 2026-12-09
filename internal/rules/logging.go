package rules

import "github.com/ilyxenc/rattle/internal/logger"

// reportReloadError records a failed background reload in the application log.
// The failure remains observable through Store.Health regardless of logging.
func reportReloadError(err error) {
	if logger.Log != nil {
		logger.Log.Warnw("rule reload failed; serving previous snapshot",
			"error", err)
	}
}
