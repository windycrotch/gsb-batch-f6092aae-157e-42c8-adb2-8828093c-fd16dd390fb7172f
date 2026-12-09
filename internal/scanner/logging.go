package scanner

import "github.com/ilyxenc/rattle/internal/logger"

// Thin nil-safe wrappers around the global logger. Unit tests exercise the
// scanner without running logger.Init, so logger.Log may be nil; in production
// it is always initialised before the scanner starts.

func warn(msg string, keysAndValues ...any) {
	if logger.Log != nil {
		logger.Log.Warnw(msg, keysAndValues...)
	}
}

func info(msg string, keysAndValues ...any) {
	if logger.Log != nil {
		logger.Log.Infow(msg, keysAndValues...)
	}
}

func infof(format string, args ...any) {
	if logger.Log != nil {
		logger.Log.Infof(format, args...)
	}
}

func errlog(msg string, keysAndValues ...any) {
	if logger.Log != nil {
		logger.Log.Errorw(msg, keysAndValues...)
	}
}

func errf(format string, args ...any) {
	if logger.Log != nil {
		logger.Log.Errorf(format, args...)
	}
}
