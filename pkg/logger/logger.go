// Package logger provides a thin structured-logging wrapper around the
// standard library's log/slog package (Go 1.21+).
package logger

import (
	"log/slog"
	"os"
)

// Logger is a named, structured logger.
type Logger struct {
	inner *slog.Logger
}

// New returns a Logger that prefixes every line with the given name.
// Output goes to stderr in JSON format so it plays nicely with log aggregators.
func New(name string) *Logger {
	handler := slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelDebug,
	})
	inner := slog.New(handler).With("component", name)
	return &Logger{inner: inner}
}

// Debug logs at DEBUG level.
func (l *Logger) Debug(msg string, args ...any) { l.inner.Debug(msg, args...) }

// Info logs at INFO level.
func (l *Logger) Info(msg string, args ...any) { l.inner.Info(msg, args...) }

// Warn logs at WARN level.
func (l *Logger) Warn(msg string, args ...any) { l.inner.Warn(msg, args...) }

// Error logs at ERROR level.
func (l *Logger) Error(msg string, args ...any) { l.inner.Error(msg, args...) }

// Fatal logs at ERROR level and then calls os.Exit(1).
func (l *Logger) Fatal(msg string, args ...any) {
	l.inner.Error(msg, args...)
	os.Exit(1)
}
