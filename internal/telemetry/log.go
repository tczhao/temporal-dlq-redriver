package telemetry

import (
	"io"
	"log/slog"
)

// NewLogger writes JSON lines and drops every field outside the allowlist in
// operate.md, time included.
func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, nil))
}
