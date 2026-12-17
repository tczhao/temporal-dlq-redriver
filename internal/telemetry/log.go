package telemetry

import (
	"io"
	"log/slog"
)

var allowed = map[string]bool{
	"time": true, "level": true, "msg": true,
	"task_category": true, "task_type": true, "min_id": true, "max_id": true, "front_id": true, "message_id": true,
	"rows": true, "age": true, "method": true, "code": true, "action": true, "result": true, "reason": true, "mode": true,
	"queue": true, "in_scope": true,
	"through": true, "jobs": true, "cleanup_jobs": true, "next_check": true, "merged": true,
	"version": true, "server_version": true,
}

func NewLogger(w io.Writer) *slog.Logger {
	return slog.New(slog.NewJSONHandler(w, &slog.HandlerOptions{ReplaceAttr: keep}))
}

func keep(groups []string, a slog.Attr) slog.Attr {
	if len(groups) > 0 || !allowed[a.Key] {
		return slog.Attr{}
	}
	return a
}
