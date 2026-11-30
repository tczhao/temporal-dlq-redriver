package lane

import (
	"context"
	"time"
)

type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration)
}

type Options struct {
	Cluster   string
	VersionOK bool
	Config    Config
	Clock     Clock
}

type Result string

const (
	ResultOK        Result = "ok"
	ResultFailed    Result = "failed"
	ResultCancelled Result = "cancelled"
	ResultGone      Result = "gone"
)

// Report is one tick for telemetry: Plan is the last Decide of the tick, and
// Result is empty unless an action ran to an outcome.
type Report struct {
	Plan   Plan
	Result Result
}

type Lane struct {
	r Reader
	w Writer
	o Options
}

// New starts a lane. A nil Writer is dry-run: the lane decides and reports
// but never acts.
func New(r Reader, w Writer, o Options) *Lane {
	return &Lane{r: r, w: w, o: o}
}

func (l *Lane) Tick(ctx context.Context) Report {
	return Report{}
}

// QueueName is the server's name for a queue whose source and target are both
// cluster (common/persistence/history_task_queue_manager.go:228-248).
func QueueName(c Category, cluster string) string {
	return ""
}
