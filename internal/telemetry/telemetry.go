package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"google.golang.org/grpc/codes"
)

var categories = map[lane.Category]string{lane.Transfer: "transfer", lane.Timer: "timer", lane.Visibility: "visibility"}

// notFoundAnswers are the methods whose NotFound is an answer: no job yet, a
// deleted namespace, a run that is gone.
var notFoundAnswers = []string{"DescribeDLQJob", "GetNamespace", "RefreshWorkflowTasks"}

type outcome struct {
	action lane.ActionKind
	result lane.Result
}

type failure struct {
	method string
	code   codes.Code
}

type connection struct {
	serverVersion string
	untested      bool
}

type Telemetry struct {
	log     *slog.Logger
	mode    string
	version string

	mu            sync.Mutex
	serverVersion string
	probedAt      time.Time
	rows          map[string]int64
	ages          map[string]float64
	escalated     map[lane.EscalationReason]int64
	held          map[lane.HoldReason]bool
	actions       map[outcome]int
	failures      map[failure]int
	lastCode      map[string]codes.Code
	logged        map[string]bool
	jobs          map[string]lane.Progress
	connected     *connection
}

// New takes the configured mode, which info{mode} reports even while the
// version gate forces dry-run.
func New(log *slog.Logger, mode, version string) *Telemetry {
	return &Telemetry{
		log:      log,
		mode:     mode,
		version:  version,
		actions:  map[outcome]int{},
		failures: map[failure]int{},
		lastCode: map[string]codes.Code{},
		jobs:     map[string]lane.Progress{},
	}
}

// Publish keeps the last values when the report's probe failed, so a
// frontend outage does not read as an empty DLQ.
func (t *Telemetry) Publish(r lane.Report) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.serverVersion = r.ServerVersion
	if r.ProbedAt.IsZero() {
		return
	}
	t.probedAt = r.ProbedAt
	t.rows, t.ages = sizes(r)
	t.escalated, t.held = map[lane.EscalationReason]int64{}, map[lane.HoldReason]bool{}
	for _, e := range r.Plan.Escalations {
		t.escalated[e.Reason] += e.Rows
	}
	for _, h := range r.Plan.Holds {
		t.held[h.Reason] = true
	}
	if r.Result != "" {
		t.actions[outcome{r.Plan.Action.Kind, r.Result}]++
	}
	t.logChanges(r)
}

func sizes(r lane.Report) (map[string]int64, map[string]float64) {
	rows, ages := map[string]int64{}, map[string]float64{}
	for _, q := range r.Queues {
		rows[category(q)] += q.Count
		if q.InScope && q.Front != nil {
			ages[category(q)] = age(r.ProbedAt, *q.Front).Seconds()
		}
	}
	return rows, ages
}

// Progress takes our job's last DescribeDLQJob answer and logs a line when
// its rows or merged count change; an empty Progress drops the gauges to 0.
func (t *Telemetry) Progress(p lane.Progress) {
	c := categories[p.Category]
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.jobs[c] == p {
		return
	}
	t.jobs[c] = p
	if p.Rows > 0 {
		t.log.Info("job progress", "task_category", c, "merged", p.Merged, "rows", p.Rows)
	}
}

// AdminCall takes every admin call's code, OK included, so an error is logged
// once per change rather than once per call.
func (t *Telemetry) AdminCall(method string, code codes.Code) {
	if !slices.Contains(methods, method) {
		return
	}
	if code > codes.Unauthenticated {
		code = codes.Unknown
	}
	if code == codes.NotFound && slices.Contains(notFoundAnswers, method) {
		code = codes.OK
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if code == codes.OK {
		delete(t.lastCode, method)
		return
	}
	t.failures[failure{method, code}]++
	if t.lastCode[method] == code {
		return
	}
	t.lastCode[method] = code
	t.log.Warn("admin error", "method", method, "code", code.String())
}

// Connected logs the server's version when it is first known and each time it
// changes, and warns when the version gate holds every write: without it an
// untested server shows only as a hold once rows are parked.
func (t *Telemetry) Connected(r lane.Report) {
	c := connection{r.ServerVersion, r.Untested}
	if t.connected != nil && *t.connected == c {
		return
	}
	t.connected = &c
	t.log.Info("connected", "mode", t.mode, "version", t.version, "server_version", c.serverVersion)
	if c.untested {
		t.log.Warn("untested server version: nothing is merged or refreshed without --allow-untested-version", "server_version", c.serverVersion)
	}
}

// Summarize logs one line per queue, so a first look says what is there while
// every queue is held for the quiet window, and says so when no row is parked.
func (t *Telemetry) Summarize(r lane.Report) {
	var rows int64
	for _, q := range r.Queues {
		attrs := []any{"queue", q.Name, "task_category", category(q), "in_scope", q.InScope, "rows", q.Count}
		if q.Front != nil {
			attrs = append(attrs, "age", duration(age(r.ProbedAt, *q.Front)))
		}
		t.log.Info("queue", attrs...)
		rows += q.Count
	}
	if rows == 0 {
		t.log.Info("the DLQ is empty")
	}
}

func (t *Telemetry) DrainPlan(p lane.DrainPlan) {
	c := categories[p.Category]
	t.log.Info("drain plan", "task_category", c, "min_id", p.Min, "through", p.Through, "jobs", p.Jobs, "cleanup_jobs", p.CleanupJobs, "age", duration(p.Age))
	for _, typ := range slices.Sorted(maps.Keys(p.Types)) {
		t.log.Info("drain rows", "task_category", c, "task_type", string(typ), "rows", p.Types[typ])
	}
	for _, r := range p.Odd {
		t.log.Warn("odd row", "task_category", c, "message_id", r.ID, "task_type", string(r.Type))
	}
}

// DrainJob logs every outcome, a repeated one too: unlike Publish, it keeps
// no memory of the last line.
func (t *Telemetry) DrainJob(a lane.Action, r lane.Result) {
	l := t.actionLine(a, r)
	t.log.Log(context.Background(), l.level, l.msg, l.attrs...)
}

func (t *Telemetry) DrainWait(c lane.Category, next time.Duration) {
	t.log.Info("waiting", "task_category", categories[c], "next_check", duration(next))
}

func (t *Telemetry) DrainEnd(r lane.DrainReport) {
	level := slog.LevelWarn
	if r.Reason == lane.DrainThrough {
		level = slog.LevelInfo
	}
	attrs := []any{"task_category", categories[r.Category], "min_id", r.Min, "through", r.Through, "jobs", r.Jobs, "reason", string(r.Reason)}
	if r.Odd != nil {
		attrs = append(attrs, "message_id", r.Odd.ID, "task_type", string(r.Odd.Type))
	}
	t.log.Log(context.Background(), level, "drain end", attrs...)
}

// line keeps age out of attrs: an escalation's front ages every tick, and
// that alone is not a change.
type line struct {
	level slog.Level
	msg   string
	attrs []any
	age   string
}

func (l line) key() string {
	return fmt.Sprint(l.msg, l.attrs)
}

func (t *Telemetry) logChanges(r lane.Report) {
	logged := map[string]bool{}
	for _, l := range t.lines(r) {
		k := l.key()
		logged[k] = true
		if t.logged[k] {
			continue
		}
		attrs := l.attrs
		if l.age != "" {
			attrs = append(attrs, "age", l.age)
		}
		t.log.Log(context.Background(), l.level, l.msg, attrs...)
	}
	t.logged = logged
}

func (t *Telemetry) lines(r lane.Report) []line {
	queues := map[string]lane.Queue{}
	for _, q := range r.Queues {
		queues[q.Name] = q
	}
	var ls []line
	if a := r.Plan.Action; a.Kind == lane.Merge || a.Kind == lane.Refresh {
		ls = append(ls, t.actionLine(a, r.Result))
	}
	for _, e := range r.Plan.Escalations {
		ls = append(ls, escalationLine(e, queues[e.Queue], r.ProbedAt))
	}
	for _, h := range r.Plan.Holds {
		ls = append(ls, line{level: slog.LevelInfo, msg: "hold", attrs: []any{"task_category", category(queues[h.Queue]), "reason", string(h.Reason)}})
	}
	return ls
}

func (t *Telemetry) actionLine(a lane.Action, result lane.Result) line {
	l := line{level: slog.LevelInfo, msg: "plan", attrs: []any{"mode", t.mode, "action", string(a.Kind), "task_category", categories[a.Category]}}
	if a.Kind == lane.Merge {
		l.attrs = append(l.attrs, "min_id", a.Min, "max_id", a.Max, "rows", a.Rows)
	}
	if result != "" {
		l.msg, l.attrs = "action", append(l.attrs, "result", string(result))
	}
	return l
}

func escalationLine(e lane.Escalation, q lane.Queue, at time.Time) line {
	l := line{level: slog.LevelWarn, msg: "escalation", attrs: []any{"task_category", category(q), "reason", string(e.Reason), "rows", e.Rows}}
	if q.Front != nil {
		l.attrs = append(l.attrs, "front_id", q.Front.ID)
		l.age = duration(age(at, *q.Front))
	}
	return l
}

func category(q lane.Queue) string {
	if !q.InScope {
		return "other"
	}
	return categories[q.Category]
}

func age(at time.Time, front lane.Row) time.Duration {
	return max(0, at.Sub(front.VisibilityTime))
}

func duration(d time.Duration) string {
	return d.Round(time.Second).String()
}
