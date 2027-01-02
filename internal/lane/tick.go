package lane

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
)

const pageSize = 100

// testedMinors are the server minors the e2e matrix runs; release.yml reads
// this line for the release notes.
var testedMinors = []string{"1.30", "1.31", "1.32", "1.33"}

type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration)
}

// Options carries the server_version DescribeCluster gave at start; the lane
// judges the version gate again on every DescribeCluster it makes.
type Options struct {
	Cluster       string
	ServerVersion string
	AllowUntested bool
	Config        Config
	Clock         Clock
	Progress      func(Progress)
}

// Progress is our merge job as its last DescribeDLQJob answered: the rows
// planned and the rows the server has merged so far. Rows is 0 once no job
// runs.
type Progress struct {
	Category Category
	Rows     int
	Merged   int64
}

type Result string

const (
	ResultOK        Result = "ok"
	ResultFailed    Result = "failed"
	ResultCancelled Result = "cancelled"
	ResultGone      Result = "gone"
)

// Report is one tick for telemetry: Plan is the last Decide of the tick, and
// Result is empty unless an action ran to an outcome. ProbedAt is when
// ListQueues answered; when it failed, ProbedAt is zero and only
// ServerVersion and Untested are set. Untested says the version gate holds
// every write.
type Report struct {
	Plan          Plan
	Result        Result
	ProbedAt      time.Time
	Queues        []Queue
	ServerVersion string
	Untested      bool
}

type Lane struct {
	r       Reader
	w       Writer
	o       Options
	started time.Time
	watched time.Time
	version string
	queues  []Queue
	guards  Guards
	repeat  map[RunKey]RepeatEntry
	denied  time.Time
	found   map[string]bool
	// drain is the one category a drain works on, 0 for the lane.
	drain   Category
	through int64
}

// New starts a lane. A nil Writer is dry-run: the lane decides and reports
// but never acts.
func New(r Reader, w Writer, o Options) *Lane {
	return &Lane{
		r:       r,
		w:       w,
		o:       o,
		started: o.Clock.Now(),
		version: o.ServerVersion,
		repeat:  map[RunKey]RepeatEntry{},
		found:   map[string]bool{},
	}
}

func (l *Lane) Tick(ctx context.Context) Report {
	now := l.now()
	l.found = map[string]bool{}
	maps.DeleteFunc(l.repeat, func(_ RunKey, e RepeatEntry) bool { return now.Sub(e.At) >= l.o.Config.RepeatWindow })
	listed, ok := l.list(ctx)
	if !ok {
		return Report{ServerVersion: l.version, Untested: !l.versionOK()}
	}
	probed := l.now()
	l.reconcile(listed)
	for i := range l.queues {
		l.reread(ctx, &l.queues[i])
	}
	plan := Decide(l.input())
	if unblocked(l.queues, plan) {
		if l.watched.IsZero() {
			l.watched = now
		}
		l.readGuards(ctx)
		plan = Decide(l.input())
	} else {
		l.watched = time.Time{}
	}
	for range l.queues {
		if plan.Action.Kind != Candidate {
			break
		}
		l.readRange(ctx, l.queue(plan.Action.Category), l.o.Config.JobRows)
		plan = Decide(l.input())
	}
	result := l.act(ctx, l.input(), plan.Action)
	return Report{Plan: plan, Result: result, ProbedAt: probed, Queues: l.queues, ServerVersion: l.version, Untested: !l.versionOK()}
}

func (l *Lane) now() time.Time {
	return l.o.Clock.Now()
}

func (l *Lane) input() Input {
	return Input{
		Now:        l.now(),
		Started:    l.started,
		Watched:    l.watched,
		Queues:     l.queues,
		Repeat:     l.repeat,
		Guards:     l.guards,
		VersionOK:  l.versionOK(),
		LastDenied: l.denied,
		Drain:      l.drain != 0,
		Through:    l.through,
		Config:     l.o.Config,
	}
}

func (l *Lane) versionOK() bool {
	return supported(l.version) || l.o.AllowUntested
}

func supported(serverVersion string) bool {
	return slices.ContainsFunc(testedMinors, func(minor string) bool { return strings.HasPrefix(serverVersion, minor+".") })
}

func (l *Lane) queue(c Category) *Queue {
	return &l.queues[slices.IndexFunc(l.queues, func(q Queue) bool { return q.InScope && q.Category == c })]
}

func (l *Lane) list(ctx context.Context) ([]Queue, bool) {
	var all []Queue
	var token []byte
	for {
		start := l.now()
		qs, next, err := l.r.ListQueues(ctx, pageSize, token)
		l.observe(start, err)
		if err != nil {
			return nil, false
		}
		all = append(all, qs...)
		if len(qs) < pageSize || len(next) == 0 {
			return all, true
		}
		token = next
	}
}

func (l *Lane) reconcile(listed []Queue) {
	now := l.now()
	prev := map[string]Queue{}
	for _, q := range l.queues {
		prev[q.Name] = q
	}
	l.queues = make([]Queue, 0, len(listed))
	for _, q := range listed {
		q.Category, q.InScope = l.scope(q.Name)
		if l.drain != 0 && q.Category != l.drain {
			continue
		}
		q.LastMovedAt = now
		if p, seen := prev[q.Name]; seen {
			q = carry(q, p)
			l.settle(&q)
		}
		l.queues = append(l.queues, q)
	}
}

func carry(q, p Queue) Queue {
	q.Failures, q.FailedMax, q.NotBefore, q.PaceUntil = p.Failures, p.FailedMax, p.NotBefore, p.PaceUntil
	q.unfinished = p.unfinished
	if q.Last == p.Last {
		q.LastMovedAt = p.LastMovedAt
	}
	if q.Min == p.Min {
		q.Front, q.ReadFailures, q.rangeFailed = p.Front, p.ReadFailures, p.rangeFailed
	}
	if q.Min > q.FailedMax {
		q.Failures = 0
	}
	return q
}

func (l *Lane) scope(name string) (Category, bool) {
	for _, c := range []Category{Transfer, Timer, Visibility} {
		if name == QueueName(c, l.o.Cluster) {
			return c, true
		}
	}
	return 0, false
}

// QueueName is the server's name for a queue whose source and target are both
// cluster (common/persistence/history_task_queue_manager.go:228-248).
func QueueName(c Category, cluster string) string {
	sum := sha256.Sum256([]byte(cluster))
	h := sha256.New()
	h.Write(sum[:])
	h.Write(sum[:])
	return fmt.Sprintf("%d_%s_%s_%s", c, cluster, cluster, base64.StdEncoding.EncodeToString(h.Sum(nil))[:8])
}

func (l *Lane) reread(ctx context.Context, q *Queue) {
	switch {
	case !q.InScope || q.Count == 0:
	case q.rangeFailed:
		l.readRange(ctx, q, l.o.Config.JobRows)
	case q.Front == nil || q.ReadFailures > 0:
		l.readFront(ctx, q)
	}
}

func (l *Lane) readFront(ctx context.Context, q *Queue) {
	q.Front = nil
	rows, _, ok := l.page(ctx, q, 1, nil)
	if !ok || len(rows) == 0 || !l.lookup(ctx, &rows[0]) {
		failed(q, false)
		return
	}
	q.Front, q.ReadFailures = &rows[0], 0
}

func (l *Lane) readRange(ctx context.Context, q *Queue, limit int) {
	var rows []Row
	var token []byte
	for len(rows) < limit {
		page, next, ok := l.page(ctx, q, pageSize, token)
		if !ok {
			failed(q, true)
			return
		}
		rows = append(rows, page...)
		if len(next) == 0 || len(page) == 0 {
			break
		}
		token = next
	}
	rows = slices.DeleteFunc(rows[:min(len(rows), limit)], func(r Row) bool { return r.ID > q.Last })
	if len(rows) == 0 {
		failed(q, true)
		return
	}
	for i := range rows {
		if !l.lookup(ctx, &rows[i]) {
			failed(q, true)
			return
		}
	}
	q.Range, q.ReadFailures, q.rangeFailed = rows, 0, false
}

func failed(q *Queue, rangeRead bool) {
	q.ReadFailures++
	q.rangeFailed = rangeRead
}

// page counts a slow GetDLQTasks toward the slow-read hold but not a failed
// one: that holds only its queue.
func (l *Lane) page(ctx context.Context, q *Queue, size int, token []byte) ([]Row, []byte, bool) {
	start := l.now()
	rows, next, err := l.r.GetDLQTasks(ctx, q.Category, l.o.Cluster, size, token)
	l.observe(start, nil)
	return rows, next, err == nil
}

// lookup, like page, counts a slow GetNamespace toward the slow-read hold but
// not a failed one: the caller counts that as a failed read of the row's queue.
func (l *Lane) lookup(ctx context.Context, r *Row) bool {
	if !r.Decodable {
		return true
	}
	id := r.Run.NamespaceID
	found, ok := l.found[id]
	if !ok {
		start := l.now()
		var err error
		found, err = l.r.GetNamespace(ctx, id)
		l.observe(start, nil)
		if err != nil {
			return false
		}
		l.found[id] = found
	}
	r.NamespaceFound = found
	return true
}

func (l *Lane) observe(start time.Time, err error) {
	if now := l.now(); err != nil || now.Sub(start) > l.o.Config.SlowRead {
		l.guards.LastSlowRead = now
	}
}

// unblocked says a queue has rows no escalation covers: its front is fresh or
// exempt, or its last read failed.
func unblocked(qs []Queue, p Plan) bool {
	return slices.ContainsFunc(qs, func(q Queue) bool {
		return q.Count > 0 && !slices.ContainsFunc(p.Escalations, func(e Escalation) bool { return e.Queue == q.Name })
	})
}

func (l *Lane) readGuards(ctx context.Context) {
	start := l.now()
	serving, err := l.r.DeepHealthCheck(ctx)
	l.observe(start, err)
	l.guards.History = reading(l.guards.History, err == nil && serving, l.now())

	start = l.now()
	c, err := l.r.DescribeCluster(ctx)
	l.observe(start, err)
	if err == nil {
		l.version = c.ServerVersion
	}
	l.guards.Matching = reading(l.guards.Matching, err == nil && c.MatchingMembers > 0, l.now())
	l.guards.Worker = reading(l.guards.Worker, err == nil && c.WorkerMembers > 0, l.now())
}

func reading(g Guard, ok bool, at time.Time) Guard {
	g.OK, g.ReadAt = ok, at
	if !ok {
		g.LastBad = at
	}
	return g
}
