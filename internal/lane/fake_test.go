package lane_test

import (
	"context"
	"slices"
	"strconv"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const clusterName = "active"

// clock only moves when the lane sleeps. Once it reaches stopAt it calls stop,
// standing in for a SIGTERM.
type clock struct {
	t      time.Time
	stopAt time.Time
	stop   func()
}

func (c *clock) Now() time.Time { return c.t }

func (c *clock) Sleep(_ context.Context, d time.Duration) {
	c.t = c.t.Add(d)
	if c.stop != nil && !c.t.Before(c.stopAt) {
		c.stop()
	}
}

type call struct {
	method   string
	write    bool
	at       time.Time
	category lane.Category
	cluster  string
	queue    string
	pageSize int
	token    string
	max      int64
	run      lane.RunKey
}

type dlq struct {
	category lane.Category
	last     int64
	rows     []lane.Row
}

// jobPlan scripts a job that MergeDLQTasks starts.
type jobPlan struct {
	runs      time.Duration                // ends this long after its start; never when 0
	fails     bool                         // ends FAILED rather than COMPLETED
	describes func(age time.Duration) bool // whether DescribeDLQJob answers at this job age; always when nil
	badAfter  time.Duration                // DeepHealthCheck is NOT_SERVING while the job runs past this age; never when 0
	reached   int64                        // the last row ID it merges when it doesn't complete
}

type job struct {
	jobPlan
	queue     *dlq
	max       int64
	rows      int64
	start     time.Time
	cancelled bool
}

func (j *job) state(t time.Time) lane.JobState {
	switch {
	case j.cancelled:
		return lane.JobFailed
	case j.runs == 0 || t.Sub(j.start) < j.runs:
		return lane.JobRunning
	case j.fails:
		return lane.JobFailed
	}
	return lane.JobCompleted
}

// merged is the rows the server reports done: all of them once the job
// completed, else in proportion to its age.
func (j *job) merged(t time.Time) int64 {
	switch {
	case j.state(t) == lane.JobCompleted:
		return j.rows
	case j.runs == 0:
		return 0
	}
	return min(j.rows, j.rows*int64(t.Sub(j.start))/int64(j.runs))
}

// fake is one cluster's DLQ behind the lane's Reader and Writer. A job deletes
// the rows it merged. Rows come back without a namespace answer, as admin
// returns them.
type fake struct {
	clock    *clock
	version  string // DescribeCluster's server_version
	queues   []*dlq
	listed   []lane.Queue // listed first, as they are: out-of-scope queues
	gone     map[string]bool
	readErr  map[lane.Category]error
	rangeErr map[lane.Category]error // fails only reads of more than one row
	errs     map[string]error
	delay    map[string]time.Duration
	down     map[lane.HoldReason]bool // guards that read bad: history, matching or worker
	latest   *lane.Job                // the pre-check's answer, in place of our last job
	jobs     []jobPlan                // the next jobs' scripts; then jobs that end ok in 12 s
	job      *job
	calls    []call
}

func newFake(queues ...*dlq) *fake {
	return &fake{
		clock:    &clock{t: now},
		version:  "1.30.8",
		queues:   queues,
		gone:     map[string]bool{},
		readErr:  map[lane.Category]error{},
		rangeErr: map[lane.Category]error{},
		errs:     map[string]error{},
		delay:    map[string]time.Duration{},
		down:     map[lane.HoldReason]bool{},
	}
}

func queued(c lane.Category, rs []lane.Row) *dlq {
	return &dlq{category: c, last: rs[len(rs)-1].ID, rows: rs}
}

func (f *fake) park(c lane.Category, r lane.Row) {
	q := f.queue(c)
	q.rows = append(q.rows, r)
	q.last = r.ID
}

func (f *fake) queue(c lane.Category) *dlq {
	return f.queues[slices.IndexFunc(f.queues, func(q *dlq) bool { return q.category == c })]
}

func (f *fake) record(c call) error {
	f.clock.t = f.clock.t.Add(f.delay[c.method])
	c.at = f.clock.t
	f.calls = append(f.calls, c)
	if j := f.job; j != nil {
		done := j.reached
		if j.state(f.clock.t) == lane.JobCompleted {
			done = j.max
		}
		j.queue.rows = slices.DeleteFunc(j.queue.rows, func(r lane.Row) bool { return r.ID <= done })
	}
	return f.errs[c.method]
}

func (f *fake) write(c call) error {
	c.write = true
	return f.record(c)
}

func (f *fake) seen(method string) []call {
	var cs []call
	for _, c := range f.calls {
		if c.method == method {
			cs = append(cs, c)
		}
	}
	return cs
}

func (f *fake) methods() []string {
	var ms []string
	for _, c := range f.calls {
		ms = append(ms, c.method)
	}
	return ms
}

func (f *fake) writes() []string {
	var ms []string
	for _, c := range f.calls {
		if c.write {
			ms = append(ms, c.method)
		}
	}
	return ms
}

func (f *fake) ListQueues(_ context.Context, pageSize int, token []byte) ([]lane.Queue, []byte, error) {
	if err := f.record(call{method: "ListQueues", pageSize: pageSize, token: string(token)}); err != nil {
		return nil, nil, err
	}
	qs := slices.Clone(f.listed)
	for _, q := range f.queues {
		lo := q.last + 1
		if len(q.rows) > 0 {
			lo = q.rows[0].ID
		}
		qs = append(qs, lane.Queue{Name: lane.QueueName(q.category, clusterName), Min: lo, Last: q.last, Count: q.last - lo + 1})
	}
	return qs, nil, nil
}

func (f *fake) GetDLQTasks(_ context.Context, c lane.Category, cluster string, pageSize int, token []byte) ([]lane.Row, []byte, error) {
	_ = f.record(call{method: "GetDLQTasks", category: c, cluster: cluster, pageSize: pageSize, token: string(token)})
	if err := f.readErr[c]; err != nil {
		return nil, nil, err
	}
	if err := f.rangeErr[c]; err != nil && pageSize > 1 {
		return nil, nil, err
	}
	rows := f.queue(c).rows
	from, _ := strconv.Atoi(string(token))
	to := min(from+pageSize, len(rows))
	page := slices.Clone(rows[from:to])
	for i := range page {
		page[i].NamespaceFound = false
	}
	var next []byte
	if to < len(rows) {
		next = []byte(strconv.Itoa(to))
	}
	return page, next, nil
}

func (f *fake) GetNamespace(_ context.Context, id string) (bool, error) {
	if err := f.record(call{method: "GetNamespace"}); err != nil {
		return false, err
	}
	return !f.gone[id], nil
}

func (f *fake) DeepHealthCheck(context.Context) (bool, error) {
	if err := f.record(call{method: "DeepHealthCheck"}); err != nil {
		return false, err
	}
	j := f.job
	bad := j != nil && j.badAfter > 0 && j.state(f.clock.t) == lane.JobRunning && f.clock.t.Sub(j.start) >= j.badAfter
	return !bad && !f.down[lane.HoldHistory], nil
}

func (f *fake) DescribeCluster(context.Context) (lane.Cluster, error) {
	if err := f.record(call{method: "DescribeCluster"}); err != nil {
		return lane.Cluster{}, err
	}
	return lane.Cluster{Name: clusterName, ServerVersion: f.version, MatchingMembers: f.members(lane.HoldMatching), WorkerMembers: f.members(lane.HoldWorker)}, nil
}

func (f *fake) members(guard lane.HoldReason) int {
	if f.down[guard] {
		return 0
	}
	return 1
}

func (f *fake) DescribeLatestJob(_ context.Context, queue string) (lane.Job, error) {
	if err := f.write(call{method: "DescribeLatestJob", queue: queue}); err != nil {
		return lane.Job{}, err
	}
	switch {
	case f.latest != nil:
		return *f.latest, nil
	case f.job == nil:
		return lane.Job{}, status.Error(codes.NotFound, "")
	}
	return lane.Job{State: f.job.state(f.clock.t), StartTime: f.job.start}, nil
}

func (f *fake) MergeDLQTasks(_ context.Context, c lane.Category, cluster string, maxID int64) ([]byte, error) {
	if err := f.write(call{method: "MergeDLQTasks", category: c, cluster: cluster, max: maxID}); err != nil {
		return nil, err
	}
	plan := jobPlan{runs: 12 * time.Second}
	if len(f.jobs) > 0 {
		plan, f.jobs = f.jobs[0], f.jobs[1:]
	}
	q := f.queue(c)
	n := int64(len(slices.DeleteFunc(slices.Clone(q.rows), func(r lane.Row) bool { return r.ID > maxID })))
	f.job = &job{jobPlan: plan, queue: q, max: maxID, rows: n, start: f.clock.t}
	return []byte("job"), nil
}

func (f *fake) DescribeDLQJob(_ context.Context, token []byte) (lane.Job, error) {
	if err := f.write(call{method: "DescribeDLQJob", token: string(token)}); err != nil {
		return lane.Job{}, err
	}
	j := f.job
	if j.describes != nil && !j.describes(f.clock.t.Sub(j.start)) {
		return lane.Job{}, status.Error(codes.Unavailable, "")
	}
	return lane.Job{State: j.state(f.clock.t), StartTime: j.start, Merged: j.merged(f.clock.t)}, nil
}

func (f *fake) CancelDLQJob(_ context.Context, token []byte, _ string) (bool, error) {
	if err := f.write(call{method: "CancelDLQJob", token: string(token)}); err != nil {
		return false, err
	}
	if f.job.state(f.clock.t) != lane.JobRunning {
		return false, nil
	}
	f.job.cancelled = true
	return true, nil
}

func (f *fake) RefreshWorkflowTasks(_ context.Context, run lane.RunKey) error {
	return f.write(call{method: "RefreshWorkflowTasks", run: run})
}
