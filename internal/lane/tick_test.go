package lane_test

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var (
	transferQ = lane.QueueName(lane.Transfer, clusterName)
	timerQ    = lane.QueueName(lane.Timer, clusterName)

	config = lane.Config{
		Tick:         30 * time.Second,
		Cutoff:       6 * time.Hour,
		Quiet:        10 * time.Minute,
		JobRows:      500,
		CleanupRows:  100,
		RepeatWindow: 24 * time.Hour,
		SlowRead:     time.Second,
		Poll:         5 * time.Second,
		JobDeadline:  5 * time.Minute,
		CleanupPause: 5 * time.Minute,
	}
)

func options(f *fake) lane.Options {
	return lane.Options{Cluster: clusterName, ServerVersion: "1.30.8", Config: config, Clock: f.clock}
}

func auto(f *fake) *lane.Lane { return lane.New(f, f, options(f)) }

func dryRun(f *fake) *lane.Lane { return lane.New(f, nil, options(f)) }

// tick moves the clock on by d, forgets earlier calls and runs one tick.
func tick(t *testing.T, l *lane.Lane, f *fake, d time.Duration) lane.Report {
	t.Helper()
	f.clock.t = f.clock.t.Add(d)
	f.calls = nil
	return l.Tick(t.Context())
}

// afterQuiet ticks at start and again a full quiet window later, the first
// tick that may act, and returns that tick's report.
func afterQuiet(t *testing.T, l *lane.Lane, f *fake) lane.Report {
	t.Helper()
	tick(t, l, f, 0)
	return tick(t, l, f, 10*time.Minute)
}

// reparked brings a lane to a tick that refreshes runA: a merge covered its
// row and ended ok, then runA parked again in transfer a quiet window ago.
func reparked(t *testing.T) (*lane.Lane, *fake) {
	t.Helper()
	f := newFake(queued(lane.Transfer, append(rows(1, 9, activity, freshAge), of(runA, row(10, activity, freshAge)))))
	l := auto(f)
	if r := afterQuiet(t, l, f); r.Result != lane.ResultOK {
		t.Fatalf("first merge = %q, want ok", r.Result)
	}
	f.park(lane.Transfer, of(runA, row(11, activity, freshAge)))
	tick(t, l, f, 30*time.Second)
	f.clock.t = f.clock.t.Add(10 * time.Minute)
	return l, f
}

func one(t *testing.T, f *fake, method string) call {
	t.Helper()
	cs := f.seen(method)
	if len(cs) != 1 {
		t.Fatalf("%d %s calls, want 1", len(cs), method)
	}
	return cs[0]
}

// flow.md:239, test 5: "A tick with nothing changed makes exactly one ListQueues and nothing else." inspect.md:58: "An idle cluster with a stuck backlog costs one `ListQueues`".
func TestAnIdleTickMakesOneListQueues(t *testing.T) {
	cases := []struct {
		name  string
		queue *dlq
	}{
		{"an empty queue", &dlq{category: lane.Transfer, last: 5}},
		{"a backlog behind an old front", queued(lane.Transfer, rows(1, 10, activity, oldAge))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(c.queue)
			l := auto(f)
			tick(t, l, f, 0)
			tick(t, l, f, 30*time.Second)
			if got := f.methods(); !slices.Equal(got, []string{"ListQueues"}) {
				t.Errorf("calls = %v, want only ListQueues", got)
			}
		})
	}
}

// inspect.md:53: "When a queue's min changes, read one front row (`GetDLQTasks` from min) and its namespace"; inspect.md:125, test 3.
func TestTheFrontIsReadOnlyWhenMinChanges(t *testing.T) {
	q := queued(lane.Transfer, rows(1, 10, activity, oldAge))
	f := newFake(q)
	l := auto(f)
	frontRead := func(step string) {
		t.Helper()
		reads, lookups := f.seen("GetDLQTasks"), len(f.seen("GetNamespace"))
		if len(reads) != 1 || reads[0].pageSize != 1 || reads[0].token != "" || lookups != 1 {
			t.Errorf("%s: GetDLQTasks %+v and %d GetNamespace, want one row from min with no token and one namespace", step, reads, lookups)
		}
	}

	tick(t, l, f, 0)
	frontRead("first tick")

	f.park(lane.Transfer, row(11, activity, oldAge))
	tick(t, l, f, 30*time.Second)
	if n := len(f.seen("GetDLQTasks")) + len(f.seen("GetNamespace")); n != 0 {
		t.Errorf("a park that moved only last: %d reads, want 0", n)
	}

	q.rows = q.rows[1:]
	tick(t, l, f, 30*time.Second)
	frontRead("min moved")
}

// inspect.md:55: "Read guards every tick while any cached front is fresh or exempt"; inspect.md:128, test 6.
func TestGuardsAreReadOnlyWhileAFrontIsFreshOrExempt(t *testing.T) {
	cases := []struct {
		name  string
		queue *dlq
		want  int
	}{
		{"an old transfer front", queued(lane.Transfer, rows(1, 5, activity, oldAge)), 0},
		{"a fresh transfer front", queued(lane.Transfer, rows(1, 5, activity, freshAge)), 1},
		{"an exempt visibility front a month old", queued(lane.Visibility, rows(1, 5, visStart, month)), 1},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(c.queue)
			l := auto(f)
			for i, d := range []time.Duration{0, 30 * time.Second} {
				tick(t, l, f, d)
				if h, dc := len(f.seen("DeepHealthCheck")), len(f.seen("DescribeCluster")); h != c.want || dc != c.want {
					t.Errorf("tick %d: %d DeepHealthCheck and %d DescribeCluster, want %d each", i+1, h, dc, c.want)
				}
			}
		})
	}
}

// policy.md, P11: an old front stops the guard reads, so once a person clears it the quiet window starts over; one good reading does not vouch for the last 10 min.
func TestRowsBehindAClearedFrontWaitAWatchedQuietWindow(t *testing.T) {
	q := queued(lane.Transfer, append(rows(1, 5, activity, oldAge), rows(6, 10, activity, freshAge)...))
	f := newFake(q)
	l := auto(f)
	afterQuiet(t, l, f)
	f.down[lane.HoldMatching] = true
	tick(t, l, f, 30*time.Second)
	f.down = map[lane.HoldReason]bool{}
	q.rows = q.rows[5:]

	for waited := time.Duration(0); waited < 10*time.Minute; waited += 30 * time.Second {
		r := tick(t, l, f, 30*time.Second)
		if want := (lane.Plan{Holds: holds(transferQ, lane.HoldQuiet)}); !reflect.DeepEqual(r.Plan, want) {
			t.Fatalf("%v after the old rows left: plan %+v, want %+v", waited, r.Plan, want)
		}
	}
	if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan.Action, merge(lane.Transfer, 6, 10, 5)) || r.Result != lane.ResultOK {
		t.Errorf("a watched quiet window later: action %+v, result %q, want a merge that ends ok", r.Plan.Action, r.Result)
	}
}

// policy.md, P11: guards are one reading for the whole lane, so another queue's fresh front keeps them watched.
func TestAnotherQueuesFreshFrontKeepsTheGuardsWatched(t *testing.T) {
	q := queued(lane.Transfer, append(rows(1, 5, activity, oldAge), rows(6, 10, activity, 2*time.Hour)...))
	f := newFake(q, queued(lane.Timer, rows(1, 7, userTimer, freshAge)))
	l := dryRun(f)
	afterQuiet(t, l, f)
	q.rows = q.rows[5:]
	if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan, lane.Plan{Action: merge(lane.Transfer, 6, 10, 5)}) {
		t.Errorf("plan = %+v, want the transfer merge at once", r.Plan)
	}
}

// inspect.md, the read step: a front that could not be read keeps the guard reads going, so one failed read costs its tick, not a new quiet window.
func TestAFailedFrontReadKeepsTheGuardsWatched(t *testing.T) {
	q := queued(lane.Transfer, rows(1, 10, activity, freshAge))
	f := newFake(q)
	l := dryRun(f)
	afterQuiet(t, l, f)
	q.rows = q.rows[5:]
	f.readErr[lane.Transfer] = status.Error(codes.Unavailable, "")
	if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan, lane.Plan{Holds: holds(transferQ, lane.HoldRead)}) {
		t.Errorf("failed read: plan = %+v, want hold read only", r.Plan)
	}
	delete(f.readErr, lane.Transfer)
	if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan, lane.Plan{Action: merge(lane.Transfer, 6, 10, 5)}) {
		t.Errorf("read again: plan = %+v, want the merge at once", r.Plan)
	}
}

// inspect.md:34: "pages of 100, up to 5 pages, keeping the first 500 rows", and test 7 (inspect.md:129); execute.md:54 and :66: the pre-check before MergeDLQTasks, then "Poll `DescribeDLQJob(token)` every 5 s"; execute.md:227-229, tests 2 to 4.
func TestACandidateIsRangeReadThenMerged(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 600, activity, freshAge)))
	l := auto(f)
	r := afterQuiet(t, l, f)

	var tokens []string
	for _, c := range f.seen("GetDLQTasks") {
		if c.pageSize != 100 {
			t.Errorf("a range page of %d rows, want 100", c.pageSize)
		}
		tokens = append(tokens, c.token)
	}
	if want := []string{"", "100", "200", "300", "400"}; !slices.Equal(tokens, want) {
		t.Errorf("page tokens = %q, want none, then the server's, for 5 pages", tokens)
	}
	if n := len(f.seen("GetNamespace")); n != 1 {
		t.Errorf("%d GetNamespace, want 1 for the one namespace", n)
	}

	ms := f.methods()
	if pre, m := slices.Index(ms, "DescribeLatestJob"), slices.Index(ms, "MergeDLQTasks"); pre < 0 || m < pre {
		t.Errorf("calls = %v, want the pre-check before MergeDLQTasks", ms)
	}
	if q := one(t, f, "DescribeLatestJob").queue; q != transferQ {
		t.Errorf("pre-check on %q, want %q", q, transferQ)
	}
	m := one(t, f, "MergeDLQTasks")
	if m.category != lane.Transfer || m.cluster != clusterName || m.max != 500 {
		t.Errorf("merge %+v, want transfer on %s up to the 500th row", m, clusterName)
	}

	var polls []time.Duration
	for _, c := range f.seen("DescribeDLQJob") {
		polls = append(polls, c.at.Sub(m.at))
	}
	if want := []time.Duration{5 * time.Second, 10 * time.Second, 15 * time.Second}; !slices.Equal(polls, want) {
		t.Errorf("polled at %v, want every 5 s until the job completed", polls)
	}
	if want := merge(lane.Transfer, 1, 500, 500); r.Plan.Action != want || r.Result != lane.ResultOK {
		t.Errorf("report = %+v, want %+v ended ok", r, want)
	}
}

// execute.md:58: "| RUNNING, whatever its operation and max | Foreign ... `NotBefore = +5 min`; never cancelled; no failure counted |"; execute.md:230, test 5; flow.md:242, test 8: a job left running is waited out, not cancelled.
func TestARunningJobIsWaitedOutNeverCancelled(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.latest = &lane.Job{State: lane.JobRunning, StartTime: now}
	l := auto(f)

	afterQuiet(t, l, f)
	if got := f.writes(); !slices.Equal(got, []string{"DescribeLatestJob"}) {
		t.Errorf("writes = %v, want only the pre-check", got)
	}

	r := tick(t, l, f, 30*time.Second)
	if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldJob)) || len(f.writes()) != 0 {
		t.Errorf("30 s later: holds %v and writes %v, want hold job and no writes", r.Plan.Holds, f.writes())
	}

	tick(t, l, f, 4*time.Minute+30*time.Second)
	if got := f.writes(); !slices.Equal(got, []string{"DescribeLatestJob"}) {
		t.Errorf("5 min after the pre-check: writes = %v, want the pre-check again", got)
	}
}

// execute.md "Ownership": a pre-check that fails leaves ownership unknown, so
// the queue is held 5 min and no failure is counted; only our own job's
// failures count toward merge-failed. e2e saw FailedPrecondition right after a
// matching restart, when the matching ring never empties.
func TestAFailedPreCheckHoldsWithoutCountingAFailure(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.errs["DescribeLatestJob"] = status.Error(codes.FailedPrecondition, "")
	l := auto(f)

	r := afterQuiet(t, l, f)
	if got := f.writes(); !slices.Equal(got, []string{"DescribeLatestJob"}) || r.Result != "" {
		t.Errorf("failed pre-check: writes %v, result %q; want only the pre-check and no result", got, r.Result)
	}

	r = tick(t, l, f, 30*time.Second)
	if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldJob)) || len(f.writes()) != 0 {
		t.Errorf("30 s later: holds %v and writes %v, want hold job and no writes", r.Plan.Holds, f.writes())
	}

	r = tick(t, l, f, 4*time.Minute+30*time.Second)
	if got := f.writes(); !slices.Equal(got, []string{"DescribeLatestJob"}) || r.Result != "" {
		t.Errorf("second failed pre-check: writes %v, result %q; want only the pre-check and no result", got, r.Result)
	}

	delete(f.errs, "DescribeLatestJob")
	r = tick(t, l, f, 5*time.Minute)
	if !slices.Contains(f.writes(), "MergeDLQTasks") || r.Result != lane.ResultOK || len(r.Plan.Escalations) != 0 {
		t.Errorf("pre-check answering again: writes %v, result %q, escalations %v; want a merge that ends ok and no escalation", f.writes(), r.Result, r.Plan.Escalations)
	}
}

// execute.md:85: "| `ok` | Each run with rows in `[Min, Max]` and no live repeat entry gets `{merged, ...}`"; policy.md:115, R2: a run that parks again in transfer after our merge is refreshed; execute.md:229, test 4.
func TestACompletedJobIsOKAndItsRunsAreRemembered(t *testing.T) {
	l, f := reparked(t)
	r := tick(t, l, f, 0)
	if want := refresh(lane.Transfer, runA); r.Plan.Action != want {
		t.Errorf("action = %+v, want %+v", r.Plan.Action, want)
	}
	if got := one(t, f, "RefreshWorkflowTasks").run; got != runA || len(f.seen("MergeDLQTasks")) != 0 {
		t.Errorf("refreshed %+v with %d merges, want runA and no merge", got, len(f.seen("MergeDLQTasks")))
	}
}

// execute.md:75: "| RUNNING, or Describe failing, at the deadline | `CancelDLQJob(...)`, no Describe first. `Canceled=true`: `cancelled` |"; execute.md:86: "`Failures + 1` ... Two in a row: policy escalates `merge-failed`"; execute.md:231 and :235, tests 6 and 10.
func TestTheDeadlineCancelsOnceAndCountsAFailure(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{}, {}}
	l := auto(f)

	r := afterQuiet(t, l, f)
	merged, cancelled := one(t, f, "MergeDLQTasks").at, one(t, f, "CancelDLQJob").at
	if r.Result != lane.ResultCancelled {
		t.Errorf("result = %q, want cancelled", r.Result)
	}
	if got := cancelled.Sub(merged); got != 5*time.Minute+5*time.Second {
		t.Errorf("cancelled %v after the merge, want 5 min after the first Describe at 5 s", got)
	}
	for _, c := range f.seen("DescribeDLQJob") {
		if !c.at.Before(cancelled) {
			t.Errorf("a Describe at %v, want none at or after the cancel", c.at.Sub(merged))
		}
	}

	if r = tick(t, l, f, 30*time.Second); r.Result != lane.ResultCancelled {
		t.Errorf("second job = %q, want cancelled", r.Result)
	}
	r = tick(t, l, f, 30*time.Second)
	if want := escalate(transferQ, lane.EscalateMergeFailed, 10); !reflect.DeepEqual(r.Plan.Escalations, want) || len(f.writes()) != 0 {
		t.Errorf("after two cancels: escalations %v and writes %v, want %v and no writes", r.Plan.Escalations, f.writes(), want)
	}
}

// execute.md:74: "| A bad G1 reading while RUNNING | `CancelDLQJob`, as at the deadline. `Canceled=true`: `cancelled`, but no failure counted |"; execute.md:232, test 7.
func TestABadG1ReadingCancelsWithoutCountingAFailure(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{badAfter: time.Minute}, {badAfter: time.Minute}}
	l := auto(f)

	r := afterQuiet(t, l, f)
	for i := range 2 {
		merged, cancelled := one(t, f, "MergeDLQTasks").at, one(t, f, "CancelDLQJob").at
		if r.Result != lane.ResultCancelled || cancelled.Sub(merged) != time.Minute {
			t.Fatalf("job %d: %q, cancelled %v in, want cancelled at the bad reading 1 min in", i+1, r.Result, cancelled.Sub(merged))
		}
		r = tick(t, l, f, 10*time.Minute)
	}
	if len(r.Plan.Escalations) != 0 || len(f.seen("MergeDLQTasks")) != 1 {
		t.Errorf("after two G1 cancels: escalations %v and %d merges, want none and a third merge", r.Plan.Escalations, len(f.seen("MergeDLQTasks")))
	}
}

// execute.md, Outcomes: a job that ends `failed` or `cancelled` may have merged part of its range, so the runs whose rows min has passed are remembered as after `ok`; test 8a.
func TestRowsAnUnfinishedJobMergedAreRemembered(t *testing.T) {
	for _, tc := range []struct {
		name string
		job  jobPlan
		want lane.Result
	}{
		{"cancelled on a bad G1 reading", jobPlan{badAfter: time.Minute, reached: 5}, lane.ResultCancelled},
		{"cancelled at the deadline", jobPlan{reached: 5}, lane.ResultCancelled},
		{"failed", jobPlan{runs: time.Minute, fails: true, reached: 5}, lane.ResultFailed},
		{"left running, and done later", jobPlan{runs: 20 * time.Minute, describes: func(time.Duration) bool { return false }}, lane.ResultFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFake(queued(lane.Transfer, replaced(rows(1, 10, activity, freshAge), of(runA, row(3, activity, freshAge)))))
			f.jobs = []jobPlan{tc.job}
			l := auto(f)
			if r := afterQuiet(t, l, f); r.Result != tc.want {
				t.Fatalf("first job = %q, want %s", r.Result, tc.want)
			}
			f.park(lane.Transfer, of(runA, row(11, activity, freshAge)))
			tick(t, l, f, 30*time.Second)
			if r := tick(t, l, f, 20*time.Minute); r.Plan.Action != refresh(lane.Transfer, runA) {
				t.Errorf("runA parked again: action = %+v, want its refresh", r.Plan.Action)
			}
		})
	}
}

func TestRowsAnUnfinishedJobLeftAreNotRemembered(t *testing.T) {
	f := newFake(queued(lane.Transfer, replaced(rows(1, 10, activity, freshAge), of(runA, row(6, activity, freshAge)))))
	f.jobs = []jobPlan{{reached: 5}}
	l := auto(f)
	afterQuiet(t, l, f)
	f.park(lane.Transfer, of(runA, row(11, activity, freshAge)))
	tick(t, l, f, 30*time.Second)
	if r := tick(t, l, f, 10*time.Minute); r.Plan.Action != merge(lane.Transfer, 6, 11, 6) {
		t.Errorf("action = %+v, want a merge of all six rows: no job merged runA's", r.Plan.Action)
	}
}

// policy.md:122, R6: the entry is dropped after 24 h, also while the queue stays blocked behind the job's last rows.
func TestAnUnfinishedJobsRunsAreRememberedOnlyOnce(t *testing.T) {
	f := newFake(queued(lane.Transfer, replaced(rows(1, 10, activity, freshAge), of(runA, row(7, activity, freshAge)))))
	f.jobs = []jobPlan{{reached: 5}, {reached: 7}}
	l := auto(f)
	afterQuiet(t, l, f)
	tick(t, l, f, 30*time.Second)
	tick(t, l, f, 30*time.Second)
	if r := tick(t, l, f, 23*time.Hour); !reflect.DeepEqual(r.Plan.Escalations, escalate(transferQ, lane.EscalateMergeFailed, 3)) {
		t.Fatalf("after two cancels: escalations %v, want merge-failed", r.Plan.Escalations)
	}

	f.queue(lane.Transfer).rows = nil
	f.park(lane.Transfer, of(runA, row(11, activity, -25*time.Hour)))
	tick(t, l, f, 2*time.Hour)
	if r := tick(t, l, f, 10*time.Minute); r.Plan.Action != merge(lane.Transfer, 11, 11, 1) {
		t.Errorf("runA parked again 25 h after the job: action = %+v, want a merge", r.Plan.Action)
	}
}

// execute.md:70: "| No successful Describe within 5 min of our call | No cancel: `failed`, `NotBefore = +5 min` |"; execute.md:233, test 8.
func TestAJobNeverDescribedFailsWithoutACancel(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{describes: func(time.Duration) bool { return false }}}
	l := auto(f)

	r := afterQuiet(t, l, f)
	if r.Result != lane.ResultFailed || len(f.seen("CancelDLQJob")) != 0 {
		t.Errorf("result %q with %d cancels, want failed and no cancel", r.Result, len(f.seen("CancelDLQJob")))
	}
	merged, polls := one(t, f, "MergeDLQTasks").at, f.seen("DescribeDLQJob")
	if len(polls) == 0 || polls[len(polls)-1].at.Sub(merged) != 5*time.Minute {
		t.Errorf("%d Describes, want the last 5 min after the merge", len(polls))
	}

	r = tick(t, l, f, 30*time.Second)
	if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldJob)) {
		t.Errorf("30 s later: holds %v, want job", r.Plan.Holds)
	}
}

// execute.md:89: "| Any, with `Cleanup` | `PaceUntil = +5 min` (`--cleanup-pause`): the queue holds `pace`, not `job` |"; execute.md:243, test 11.
func TestACleanupJobPausesItsQueueWhateverItsOutcome(t *testing.T) {
	cases := []struct {
		name string
		job  jobPlan
		want lane.Result
	}{
		{"ok", jobPlan{runs: 12 * time.Second}, lane.ResultOK},
		{"failed", jobPlan{runs: 12 * time.Second, fails: true}, lane.ResultFailed},
		{"cancelled", jobPlan{}, lane.ResultCancelled},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(queued(lane.Timer, rows(1, 150, deleteHistory, oldAge)))
			f.jobs = []jobPlan{c.job}
			l := auto(f)

			r := afterQuiet(t, l, f)
			if want := mergeCleanup(lane.Timer, 1, 100, 100); r.Plan.Action != want || r.Result != c.want {
				t.Errorf("report = %+v, want %+v ended %q", r, want, c.want)
			}
			r = tick(t, l, f, 30*time.Second)
			if !reflect.DeepEqual(r.Plan.Holds, holds(timerQ, lane.HoldPace)) || len(f.writes()) != 0 {
				t.Errorf("30 s later: holds %v and writes %v, want hold pace and no writes", r.Plan.Holds, f.writes())
			}
			tick(t, l, f, 4*time.Minute+30*time.Second)
			if n := len(f.seen("MergeDLQTasks")); n != 1 {
				t.Errorf("5 min after the outcome: %d merges, want 1", n)
			}
		})
	}
}

// execute.md:105-108: OK records refreshed; NotFound is "recorded as refreshed, result `gone`, so its rows merge"; any other error records refresh-failed and "the walk stops at the run, `repeat`"; execute.md:237, test 12.
func TestARefreshIsRecordedByItsAnswer(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want lane.Result
		next lane.Plan
	}{
		{"ok: its rows merge", nil, lane.ResultOK, lane.Plan{Action: merge(lane.Transfer, 11, 11, 1)}},
		{"not found: gone, its rows merge", status.Error(codes.NotFound, ""), lane.ResultGone, lane.Plan{Action: merge(lane.Transfer, 11, 11, 1)}},
		{"unavailable: failed, escalated repeat", status.Error(codes.Unavailable, ""), lane.ResultFailed, lane.Plan{Escalations: escalate(transferQ, lane.EscalateRepeat, 1)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l, f := reparked(t)
			f.errs["RefreshWorkflowTasks"] = c.err
			if r := tick(t, l, f, 0); r.Result != c.want || one(t, f, "RefreshWorkflowTasks").run != runA {
				t.Errorf("refresh of runA = %q, want %q", r.Result, c.want)
			}
			if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan, c.next) {
				t.Errorf("next tick plan = %+v, want %+v", r.Plan, c.next)
			}
		})
	}
}

// execute.md:109: "| PermissionDenied, Unauthenticated, Unimplemented | ... Hold `access` for one quiet window from the latest denial, then try again ... no per-run effect. The same holds for these codes from any write |"; flow.md:146; execute.md:244, test 12.
func TestAnAccessErrorHoldsWritesForOneQuietWindow(t *testing.T) {
	for _, code := range []codes.Code{codes.PermissionDenied, codes.Unauthenticated, codes.Unimplemented} {
		t.Run(code.String()+" on a merge", func(t *testing.T) {
			f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
			f.errs["MergeDLQTasks"] = status.Error(code, "")
			l := auto(f)
			if r := afterQuiet(t, l, f); r.Result != "" {
				t.Errorf("result = %q, want none", r.Result)
			}
			r := tick(t, l, f, 9*time.Minute+30*time.Second)
			if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldAccess)) || len(f.writes()) != 0 {
				t.Errorf("9m30s after the denial: holds %v and writes %v, want hold access and no writes", r.Plan.Holds, f.writes())
			}

			tick(t, l, f, 30*time.Second)
			if n := len(f.seen("MergeDLQTasks")); n != 1 {
				t.Errorf("a quiet window after the denial: %d merges, want 1", n)
			}
			r = tick(t, l, f, 9*time.Minute+30*time.Second)
			if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldAccess)) || len(f.writes()) != 0 {
				t.Errorf("9m30s after the second denial: holds %v and writes %v, want hold access and no writes", r.Plan.Holds, f.writes())
			}

			f.errs = map[string]error{}
			if r := tick(t, l, f, 30*time.Second); r.Result != lane.ResultOK {
				t.Errorf("a quiet window after the second denial, writes allowed: result %q, want ok", r.Result)
			}
		})
	}
	t.Run("PermissionDenied on a refresh records nothing", func(t *testing.T) {
		l, f := reparked(t)
		f.errs["RefreshWorkflowTasks"] = status.Error(codes.PermissionDenied, "")
		if r := tick(t, l, f, 0); r.Result != "" {
			t.Errorf("result = %q, want none", r.Result)
		}
		if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan, lane.Plan{Holds: holds(transferQ, lane.HoldAccess)}) {
			t.Errorf("next tick plan = %+v, want only hold access", r.Plan)
		}
	})
}

// flow.md:126, I3: "Dry-run writes nothing | dry-run ... get no `Writer`"; flow.md:241, test 7; execute.md:226, test 1.
func TestDryRunPlansButNeverWrites(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	r := afterQuiet(t, dryRun(f), f)
	if want := (lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)}); !reflect.DeepEqual(r.Plan, want) || r.Result != "" {
		t.Errorf("report = %+v, want plan %+v and no result", r, want)
	}
	if got := f.writes(); len(got) != 0 {
		t.Errorf("writes = %v, want none", got)
	}
}

// flow.md:153: "The lane holds lane actions `startup` for a full quiet window after start, and every queue's quiet window starts at process start too"; flow.md:242, test 8.
func TestARestartWaitsAFullQuietWindowBeforeActing(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	l := auto(f)
	var r lane.Report
	for i := range 20 {
		r = tick(t, l, f, time.Duration(min(i, 1))*30*time.Second)
		if len(f.writes()) != 0 {
			t.Fatalf("writes %v at %v after start, want none before 10 min", f.writes(), f.clock.t.Sub(now))
		}
	}
	if want := holds(transferQ, lane.HoldQuiet, lane.HoldStartup); !reflect.DeepEqual(r.Plan.Holds, want) {
		t.Errorf("holds at 9m30s = %v, want %v", r.Plan.Holds, want)
	}
	tick(t, l, f, 30*time.Second)
	if n := len(f.seen("MergeDLQTasks")); n != 1 {
		t.Errorf("at 10 min: %d merges, want 1", n)
	}
}

// inspect.md:36: "A GetDLQTasks failure ... holds only that queue (`read`); the other queues go on. Three in a row at the same min escalate that queue `odd`"; inspect.md:133, test 11.
func TestAReadFailureHoldsOnlyItsQueueAndThreeEscalateOdd(t *testing.T) {
	f := newFake(
		queued(lane.Transfer, rows(1, 5, activity, freshAge)),
		queued(lane.Timer, rows(1, 7, userTimer, freshAge)),
	)
	f.readErr[lane.Transfer] = status.Error(codes.Unavailable, "")
	l := dryRun(f)

	r := afterQuiet(t, l, f)
	if want := (lane.Plan{Action: merge(lane.Timer, 1, 7, 7), Holds: holds(transferQ, lane.HoldRead)}); !reflect.DeepEqual(r.Plan, want) {
		t.Errorf("second failure: plan %+v, want %+v", r.Plan, want)
	}
	r = tick(t, l, f, 30*time.Second)
	if want := (lane.Plan{Action: merge(lane.Timer, 1, 7, 7), Escalations: escalate(transferQ, lane.EscalateOdd, 5)}); !reflect.DeepEqual(r.Plan, want) {
		t.Errorf("third failure: plan %+v, want %+v", r.Plan, want)
	}
}

// inspect.md:36: "Three in a row at the same min escalate that queue `odd`"; the failed read itself is retried, so a readable front does not reset a range failure.
func TestARangeReadFailingThreeTicksRunningEscalatesOdd(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.rangeErr[lane.Transfer] = status.Error(codes.Unavailable, "")
	l := auto(f)

	r := afterQuiet(t, l, f)
	for i := 1; i <= 3; i++ {
		want := lane.Plan{Holds: holds(transferQ, lane.HoldRead)}
		if i == 3 {
			want = lane.Plan{Escalations: escalate(transferQ, lane.EscalateOdd, 10)}
		}
		reads := f.seen("GetDLQTasks")
		if !reflect.DeepEqual(r.Plan, want) || len(reads) != 1 || reads[0].pageSize != 100 || len(f.writes()) != 0 {
			t.Errorf("range failure %d: plan %+v, reads %+v, writes %v; want %+v after one range read and no writes", i, r.Plan, reads, f.writes(), want)
		}
		if i < 3 {
			r = tick(t, l, f, 30*time.Second)
		}
	}
}

// flow.md:243, test 9: "A first candidate whose range yields a hold: the second candidate's range is read and acted on in the same tick"; policy.md:37.
func TestAHeldCandidatePassesTheTurnInTheSameTick(t *testing.T) {
	f := newFake(
		queued(lane.Transfer, rows(1, 5, activity, 2*time.Hour)),
		queued(lane.Timer, rows(1, 7, userTimer, freshAge)),
	)
	l := auto(f)
	tick(t, l, f, 0)
	f.readErr[lane.Transfer] = status.Error(codes.Unavailable, "")

	r := tick(t, l, f, 10*time.Minute)
	var read []lane.Category
	for _, c := range f.seen("GetDLQTasks") {
		read = append(read, c.category)
	}
	if want := []lane.Category{lane.Transfer, lane.Timer}; !slices.Equal(read, want) {
		t.Errorf("range reads = %v, want %v", read, want)
	}
	if c := one(t, f, "MergeDLQTasks").category; c != lane.Timer {
		t.Errorf("merged category %d, want timer", c)
	}
	if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldRead)) {
		t.Errorf("holds = %v, want read on transfer", r.Plan.Holds)
	}
}

// flow.md:57: "At most one action per tick, so one at a time per instance"; flow.md:127, I4; flow.md:240, test 6.
func TestAtMostOneActionPerTick(t *testing.T) {
	f := newFake(
		queued(lane.Transfer, rows(1, 5, activity, freshAge)),
		queued(lane.Timer, rows(1, 5, userTimer, freshAge)),
		queued(lane.Visibility, rows(1, 5, visStart, freshAge)),
	)
	afterQuiet(t, auto(f), f)
	if n := len(f.seen("MergeDLQTasks")); n != 1 {
		t.Errorf("%d merges, want 1", n)
	}
	if n := len(f.seen("GetDLQTasks")); n != 1 {
		t.Errorf("%d range reads, want only the chosen candidate's", n)
	}
}

// inspect.md:36: "Any other `Reader` call that fails or takes over 1 s ... holds lane actions for 10 min"; policy.md:134.
func TestASlowReadHoldsLaneActionsForTheQuietWindow(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	l := auto(f)
	tick(t, l, f, 0)

	f.delay["ListQueues"] = 1200 * time.Millisecond
	r := tick(t, l, f, 10*time.Minute)
	delete(f.delay, "ListQueues")
	if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldHistory)) || len(f.writes()) != 0 {
		t.Errorf("a 1.2 s ListQueues: holds %v and writes %v, want hold history and no writes", r.Plan.Holds, f.writes())
	}
	r = tick(t, l, f, 9*time.Minute+30*time.Second)
	if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldHistory)) {
		t.Errorf("9m30s later: holds %v, want history", r.Plan.Holds)
	}
	tick(t, l, f, 30*time.Second)
	if n := len(f.seen("MergeDLQTasks")); n != 1 {
		t.Errorf("10 min after the slow read: %d merges, want 1", n)
	}
}

// execute.md:66: "The deadline is 5 min (`--job-deadline`) after the later of the job's StartTime and our first successful Describe"; execute.md:231, test 6; review.md R11.
func TestALateFirstDescribeMovesTheDeadline(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{describes: func(age time.Duration) bool { return age >= 2*time.Minute }}}
	l := auto(f)

	r := afterQuiet(t, l, f)
	merged, cancelled := one(t, f, "MergeDLQTasks").at, one(t, f, "CancelDLQJob").at
	if r.Result != lane.ResultCancelled || cancelled.Sub(merged) != 7*time.Minute {
		t.Errorf("%q, cancelled %v after the merge, want cancelled 5 min after the first Describe at 2 min", r.Result, cancelled.Sub(merged))
	}
}

// execute.md:75: "`Canceled=false`: it already ended; describe once more and take its state. If Describe still fails: `ok` when the next ListQueues shows min above `Max`, `failed` otherwise"; execute.md:234, test 9; review.md R11.
func TestAnEndedJobWithDescribeFailingIsJudgedByMin(t *testing.T) {
	answersOnce := func(age time.Duration) bool { return age < 10*time.Second }
	cases := []struct {
		name string
		job  jobPlan
		want lane.Result
	}{
		{"min past max: ok", jobPlan{runs: 4 * time.Minute, describes: answersOnce}, lane.ResultOK},
		{"min not past max: failed", jobPlan{runs: 4 * time.Minute, fails: true, describes: answersOnce}, lane.ResultFailed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
			f.jobs = []jobPlan{c.job}
			l := auto(f)
			r := afterQuiet(t, l, f)
			one(t, f, "CancelDLQJob")
			if r.Result != c.want {
				t.Errorf("result = %q, want %q", r.Result, c.want)
			}
		})
	}
}

// flow.md:153: "SIGTERM: no new action; a running job keeps running server-side."
func TestAStoppedTickLeavesItsJobRunning(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{}}
	l := auto(f)
	tick(t, l, f, 0)

	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	f.clock.t = f.clock.t.Add(10 * time.Minute)
	f.clock.stopAt, f.clock.stop = f.clock.t.Add(time.Minute), stop
	f.calls = nil
	r := l.Tick(ctx)

	one(t, f, "MergeDLQTasks")
	if r.Result != "" || len(f.seen("CancelDLQJob")) != 0 {
		t.Errorf("result %q with %d cancels, want neither", r.Result, len(f.seen("CancelDLQJob")))
	}
	for _, c := range f.calls {
		if !c.at.Before(f.clock.stopAt) {
			t.Errorf("%s %v after the stop, want no calls", c.method, c.at.Sub(f.clock.stopAt))
		}
	}
}

// inspect.md:73: "Everything else (replication, cross-cluster, outbound (7), unknown categories, a name that matches nothing) is ... escalated `odd`. It is never read and never merged."; inspect.md:130, test 8.
func TestOutOfScopeQueuesAreEscalatedOddAndNeverRead(t *testing.T) {
	f := newFake()
	f.listed = []lane.Queue{
		{Name: lane.QueueName(lane.Category(3), clusterName), Min: 1, Last: 3, Count: 3},
		{Name: lane.QueueName(lane.Category(7), clusterName), Min: 1, Last: 7, Count: 7},
		{Name: "1_active_standby_8lVDM7NX", Min: 1, Last: 2, Count: 2},
		{Name: "not-a-queue", Min: 1, Last: 1, Count: 1},
	}
	r := tick(t, dryRun(f), f, 0)
	var want []lane.Escalation
	for _, q := range f.listed {
		want = append(want, lane.Escalation{Queue: q.Name, Reason: lane.EscalateOdd, Rows: q.Count})
	}
	if !reflect.DeepEqual(r.Plan.Escalations, want) {
		t.Errorf("escalations = %v, want %v", r.Plan.Escalations, want)
	}
	if got := f.methods(); !slices.Equal(got, []string{"ListQueues"}) {
		t.Errorf("calls = %v, want only ListQueues", got)
	}
}

// inspect.md:72: "The server names a queue `<category>_<source>_<target>_<hash>`, the hash being the first 8 characters of base64(sha256(sha256(source) + sha256(target)))"; inspect.md:131, test 9. The names follow the server's GetHistoryTaskQueueName (v1.30.8 common/persistence/history_task_queue_manager.go:228-248).
func TestQueueNameIsTheServers(t *testing.T) {
	cases := []struct {
		category lane.Category
		cluster  string
		want     string
	}{
		{lane.Transfer, "active", "1_active_active_B8jqXXpO"},
		{lane.Timer, "active", "2_active_active_B8jqXXpO"},
		{lane.Visibility, "my_cluster", "4_my_cluster_my_cluster_Df1gbM3A"},
	}
	for _, c := range cases {
		if got := lane.QueueName(c.category, c.cluster); got != c.want {
			t.Errorf("QueueName(%d, %q) = %q, want %q", c.category, c.cluster, got, c.want)
		}
	}
}

// A merge job's progress is each DescribeDLQJob answer while it runs: the
// rows planned and the rows the server reports merged. An empty Progress
// follows once the job ends, whatever its outcome.
func TestAJobReportsItsProgressUntilItEnds(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 600, activity, freshAge)))
	var got []lane.Progress
	o := options(f)
	o.Progress = func(p lane.Progress) { got = append(got, p) }

	afterQuiet(t, lane.New(f, f, o), f)
	want := []lane.Progress{
		{Category: lane.Transfer, Rows: 500, Merged: 208},
		{Category: lane.Transfer, Rows: 500, Merged: 416},
		{Category: lane.Transfer, Rows: 500, Merged: 500},
		{Category: lane.Transfer},
	}
	if !slices.Equal(got, want) {
		t.Errorf("progress = %+v, want %+v", got, want)
	}
}

func TestACancelledJobClearsItsProgress(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{}}
	var got []lane.Progress
	o := options(f)
	o.Progress = func(p lane.Progress) { got = append(got, p) }

	if r := afterQuiet(t, lane.New(f, f, o), f); r.Result != lane.ResultCancelled {
		t.Fatalf("result = %q, want cancelled at the deadline", r.Result)
	}
	if len(got) < 2 || got[len(got)-1] != (lane.Progress{Category: lane.Transfer}) {
		t.Fatalf("progress = %+v, want running answers, then an empty Progress", got)
	}
	for _, p := range got[:len(got)-1] {
		if p != (lane.Progress{Category: lane.Transfer, Rows: 10}) {
			t.Errorf("running progress %+v, want 10 rows, none merged", p)
		}
	}
}
