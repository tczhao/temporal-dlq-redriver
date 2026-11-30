package lane_test

import (
	"context"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
)

var deleted = lane.RunKey{NamespaceID: "ns-deleted", WorkflowID: "wf-gone", RunID: "run-gone"}

func draining(f *fake, c lane.Category, through int64) lane.DrainOptions {
	return lane.DrainOptions{Options: options(f), Category: c, Through: through}
}

type outcome struct {
	action lane.Action
	result lane.Result
}

// drained runs a drain to its end and returns its report and every job
// outcome it was told, after any Job the options already carry.
func drained(ctx context.Context, f *fake, o lane.DrainOptions) (lane.DrainReport, []outcome) {
	var jobs []outcome
	then := o.Job
	o.Job = func(a lane.Action, r lane.Result) {
		jobs = append(jobs, outcome{a, r})
		if then != nil {
			then(a, r)
		}
	}
	return lane.Drain(ctx, f, f, o), jobs
}

func maxes(f *fake) []int64 {
	var ms []int64
	for _, c := range f.seen("MergeDLQTasks") {
		ms = append(ms, c.max)
	}
	return ms
}

// since is when each call of method came, measured from the clock's start.
func since(f *fake, method string) []time.Duration {
	var ds []time.Duration
	for _, c := range f.seen(method) {
		ds = append(ds, c.at.Sub(now))
	}
	return ds
}

// execute.md:120: "Without `--write` it reads at most 10 pages of 100 from min and prints, for those rows, rows per task type (odd rows counted), the front's age, the jobs it would run and how many are paced cleanup jobs. It holds no `Writer`"; execute.md:238, test 13; review.md R13: "plan read at most 10 pages of 100".
func TestADrainPlanReadsTenPagesAndNeverWrites(t *testing.T) {
	f := newFake(queued(lane.Timer, replaced(
		append(rows(1, 150, deleteHistory, oldAge), rows(151, 1200, userTimer, oldAge)...),
		of(deleted, row(950, userTimer, oldAge)),
		row(980, "STATE_MACHINE_OUTBOUND", oldAge),
	)))
	f.gone[deleted.NamespaceID] = true

	p, err := lane.PlanDrain(t.Context(), f, draining(f, lane.Timer, 1100))
	if err != nil {
		t.Fatal(err)
	}
	want := lane.DrainPlan{
		Category: lane.Timer,
		Min:      1,
		Through:  1100,
		Age:      oldAge,
		Types:    map[lane.TaskType]int{deleteHistory: 150, userTimer: 849, "STATE_MACHINE_OUTBOUND": 1},
		Odd:      []lane.OddRow{{ID: 950, Type: userTimer}, {ID: 980, Type: "STATE_MACHINE_OUTBOUND"}},
		// [1, 100] stops before the 101st cleanup row, [101, 600] holds 50
		// cleanup rows and reaches 500 rows, [601, 949] stops before the odd row.
		Jobs:        3,
		CleanupJobs: 2,
	}
	if !reflect.DeepEqual(p, want) {
		t.Errorf("plan =\n%+v\nwant\n%+v", p, want)
	}

	var tokens []string
	for _, c := range f.seen("GetDLQTasks") {
		if c.pageSize != 100 {
			t.Errorf("a page of %d rows, want 100", c.pageSize)
		}
		tokens = append(tokens, c.token)
	}
	if want := []string{"", "100", "200", "300", "400", "500", "600", "700", "800", "900"}; !slices.Equal(tokens, want) {
		t.Errorf("page tokens = %q, want none, then the server's, for 10 pages", tokens)
	}
	if got := f.writes(); len(got) != 0 {
		t.Errorf("writes = %v, want none", got)
	}
}

// execute.md:122: "`Max = min(through, Last, the 500th row read)` ... 500-row jobs at BatchSize 25, back to back, each with the ownership pre-check"; execute.md:132: "Done when min passes `--through`"; execute.md:238, test 13.
func TestADrainRunsJobsOf500RowsUntilMinPassesThrough(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 1200, activity, freshAge)))

	r, jobs := drained(t.Context(), f, draining(f, lane.Transfer, 1100))
	want := []outcome{
		{merge(lane.Transfer, 1, 500, 500), lane.ResultOK},
		{merge(lane.Transfer, 501, 1000, 500), lane.ResultOK},
		{merge(lane.Transfer, 1001, 1100, 100), lane.ResultOK},
	}
	if !slices.Equal(jobs, want) {
		t.Errorf("jobs =\n%+v\nwant\n%+v", jobs, want)
	}
	if got, pre := maxes(f), len(f.seen("DescribeLatestJob")); !slices.Equal(got, []int64{500, 1000, 1100}) || pre != 3 {
		t.Errorf("merged up to %v after %d pre-checks, want 500, 1000 and 1100, each after one", got, pre)
	}
	if want := (lane.DrainReport{Category: lane.Transfer, Through: 1100, Min: 1101, Jobs: 3, Reason: lane.DrainThrough}); !reflect.DeepEqual(r, want) {
		t.Errorf("report = %+v, want %+v", r, want)
	}
}

// execute.md:121: "`--through` above the queue's last ID is clamped to it at start, so rows that park during the drain are not merged"; review.md R13.
func TestThroughAboveLastIsClampedAtStartSoLaterParksStay(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 600, activity, freshAge)))
	if p, err := lane.PlanDrain(t.Context(), f, draining(f, lane.Transfer, 5000)); err != nil || p.Through != 600 {
		t.Errorf("plan through %d, error %v; want 600, the last ID", p.Through, err)
	}

	parks := rows(601, 700, activity, freshAge)
	o := draining(f, lane.Transfer, 5000)
	o.Job = func(lane.Action, lane.Result) {
		for _, parked := range parks {
			f.park(lane.Transfer, parked)
		}
		parks = nil
	}
	r, _ := drained(t.Context(), f, o)
	if got := maxes(f); !slices.Equal(got, []int64{500, 600}) {
		t.Errorf("merged up to %v, want 500 then 600: rows parked during the drain stay", got)
	}
	if want := (lane.DrainReport{Category: lane.Transfer, Through: 600, Min: 601, Jobs: 2, Reason: lane.DrainThrough}); !reflect.DeepEqual(r, want) {
		t.Errorf("report = %+v, want %+v", r, want)
	}
}

// execute.md:122-123: a job stops "before any odd row ... An odd row ends the drain, reported with its message ID and task type"; policy.md:63; execute.md:238, test 13.
func TestAnOddRowEndsTheDrainAfterTheRowsBeforeIt(t *testing.T) {
	f := newFake(queued(lane.Transfer, replaced(rows(1, 1000, activity, freshAge), of(deleted, row(700, activity, freshAge)))))
	f.gone[deleted.NamespaceID] = true

	r, _ := drained(t.Context(), f, draining(f, lane.Transfer, 1000))
	if got := maxes(f); !slices.Equal(got, []int64{500, 699}) {
		t.Errorf("merged up to %v, want 500 then 699, the row before the odd one", got)
	}
	want := lane.DrainReport{
		Category: lane.Transfer,
		Through:  1000,
		Min:      700,
		Jobs:     2,
		Reason:   lane.DrainReason(lane.EscalateOdd),
		Odd:      &lane.OddRow{ID: 700, Type: activity},
	}
	if !reflect.DeepEqual(r, want) {
		t.Errorf("report = %+v, want %+v", r, want)
	}
}

// execute.md:124: "A running job is waited out, re-checked every 5 min, without counting a failure"; execute.md:58; execute.md:238, test 13. The owner added one `waiting` line per wait, not per poll.
func TestADrainWaitsOutAForeignJobWithoutCountingAFailure(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.job = &job{jobPlan: jobPlan{runs: 7 * time.Minute}, queue: f.queue(lane.Transfer), start: now}
	var waits []time.Duration
	o := draining(f, lane.Transfer, 10)
	o.Wait = func(c lane.Category, next time.Duration) {
		if c != lane.Transfer {
			t.Errorf("waiting on category %d, want transfer", c)
		}
		waits = append(waits, next)
	}

	r, _ := drained(t.Context(), f, o)
	// Seen running twice: had each counted a failure, the drain would end merge-failed.
	if got, want := since(f, "DescribeLatestJob"), []time.Duration{0, 5 * time.Minute, 10 * time.Minute}; !slices.Equal(got, want) {
		t.Errorf("pre-checks at %v, want %v: every 5 min until the foreign job ended", got, want)
	}
	if want := []time.Duration{5 * time.Minute, 5 * time.Minute}; !slices.Equal(waits, want) {
		t.Errorf("waiting lines %v, want %v: one per wait, each 5 min to the next check", waits, want)
	}
	if got, cancels := since(f, "MergeDLQTasks"), len(f.seen("CancelDLQJob")); !slices.Equal(got, []time.Duration{10 * time.Minute}) || cancels != 0 {
		t.Errorf("merges at %v and %d cancels, want one merge at 10 min and no cancel", got, cancels)
	}
	if r.Reason != lane.DrainThrough || r.Jobs != 1 {
		t.Errorf("report = %+v, want one job and reason through", r)
	}
}

// execute.md:132: "Done ... after two failed or cancelled jobs in a row"; execute.md:86.
func TestTwoFailedOrCancelledJobsInARowEndTheDrain(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{runs: 12 * time.Second, fails: true}, {}}

	r, jobs := drained(t.Context(), f, draining(f, lane.Transfer, 10))
	want := []outcome{
		{merge(lane.Transfer, 1, 10, 10), lane.ResultFailed},
		{merge(lane.Transfer, 1, 10, 10), lane.ResultCancelled},
	}
	if !slices.Equal(jobs, want) || len(f.seen("MergeDLQTasks")) != 2 {
		t.Errorf("jobs = %+v after %d merges, want %+v", jobs, len(f.seen("MergeDLQTasks")), want)
	}
	if want := (lane.DrainReport{Category: lane.Transfer, Through: 10, Min: 1, Jobs: 2, Reason: lane.DrainReason(lane.EscalateMergeFailed)}); !reflect.DeepEqual(r, want) {
		t.Errorf("report = %+v, want %+v", r, want)
	}
}

// execute.md:122: "G1, G3 and G4 are checked before each job; a bad one stops the drain with its reason"; policy.md:78: drain skips "the 10 min stability, but not G1, G3, G4"; execute.md:238, test 13.
func TestABadGuardBeforeAJobStopsTheDrainWithItsReason(t *testing.T) {
	for _, guard := range []lane.HoldReason{lane.HoldHistory, lane.HoldMatching, lane.HoldWorker} {
		t.Run(string(guard), func(t *testing.T) {
			f := newFake(queued(lane.Transfer, rows(1, 1000, activity, freshAge)))
			o := draining(f, lane.Transfer, 1000)
			o.Job = func(lane.Action, lane.Result) { f.down[guard] = true }

			r, _ := drained(t.Context(), f, o)
			if got := maxes(f); !slices.Equal(got, []int64{500}) {
				t.Errorf("merged up to %v, want only the job before the bad reading", got)
			}
			if want := (lane.DrainReport{Category: lane.Transfer, Through: 1000, Min: 501, Jobs: 1, Reason: lane.DrainReason(guard)}); !reflect.DeepEqual(r, want) {
				t.Errorf("report = %+v, want %+v", r, want)
			}
		})
	}
}

// execute.md:125: "A job holding cleanup rows stops before the 101st and is followed by 5 min"; policy.md:92; execute.md:238, test 13.
func TestCleanupRowsCapAJobAt100AndPauseBeforeTheNext(t *testing.T) {
	f := newFake(queued(lane.Timer, rows(1, 250, deleteHistory, oldAge)))

	_, jobs := drained(t.Context(), f, draining(f, lane.Timer, 250))
	want := []outcome{
		{mergeCleanup(lane.Timer, 1, 100, 100), lane.ResultOK},
		{mergeCleanup(lane.Timer, 101, 200, 100), lane.ResultOK},
		{mergeCleanup(lane.Timer, 201, 250, 50), lane.ResultOK},
	}
	if !slices.Equal(jobs, want) {
		t.Errorf("jobs =\n%+v\nwant\n%+v", jobs, want)
	}
	// Each job completes at its 15 s poll; the next starts 5 min after that.
	if got, want := since(f, "MergeDLQTasks"), []time.Duration{0, 5*time.Minute + 15*time.Second, 10*time.Minute + 30*time.Second}; !slices.Equal(got, want) {
		t.Errorf("merges at %v, want %v", got, want)
	}
}

// execute.md:126: "The person decided. Drain ignores the cutoff, the quiet window and guard stability"; policy.md:78.
func TestADrainIgnoresTheCutoffAndTheQuietWindow(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, oldAge)))

	// At process start the lane would escalate these 7 h rows old, and hold the
	// queue quiet and its guards unsteady.
	r, _ := drained(t.Context(), f, draining(f, lane.Transfer, 10))
	if got := since(f, "MergeDLQTasks"); !slices.Equal(got, []time.Duration{0}) || r.Reason != lane.DrainThrough {
		t.Errorf("merges at %v, reason %q; want one at start and reason through", got, r.Reason)
	}
}

// execute.md:127: "Re-runnable. Min is its progress: interrupt it at any point and run it again. A job left running by the interrupted run is foreign to the new one and waited out"; execute.md:145: "SIGTERM | No new action. A running job keeps running server-side"; execute.md:239, test 14.
func TestAnInterruptedDrainLeavesItsJobRunningAndARerunWaitsItOut(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 1000, activity, freshAge)))
	f.jobs = []jobPlan{{runs: 4 * time.Minute}}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	f.clock.stopAt, f.clock.stop = now.Add(time.Minute), stop

	r, jobs := drained(ctx, f, draining(f, lane.Transfer, 1000))
	if r.Reason != lane.DrainInterrupted || len(jobs) != 0 {
		t.Errorf("reason %q with %d job outcomes, want interrupted and none", r.Reason, len(jobs))
	}
	if merges, cancels := len(f.seen("MergeDLQTasks")), len(f.seen("CancelDLQJob")); merges != 1 || cancels != 0 {
		t.Errorf("%d merges and %d cancels, want one job, left running", merges, cancels)
	}
	for _, c := range f.calls {
		if !c.at.Before(f.clock.stopAt) {
			t.Errorf("%s %v after the interrupt, want no calls", c.method, c.at.Sub(f.clock.stopAt))
		}
	}

	f.calls, f.clock.stop = nil, nil
	r, jobs = drained(t.Context(), f, draining(f, lane.Transfer, 1000))
	if got, want := since(f, "DescribeLatestJob"), []time.Duration{time.Minute, 6 * time.Minute}; !slices.Equal(got, want) {
		t.Errorf("re-run pre-checks at %v, want %v: the job left running is waited out", got, want)
	}
	if want := []outcome{{merge(lane.Transfer, 501, 1000, 500), lane.ResultOK}}; !slices.Equal(jobs, want) || len(f.seen("CancelDLQJob")) != 0 {
		t.Errorf("re-run jobs = %+v with %d cancels, want %+v and no cancel", jobs, len(f.seen("CancelDLQJob")), want)
	}
	if want := (lane.DrainReport{Category: lane.Transfer, Through: 1000, Min: 1001, Jobs: 1, Reason: lane.DrainThrough}); !reflect.DeepEqual(r, want) {
		t.Errorf("re-run report = %+v, want %+v", r, want)
	}
}
