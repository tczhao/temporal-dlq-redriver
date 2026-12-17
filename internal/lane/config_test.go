package lane_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
)

// operate.md:35 and :40: `--job-deadline` and `--poll` are flags; execute.md:66: "The deadline is 5 min (`--job-deadline`) after the later of the job's StartTime and our first successful Describe".
func TestPollAndJobDeadlineFollowTheirFlags(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{}}
	o := options(f)
	o.Config.Poll, o.Config.JobDeadline = 10*time.Second, 2*time.Minute

	r := afterQuiet(t, lane.New(f, f, o), f)
	merged, cancelled := one(t, f, "MergeDLQTasks").at, one(t, f, "CancelDLQJob").at
	if r.Result != lane.ResultCancelled || cancelled.Sub(merged) != 2*time.Minute+10*time.Second {
		t.Errorf("%q, cancelled %v after the merge, want cancelled 2 min after the first Describe at 10 s", r.Result, cancelled.Sub(merged))
	}
	if polls := f.seen("DescribeDLQJob"); len(polls) == 0 || polls[0].at.Sub(merged) != 10*time.Second {
		t.Errorf("%d Describes, want the first 10 s after the merge", len(polls))
	}
}

// operate.md:37: `--cleanup-pause` is "Hold `pace` this long after a job holding such rows, whatever its outcome".
func TestTheCleanupPauseFollowsItsFlag(t *testing.T) {
	f := newFake(queued(lane.Timer, rows(1, 150, deleteHistory, oldAge)))
	o := options(f)
	o.Config.CleanupPause = time.Minute
	l := lane.New(f, f, o)

	afterQuiet(t, l, f)
	if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan.Holds, holds(timerQ, lane.HoldPace)) {
		t.Errorf("30 s after the job: holds %v, want pace", r.Plan.Holds)
	}
	tick(t, l, f, 30*time.Second)
	if n := len(f.seen("MergeDLQTasks")); n != 1 {
		t.Errorf("1 min after the job: %d merges, want 1", n)
	}
}

// operate.md:39: `--slow-read`: "A `Reader` call slower than this holds lane actions for the quiet window".
func TestTheSlowReadThresholdFollowsItsFlag(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 600, activity, freshAge)))
	o := options(f)
	o.Config.SlowRead = 2 * time.Second
	l := lane.New(f, f, o)
	tick(t, l, f, 0)

	f.delay["ListQueues"] = 1500 * time.Millisecond
	tick(t, l, f, 10*time.Minute)
	if n := len(f.seen("MergeDLQTasks")); n != 1 {
		t.Errorf("a 1.5 s ListQueues under a 2 s threshold: %d merges, want 1", n)
	}

	f.delay["ListQueues"] = 2500 * time.Millisecond
	if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldHistory)) {
		t.Errorf("a 2.5 s ListQueues: holds %v, want history", r.Plan.Holds)
	}
}

// operate.md:33: `--job-rows` is "Rows per merge job"; inspect.md:34: the range is read in pages of 100.
func TestJobRowsAbove500ReadMorePages(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 800, activity, freshAge)))
	o := options(f)
	o.Config.JobRows = 700

	afterQuiet(t, lane.New(f, f, o), f)
	if n := len(f.seen("GetDLQTasks")); n != 7 {
		t.Errorf("%d range pages, want 7 for 700 rows", n)
	}
	if m := one(t, f, "MergeDLQTasks").max; m != 700 {
		t.Errorf("merged up to %d, want the 700th row", m)
	}
}

// operate.md:43: "guards every 30 s during a job wait" is a constant, not the tick.
func TestGuardsDuringAJobWaitStayEvery30sWhateverTheTick(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	f.jobs = []jobPlan{{badAfter: 30 * time.Second}}
	o := options(f)
	o.Config.Tick = time.Minute

	r := afterQuiet(t, lane.New(f, f, o), f)
	merged, cancelled := one(t, f, "MergeDLQTasks").at, one(t, f, "CancelDLQJob").at
	if r.Result != lane.ResultCancelled || cancelled.Sub(merged) != 30*time.Second {
		t.Errorf("%q, cancelled %v after the merge, want cancelled at the bad reading 30 s in", r.Result, cancelled.Sub(merged))
	}
}
