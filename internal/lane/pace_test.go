package lane_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
)

// policy.md "Holds": the cleanup pause holds `pace`, a job that may not be
// ours holds `job`. Alert 5 leaves `pace` out, so a cleanup backlog draining
// at its designed pace never pages, and a foreign job still does.
func TestACleanupPauseHoldsPaceAndAForeignJobStillHoldsJob(t *testing.T) {
	f := newFake(queued(lane.Timer, rows(1, 150, deleteHistory, oldAge)))
	l := auto(f)

	if r := afterQuiet(t, l, f); r.Result != lane.ResultOK {
		t.Fatalf("cleanup job = %q, want ok", r.Result)
	}
	if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan.Holds, holds(timerQ, lane.HoldPace)) {
		t.Errorf("30 s after a cleanup job: holds %v, want pace", r.Plan.Holds)
	}

	f.latest = &lane.Job{State: lane.JobRunning, StartTime: f.clock.t}
	tick(t, l, f, 4*time.Minute+30*time.Second)
	if r := tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan.Holds, holds(timerQ, lane.HoldJob)) {
		t.Errorf("30 s after the pre-check met a running job: holds %v, want job", r.Plan.Holds)
	}
}

// execute.md "Drain": drain sleeps out `pace` as it sleeps out `job`. A
// cleanup job never described is held both ways, and drain sleeps until the
// later end.
func TestADrainSleepsOutAPaceHoldThatOutlastsAJobWait(t *testing.T) {
	f := newFake(queued(lane.Timer, rows(1, 150, deleteHistory, oldAge)))
	f.jobs = []jobPlan{{runs: 6 * time.Minute, fails: true, describes: func(time.Duration) bool { return false }}}
	o := draining(f, lane.Timer, 150)
	o.Config.CleanupPause = 8 * time.Minute

	r, jobs := drained(t.Context(), f, o)
	want := []outcome{
		{mergeCleanup(lane.Timer, 1, 100, 100), lane.ResultFailed},
		{mergeCleanup(lane.Timer, 1, 100, 100), lane.ResultOK},
		{mergeCleanup(lane.Timer, 101, 150, 50), lane.ResultOK},
	}
	if !slices.Equal(jobs, want) {
		t.Errorf("jobs =\n%+v\nwant\n%+v", jobs, want)
	}
	// The first job is never described, so it ends failed 5 min in: job until
	// 10 min, pace until 13 min. The second completes at its 15 s poll; pace
	// for 8 min after.
	if got, want := since(f, "MergeDLQTasks"), []time.Duration{0, 13 * time.Minute, 21*time.Minute + 15*time.Second}; !slices.Equal(got, want) {
		t.Errorf("merges at %v, want %v", got, want)
	}
	if want := (lane.DrainReport{Category: lane.Timer, Through: 150, Min: 151, Jobs: 3, Reason: lane.DrainThrough}); !reflect.DeepEqual(r, want) {
		t.Errorf("report = %+v, want %+v", r, want)
	}
}
