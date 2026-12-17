package lane_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
)

// policy.md:73: "| `startup` | `Now - Started < Quiet`: the lane has not yet watched the guards for a full quiet window | lane actions in that queue |".
func TestDecideStartup(t *testing.T) {
	check(t, []decideCase{
		{
			name: "a lane started 5 min ago: hold startup",
			in:   with(ready(), func(in *lane.Input) { in.Started = now.Add(-5 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldStartup)},
		},
		{
			name: "a refresh 5 min after start: hold startup",
			in:   with(refreshable(), func(in *lane.Input) { in.Started = now.Add(-5 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldStartup)},
		},
		{
			name: "a lane started a full quiet window ago: merge",
			in:   with(ready(), func(in *lane.Input) { in.Started = now.Add(-10 * time.Minute) }),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)},
		},
		{
			name: "a drain started a minute ago: merge",
			in: with(drain(10, ranged(lane.Transfer, rows(1, 10, activity, freshAge))), func(in *lane.Input) {
				in.Started = now.Add(-time.Minute)
			}),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)},
		},
	})
}

// flow.md:153: "Guards start unread, so a guard hold after a start means a bad or missing reading"; flow.md:20: a fresh lane on a healthy cluster shows what it waits for, not guards it never read bad.
func TestAFreshLaneOnAHealthyClusterHoldsQuietAndStartupOnly(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	l := dryRun(f)
	if r := tick(t, l, f, 0); !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldQuiet, lane.HoldStartup)) {
		t.Errorf("first tick holds = %v, want quiet and startup", r.Plan.Holds)
	}
}

// policy.md:134: "After a start the guards are unread, not bad: a guard hold means a bad, missing or recent bad reading"; a bad reading during startup holds past it.
func TestABadGuardReadingAfterAStartHoldsPastStartup(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	l := dryRun(f)
	tick(t, l, f, 0)
	f.down[lane.HoldMatching] = true
	tick(t, l, f, 5*time.Minute)
	f.down = map[lane.HoldReason]bool{}
	if r := tick(t, l, f, 5*time.Minute); !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldMatching)) {
		t.Errorf("at 10 min holds = %v, want matching only", r.Plan.Holds)
	}
	if r := tick(t, l, f, 5*time.Minute); !reflect.DeepEqual(r.Plan.Action, merge(lane.Transfer, 1, 10, 10)) {
		t.Errorf("at 15 min action = %+v, want a merge", r.Plan.Action)
	}
}
