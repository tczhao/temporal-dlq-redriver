package lane_test

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var unanswered = lane.RunKey{NamespaceID: "ns-unanswered", WorkflowID: "wf-unanswered", RunID: "run-unanswered"}

// lookupFails is the fake with GetNamespace failing Unavailable for one
// namespace and answering for the others.
type lookupFails struct {
	*fake
	id string
}

func (f lookupFails) GetNamespace(ctx context.Context, id string) (bool, error) {
	if id != f.id {
		return f.fake.GetNamespace(ctx, id)
	}
	_ = f.record(call{method: "GetNamespace"})
	return false, status.Error(codes.Unavailable, "")
}

// inspect.md:36: "A GetDLQTasks failure, a GetNamespace failure for a row it returned, or no rows while ListQueues counts some, holds only that queue (`read`); the other queues go on. ... Three in a row at the same min escalate that queue `odd`"; inspect.md:133, test 11.
func TestAFailingNamespaceLookupHoldsOnlyItsQueue(t *testing.T) {
	read := lane.Plan{Holds: holds(transferQ, lane.HoldRead)}
	odd := lane.Plan{Escalations: escalate(transferQ, lane.EscalateOdd, 5)}
	cases := []struct {
		name string
		row  int64 // the transfer row whose namespace lookup fails
		then []lane.Plan
	}{
		{"in the front read", 1, []lane.Plan{odd, odd}},
		{"in the range read", 3, []lane.Plan{read, odd}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(
				queued(lane.Transfer, replaced(rows(1, 5, activity, freshAge), of(unanswered, row(c.row, activity, freshAge)))),
				queued(lane.Timer, rows(1, 7, userTimer, freshAge)),
			)
			l := lane.New(lookupFails{f, unanswered.NamespaceID}, f, options(f))

			r := afterQuiet(t, l, f)
			if want := (lane.Plan{Action: merge(lane.Timer, 1, 7, 7), Holds: read.Holds}); !reflect.DeepEqual(r.Plan, want) || r.Result != lane.ResultOK {
				t.Errorf("at 10 min: plan %+v, result %q; want %+v ended ok", r.Plan, r.Result, want)
			}
			for i, want := range c.then {
				if r = tick(t, l, f, 30*time.Second); !reflect.DeepEqual(r.Plan, want) {
					t.Errorf("%v later: plan %+v, want %+v", time.Duration(i+1)*30*time.Second, r.Plan, want)
				}
			}
		})
	}
}

// inspect.md:36: "a GetDLQTasks or GetNamespace call that takes over 1 s, holds lane actions for 10 min".
func TestASlowNamespaceLookupHoldsLaneActions(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
	l := auto(f)
	tick(t, l, f, 0)

	f.delay["GetNamespace"] = 1200 * time.Millisecond
	r := tick(t, l, f, 10*time.Minute)
	if !reflect.DeepEqual(r.Plan.Holds, holds(transferQ, lane.HoldHistory)) || len(f.writes()) != 0 {
		t.Errorf("a 1.2 s GetNamespace: holds %v and writes %v, want hold history and no writes", r.Plan.Holds, f.writes())
	}
}

// execute.md:134: a drain is "Done ... on a failed read", and a failed GetNamespace for a row in its range is one.
func TestAFailingNamespaceLookupEndsADrainRead(t *testing.T) {
	f := newFake(queued(lane.Transfer, replaced(rows(1, 5, activity, freshAge), of(unanswered, row(3, activity, freshAge)))))

	r := lane.Drain(t.Context(), lookupFails{f, unanswered.NamespaceID}, f, draining(f, lane.Transfer, 5))
	if want := (lane.DrainReport{Category: lane.Transfer, Through: 5, Min: 1, Reason: lane.DrainReason(lane.HoldRead)}); !reflect.DeepEqual(r, want) || len(f.writes()) != 0 {
		t.Errorf("report = %+v with writes %v, want %+v and no writes", r, f.writes(), want)
	}
}
