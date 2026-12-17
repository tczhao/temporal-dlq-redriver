package lane_test

import (
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
)

var now = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

const (
	freshAge = time.Hour
	oldAge   = 7 * time.Hour
	month    = 30 * 24 * time.Hour

	activity      = lane.TransferActivityTask
	userTimer     = lane.UserTimer
	retryTimer    = lane.ActivityRetryTimer
	deleteHistory = lane.DeleteHistoryEvent
	visStart      = lane.VisibilityStartExecution
)

var (
	runA = lane.RunKey{NamespaceID: "ns", WorkflowID: "wf-a", RunID: "run-a"}
	runB = lane.RunKey{NamespaceID: "ns", WorkflowID: "wf-b", RunID: "run-b"}
	runC = lane.RunKey{NamespaceID: "ns", WorkflowID: "wf-c", RunID: "run-c"}
	runD = lane.RunKey{NamespaceID: "ns", WorkflowID: "wf-d", RunID: "run-d"}
	runE = lane.RunKey{NamespaceID: "ns", WorkflowID: "wf-e", RunID: "run-e"}
)

type decideCase struct {
	name string
	in   lane.Input
	want lane.Plan
}

func check(t *testing.T, cases []decideCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := lane.Decide(c.in); !reflect.DeepEqual(got, c.want) {
				t.Errorf("Decide() =\n%+v\nwant\n%+v", got, c.want)
			}
		})
	}
}

func TestDecideWalk(t *testing.T) {
	front := fronted(lane.Transfer, row(1, activity, freshAge), 10)
	check(t, []decideCase{
		// policy.md test 1
		{name: "no queues: nothing", in: input(), want: lane.Plan{}},
		{
			name: "an empty queue: nothing",
			in:   input(with(queue(lane.Transfer), func(q *lane.Queue) { q.Min, q.Last = 11, 10 })),
			want: lane.Plan{},
		},
		{
			// spec: "1. No rows: nothing." Read as covering out-of-scope queues too: an empty one escalates nothing.
			name: "an empty out-of-scope queue: nothing",
			in:   input(outOfScope(lane.Category(7), "outbound", 0)),
			want: lane.Plan{},
		},
		// policy.md test 2
		{
			name: "only the cached front, fresh, quiet, guards clean: candidate, never a merge",
			in:   input(front),
			want: lane.Plan{Action: candidate(lane.Transfer)},
		},
		{
			name: "the same queue with its range read: merge from min to last",
			in:   input(with(front, func(q *lane.Queue) { q.Range = rows(1, 10, activity, freshAge) })),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)},
		},
		// policy.md test 3
		{
			name: "rows with an id above last are ignored",
			in: input(with(ranged(lane.Transfer, rows(1, 12, activity, freshAge)), func(q *lane.Queue) {
				q.Last, q.Count = 10, 10
			})),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)},
		},
		// policy.md test 4
		{
			name: "rows counted but none read: hold read",
			in:   input(with(queue(lane.Transfer), func(q *lane.Queue) { q.Min, q.Last, q.Count = 1, 5, 5 })),
			want: lane.Plan{Holds: holds("transfer", lane.HoldRead)},
		},
		{
			// spec: "| `ReadFailures >= 3` at the current min | Escalate `odd` with its row count |". A queue that escalates cannot act, so no hold is reported for it (see test 31).
			name: "three read failures at the current min: escalate odd with the row count",
			in: input(with(queue(lane.Transfer), func(q *lane.Queue) {
				q.Min, q.Last, q.Count, q.ReadFailures = 1, 5, 5, 3
			})),
			want: lane.Plan{Escalations: escalate("transfer", lane.EscalateOdd, 5)},
		},
		// policy.md test 5
		{
			name: "a visibility time in the future counts as age 0: fresh",
			in:   input(ranged(lane.Transfer, []lane.Row{row(1, activity, -oldAge)})),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 1, 1)},
		},
		// policy.md test 6
		{
			name: "more than 500 rows: max is the 500th row",
			in:   input(ranged(lane.Transfer, rows(1, 600, activity, freshAge))),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 500, 500)},
		},
		{
			// spec: "| Rows before the stop | Merge `[Min, Max]`". Min is the queue's min even when rows above it are gone.
			name: "ids above min missing: max is still the 500th row read",
			in: input(with(ranged(lane.Transfer, rows(101, 700, activity, freshAge)), func(q *lane.Queue) {
				q.Min, q.Count = 1, 700
			})),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 600, 500)},
		},
		// policy.md test 7
		{
			name: "an old transfer row mid-range: merge stops one below it",
			in:   input(ranged(lane.Transfer, replaced(rows(1, 10, activity, freshAge), row(5, activity, oldAge)))),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 4, 4)},
		},
		{
			name: "an old transfer row at the front: escalate old with the row count",
			in:   input(fronted(lane.Transfer, row(1, activity, oldAge), 10)),
			want: lane.Plan{Escalations: escalate("transfer", lane.EscalateOld, 10)},
		},
		// policy.md test 8
		{
			name: "visibility rows of any age merge",
			in: input(ranged(lane.Visibility, []lane.Row{
				row(1, lane.VisibilityStartExecution, month),
				row(2, lane.VisibilityUpsertExecution, month),
				row(3, lane.VisibilityCloseExecution, month),
				row(4, lane.VisibilityDeleteExecution, month),
			})),
			want: lane.Plan{Action: merge(lane.Visibility, 1, 4, 4)},
		},
		{
			name: "an old cleanup row merges and an old user timer after it stops the merge",
			in: input(ranged(lane.Timer, []lane.Row{
				row(1, deleteHistory, oldAge),
				row(2, userTimer, oldAge),
				row(3, userTimer, freshAge),
			})),
			want: lane.Plan{Action: mergeCleanup(lane.Timer, 1, 1, 1)},
		},
		// policy.md test 9
		{
			name: "150 cleanup rows from min: max is the row before the 101st, cleanup set",
			in:   input(ranged(lane.Timer, rows(1, 150, deleteHistory, oldAge))),
			want: lane.Plan{Action: mergeCleanup(lane.Timer, 1, 100, 100)},
		},
		// policy.md test 10
		{
			name: "one cleanup row at min+400 among 600 fresh rows: max is min+499, cleanup set",
			in:   input(ranged(lane.Timer, replaced(rows(1, 600, userTimer, freshAge), row(401, deleteHistory, freshAge)))),
			want: lane.Plan{Action: mergeCleanup(lane.Timer, 1, 500, 500)},
		},
		{
			name: "an old user timer at min+400 and a cleanup row at min+401: max is min+399, no cleanup",
			in: input(ranged(lane.Timer, replaced(rows(1, 600, userTimer, freshAge),
				row(401, userTimer, oldAge), row(402, deleteHistory, freshAge)))),
			want: lane.Plan{Action: merge(lane.Timer, 1, 400, 400)},
		},
		// policy.md test 11
		{
			name: "an undecodable row mid-range: merge stops below it",
			in: input(ranged(lane.Transfer, replaced(rows(1, 10, activity, freshAge),
				with(row(4, activity, freshAge), func(r *lane.Row) { r.Decodable = false })))),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 3, 3)},
		},
		{
			name: "an unknown task type mid-range: merge stops below it",
			in:   input(ranged(lane.Transfer, replaced(rows(1, 10, activity, freshAge), row(4, "STATE_MACHINE_OUTBOUND", freshAge)))),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 3, 3)},
		},
		{
			name: "a task type of another category mid-range: merge stops below it",
			in:   input(ranged(lane.Transfer, replaced(rows(1, 10, activity, freshAge), row(4, userTimer, freshAge)))),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 3, 3)},
		},
		{
			name: "a row whose namespace is not found mid-range: merge stops below it",
			in: input(ranged(lane.Transfer, replaced(rows(1, 10, activity, freshAge),
				with(row(4, activity, freshAge), func(r *lane.Row) { r.NamespaceFound = false })))),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 3, 3)},
		},
		{
			name: "an odd row at the front: escalate odd with the row count",
			in: input(fronted(lane.Transfer,
				with(row(1, activity, freshAge), func(r *lane.Row) { r.NamespaceFound = false }), 10)),
			want: lane.Plan{Escalations: escalate("transfer", lane.EscalateOdd, 10)},
		},
		{
			name: "an out-of-scope queue: escalate odd with its row count",
			in:   input(outOfScope(lane.Category(7), "outbound", 7)),
			want: lane.Plan{Escalations: escalate("outbound", lane.EscalateOdd, 7)},
		},
		{
			name: "an out-of-scope transfer queue with fresh rows: escalate odd, never merge",
			in: input(with(ranged(lane.Transfer, rows(1, 10, activity, freshAge)), func(q *lane.Queue) {
				q.Name, q.InScope = "transfer-remote", false
			})),
			want: lane.Plan{Escalations: escalate("transfer-remote", lane.EscalateOdd, 10)},
		},
	})
}

func TestDecideRepeats(t *testing.T) {
	check(t, []decideCase{
		// policy.md test 12
		{
			name: "a merged run with a transfer row above last: refresh that run, no merge",
			in: remembering(runA, entry(lane.Merged, 2*time.Hour, 3*time.Hour),
				ranged(lane.Transfer, replaced(rows(101, 105, activity, freshAge), of(runA, row(103, activity, freshAge))))),
			want: lane.Plan{Action: refresh(lane.Transfer, runA)},
		},
		// policy.md test 13
		{
			name: "a merged run re-parking in the timer queue above its timer last: refresh",
			in: remembering(runA, entry(lane.Merged, 2*time.Hour, 3*time.Hour),
				ranged(lane.Timer, replaced(rows(51, 53, retryTimer, freshAge), of(runA, row(51, retryTimer, freshAge))))),
			want: lane.Plan{Action: refresh(lane.Timer, runA)},
		},
		// policy.md test 14
		{
			name: "a merged run's rows at or below last are not a repeat",
			in: remembering(runA, entry(lane.Merged, 2*time.Hour, 3*time.Hour),
				ranged(lane.Transfer, replaced(rows(91, 100, activity, freshAge),
					of(runA, row(95, activity, freshAge)), of(runA, row(100, activity, freshAge))))),
			want: lane.Plan{Action: merge(lane.Transfer, 91, 100, 10)},
		},
		// policy.md test 15
		{
			name: "a merged run parked again in visibility mid-range: merge stops below it",
			in: remembering(runA, entry(lane.Merged, 2*time.Hour, 3*time.Hour),
				ranged(lane.Visibility, replaced(rows(31, 35, visStart, freshAge), of(runA, row(33, visStart, freshAge))))),
			want: lane.Plan{Action: merge(lane.Visibility, 31, 32, 2)},
		},
		{
			name: "a merged run parked again in visibility at the front: escalate repeat",
			in: remembering(runA, entry(lane.Merged, 2*time.Hour, 3*time.Hour),
				fronted(lane.Visibility, of(runA, row(31, visStart, freshAge)), 5)),
			want: lane.Plan{Escalations: escalate("visibility", lane.EscalateRepeat, 5)},
		},
		// policy.md test 16
		{
			name: "a re-parked transfer row of a merged run due past the cutoff mid-range: merge stops below it",
			in: remembering(runA, entry(lane.Merged, 2*time.Hour, oldAge),
				ranged(lane.Transfer, replaced(rows(101, 105, activity, freshAge), of(runA, row(103, activity, freshAge))))),
			want: lane.Plan{Action: merge(lane.Transfer, 101, 102, 2)},
		},
		{
			name: "a re-parked transfer row of a merged run due past the cutoff at the front: escalate old",
			in: remembering(runA, entry(lane.Merged, 2*time.Hour, oldAge),
				fronted(lane.Transfer, of(runA, row(101, activity, freshAge)), 5)),
			want: lane.Plan{Escalations: escalate("transfer", lane.EscalateOld, 5)},
		},
		// policy.md test 17
		{
			name: "a refreshed run's old transfer rows at or below last merge",
			in: remembering(runA, entry(lane.Refreshed, time.Hour, oldAge),
				ranged(lane.Transfer, replaced(rows(96, 100, activity, freshAge), of(runA, row(97, activity, 2*24*time.Hour))))),
			want: lane.Plan{Action: merge(lane.Transfer, 96, 100, 5)},
		},
		{
			name: "a refreshed run's old timer rows at or below last merge",
			in: remembering(runA, entry(lane.Refreshed, time.Hour, oldAge),
				ranged(lane.Timer, replaced(rows(46, 50, userTimer, freshAge), of(runA, row(46, userTimer, 2*24*time.Hour))))),
			want: lane.Plan{Action: merge(lane.Timer, 46, 50, 5)},
		},
		{
			name: "a refreshed run with a newer timer row: merge stops below it",
			in: remembering(runA, entry(lane.Refreshed, time.Hour, oldAge),
				ranged(lane.Timer, replaced(rows(51, 55, userTimer, freshAge), of(runA, row(53, userTimer, freshAge))))),
			want: lane.Plan{Action: merge(lane.Timer, 51, 52, 2)},
		},
		{
			name: "a refreshed run with a newer visibility row at the front: escalate repeat",
			in: remembering(runA, entry(lane.Refreshed, time.Hour, oldAge),
				fronted(lane.Visibility, of(runA, row(31, visStart, freshAge)), 5)),
			want: lane.Plan{Escalations: escalate("visibility", lane.EscalateRepeat, 5)},
		},
		{
			name: "a refresh-failed run's row at or below last: merge stops below it",
			in: remembering(runB, entry(lane.RefreshFailed, time.Hour, oldAge),
				ranged(lane.Transfer, replaced(rows(91, 95, activity, freshAge), of(runB, row(93, activity, freshAge))))),
			want: lane.Plan{Action: merge(lane.Transfer, 91, 92, 2)},
		},
		// policy.md test 18
		{
			name: "a row both old and of a refresh-failed run: escalate repeat, not old",
			in: remembering(runB, entry(lane.RefreshFailed, time.Hour, oldAge),
				fronted(lane.Transfer, of(runB, row(91, activity, oldAge)), 5)),
			want: lane.Plan{Escalations: escalate("transfer", lane.EscalateRepeat, 5)},
		},
		// policy.md test 19
		{
			name: "a repeat entry over 24 h old is ignored",
			in: remembering(runB, entry(lane.RefreshFailed, 25*time.Hour, oldAge),
				ranged(lane.Transfer, replaced(rows(91, 95, activity, freshAge), of(runB, row(93, activity, freshAge))))),
			want: lane.Plan{Action: merge(lane.Transfer, 91, 95, 5)},
		},
		{
			name: "a repeat entry exactly 24 h old is expired too",
			in: remembering(runB, entry(lane.RefreshFailed, 24*time.Hour, oldAge),
				ranged(lane.Transfer, replaced(rows(91, 95, activity, freshAge), of(runB, row(93, activity, freshAge))))),
			want: lane.Plan{Action: merge(lane.Transfer, 91, 95, 5)},
		},
	})
}

// policy.md test 20
func TestRecordMerge(t *testing.T) {
	build := func() lane.Input {
		in := input(
			ranged(lane.Transfer, []lane.Row{
				of(runA, row(1, activity, 3*time.Hour)),
				of(runB, row(2, activity, oldAge)),
				of(runA, row(3, activity, time.Hour)),
				of(runC, row(4, activity, freshAge)),
				of(runD, row(5, activity, freshAge)),
				of(runE, row(6, activity, freshAge)),
			}),
			fronted(lane.Timer, row(41, userTimer, freshAge), 10),
			fronted(lane.Visibility, row(21, visStart, freshAge), 10),
			outOfScope(lane.Category(7), "outbound", 70),
		)
		in.Repeat = map[lane.RunKey]lane.RepeatEntry{
			runB: entry(lane.Refreshed, time.Hour, oldAge),
			runC: entry(lane.Merged, 25*time.Hour, 26*time.Hour),
			runD: entry(lane.Merged, 2*time.Hour, 3*time.Hour),
		}
		return in
	}
	// spec: "Table tests through the public `Decide`, and through the repeat-map update after an outcome". The update is RecordMerge; At is the outcome time it is given, per execute.md "{merged, now, Last of every in-scope queue, OldestDue}".
	done := now.Add(3 * time.Minute)
	last := map[lane.Category]int64{lane.Transfer: 6, lane.Timer: 50, lane.Visibility: 30}
	want := map[lane.RunKey]lane.RepeatEntry{
		runA: {Kind: lane.Merged, At: done, Last: last, OldestDue: now.Add(-3 * time.Hour)},
		runB: entry(lane.Refreshed, time.Hour, oldAge),
		runC: {Kind: lane.Merged, At: done, Last: last, OldestDue: now.Add(-freshAge)},
		runD: entry(lane.Merged, 2*time.Hour, 3*time.Hour),
	}

	in := build()
	got := lane.RecordMerge(in, merge(lane.Transfer, 1, 5, 5), done)
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RecordMerge() =\n%+v\nwant\n%+v", got, want)
	}
	if !reflect.DeepEqual(in, build()) {
		t.Errorf("RecordMerge changed its input")
	}
}

func TestDecideMergeFailures(t *testing.T) {
	check(t, []decideCase{
		// policy.md test 21
		{
			name: "two failures with min at or below the failed max: escalate merge-failed with the row count",
			in: input(with(ranged(lane.Transfer, rows(1, 10, activity, freshAge)), func(q *lane.Queue) {
				q.Failures, q.FailedMax = 2, 10
			})),
			want: lane.Plan{Escalations: escalate("transfer", lane.EscalateMergeFailed, 10)},
		},
		{
			name: "two failures with min past the failed max: merge",
			in: input(with(ranged(lane.Transfer, rows(11, 20, activity, freshAge)), func(q *lane.Queue) {
				q.Failures, q.FailedMax = 2, 10
			})),
			want: lane.Plan{Action: merge(lane.Transfer, 11, 20, 10)},
		},
		// policy.md test 22
		{
			name: "a refresh candidate in a merge-failed queue: no refresh, merge-failed reported",
			in: with(refreshable(), func(in *lane.Input) {
				in.Queues[0].Failures, in.Queues[0].FailedMax = 2, 105
			}),
			want: lane.Plan{Escalations: escalate("transfer", lane.EscalateMergeFailed, 5)},
		},
		{
			name: "a refresh candidate before notBefore: no refresh, hold job",
			in:   with(refreshable(), func(in *lane.Input) { in.Queues[0].NotBefore = now.Add(2 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldJob)},
		},
	})
}

func TestDecideHolds(t *testing.T) {
	check(t, []decideCase{
		// policy.md test 23
		{
			name: "a server version outside the tested range: hold version",
			in:   with(ready(), func(in *lane.Input) { in.VersionOK = false }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldVersion)},
		},
		{
			name: "a write denied 9 min ago: hold access",
			in:   with(ready(), func(in *lane.Input) { in.LastDenied = now.Add(-9 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldAccess)},
		},
		{
			name: "a write denied a quiet window ago: the merge runs",
			in:   with(ready(), func(in *lane.Input) { in.LastDenied = now.Add(-10 * time.Minute) }),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)},
		},
		{
			name: "a drain holds access too",
			in:   with(drain(10, ranged(lane.Transfer, rows(1, 10, activity, oldAge))), func(in *lane.Input) { in.LastDenied = now.Add(-9 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldAccess)},
		},
		{
			name: "before notBefore: hold job",
			in:   with(ready(), func(in *lane.Input) { in.Queues[0].NotBefore = now.Add(time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldJob)},
		},
		{
			name: "before the cleanup pause ends: hold pace",
			in:   with(ready(), func(in *lane.Input) { in.Queues[0].PaceUntil = now.Add(time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldPace)},
		},
		{
			name: "a park within the quiet window: hold quiet",
			in:   with(ready(), func(in *lane.Input) { in.Queues[0].LastMovedAt = now.Add(-5 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldQuiet)},
		},
		{
			// spec: "| `read` | the queue's last GetDLQTasks failed, or `Count > 0` with no rows read |". A failed last read shows as ReadFailures above 0.
			name: "a failed range read: hold read",
			in: with(ready(), func(in *lane.Input) {
				in.Queues[0].Range = nil
				in.Queues[0].ReadFailures = 1
			}),
			want: lane.Plan{Holds: holds("transfer", lane.HoldRead)},
		},
		{
			name: "G1 bad now: hold history",
			in: with(ready(), func(in *lane.Input) {
				in.Guards.History.OK, in.Guards.History.LastBad = false, now
			}),
			want: lane.Plan{Holds: holds("transfer", lane.HoldHistory)},
		},
		{
			name: "G1 unknown now: hold history",
			in:   with(ready(), func(in *lane.Input) { in.Guards.History.ReadAt = now.Add(-5 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldHistory)},
		},
		{
			name: "G3 at 0 for a merge: hold matching",
			in: with(ready(), func(in *lane.Input) {
				in.Guards.Matching.OK, in.Guards.Matching.LastBad = false, now
			}),
			want: lane.Plan{Holds: holds("transfer", lane.HoldMatching)},
		},
		{
			name: "G3 at 0 for a refresh: hold matching",
			in: with(refreshable(), func(in *lane.Input) {
				in.Guards.Matching.OK, in.Guards.Matching.LastBad = false, now
			}),
			want: lane.Plan{Holds: holds("transfer", lane.HoldMatching)},
		},
		{
			name: "G4 at 0 for a merge: hold worker",
			in: with(ready(), func(in *lane.Input) {
				in.Guards.Worker.OK, in.Guards.Worker.LastBad = false, now
			}),
			want: lane.Plan{Holds: holds("transfer", lane.HoldWorker)},
		},
		{
			// spec: "Every hold that applies is reported, and any one stops the actions it applies to". Read as reporting only the holds that stop the queue's own action; `worker` applies to "every merge".
			name: "G4 at 0 does not hold a refresh",
			in: with(refreshable(), func(in *lane.Input) {
				in.Guards.Worker.OK, in.Guards.Worker.LastBad = false, now
			}),
			want: lane.Plan{Action: refresh(lane.Transfer, runA)},
		},
		// policy.md test 24
		{
			name: "several holds at once on one queue: every reason is reported",
			in: with(input(fronted(lane.Transfer, row(1, activity, freshAge), 10)), func(in *lane.Input) {
				in.VersionOK = false
				in.LastDenied = now
				in.Queues[0].NotBefore = now.Add(time.Minute)
				in.Queues[0].PaceUntil = now.Add(time.Minute)
				in.Queues[0].LastMovedAt = now.Add(-time.Minute)
				in.Started = now.Add(-time.Minute)
				in.Queues[0].ReadFailures = 1
				everyGuard(in, func(g *lane.Guard) { g.OK, g.LastBad = false, now })
			}),
			want: lane.Plan{Holds: holds("transfer",
				lane.HoldVersion, lane.HoldAccess, lane.HoldJob, lane.HoldPace, lane.HoldQuiet, lane.HoldStartup,
				lane.HoldRead, lane.HoldHistory, lane.HoldMatching, lane.HoldWorker)},
		},
		// policy.md test 25
		{
			name: "a bad G1 reading 5 min ago holds a lane merge",
			in:   with(ready(), func(in *lane.Input) { in.Guards.History.LastBad = now.Add(-5 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldHistory)},
		},
		{
			name: "bad G3 and G4 readings 5 min ago hold a lane merge",
			in: with(ready(), func(in *lane.Input) {
				in.Guards.Matching.LastBad = now.Add(-5 * time.Minute)
				in.Guards.Worker.LastBad = now.Add(-5 * time.Minute)
			}),
			want: lane.Plan{Holds: holds("transfer", lane.HoldMatching, lane.HoldWorker)},
		},
		{
			name: "a reader call over 1 s 9 min ago holds a lane merge",
			in:   with(ready(), func(in *lane.Input) { in.Guards.LastSlowRead = now.Add(-9 * time.Minute) }),
			want: lane.Plan{Holds: holds("transfer", lane.HoldHistory)},
		},
		{
			name: "a drain uses the current reading and skips the cutoff and the quiet window",
			in: with(drain(10, ranged(lane.Transfer, rows(1, 10, activity, oldAge))), func(in *lane.Input) {
				in.Queues[0].LastMovedAt = now.Add(-time.Minute)
				everyGuard(in, func(g *lane.Guard) { g.LastBad = now.Add(-5 * time.Minute) })
				in.Guards.LastSlowRead = now.Add(-5 * time.Minute)
			}),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)},
		},
		// policy.md test 26
		{
			name: "a range page over 1 s this tick: hold history, no action this tick",
			in: with(input(
				ranged(lane.Transfer, rows(1, 10, activity, freshAge)),
				fronted(lane.Visibility, row(1, visStart, freshAge), 5),
			), func(in *lane.Input) { in.Guards.LastSlowRead = now }),
			want: lane.Plan{Holds: append(holds("transfer", lane.HoldHistory), holds("visibility", lane.HoldHistory)...)},
		},
		// policy.md test 27
		{
			name: "guards read last tick but not this tick: not unknown",
			in: with(ready(), func(in *lane.Input) {
				everyGuard(in, func(g *lane.Guard) { g.ReadAt = now.Add(-30 * time.Second) })
			}),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)},
		},
		{
			name: "guards with no reading for 2 ticks: unknown, held",
			in: with(ready(), func(in *lane.Input) {
				everyGuard(in, func(g *lane.Guard) { g.ReadAt = now.Add(-time.Minute) })
			}),
			want: lane.Plan{Holds: holds("transfer", lane.HoldHistory, lane.HoldMatching, lane.HoldWorker)},
		},
		// policy.md test 31
		{
			// spec: "An escalation is reported even while a hold applies." Holds are reported for queues that could act; a queue stopped at its front reports its escalation only.
			name: "an escalation is reported while a hold applies",
			in: with(input(
				fronted(lane.Transfer, row(1, activity, oldAge), 5),
				fronted(lane.Visibility, row(1, visStart, freshAge), 3),
			), func(in *lane.Input) { in.Guards.History.OK, in.Guards.History.LastBad = false, now }),
			want: lane.Plan{
				Escalations: escalate("transfer", lane.EscalateOld, 5),
				Holds:       holds("visibility", lane.HoldHistory),
			},
		},
	})
}

func TestDecideCandidates(t *testing.T) {
	check(t, []decideCase{
		// policy.md test 28
		{
			name: "an exempt visibility front 30 d old and a transfer front 2 h old: the transfer queue is the candidate",
			in: input(
				fronted(lane.Visibility, row(1, visStart, month), 5),
				fronted(lane.Transfer, row(1, activity, 2*time.Hour), 5),
			),
			want: lane.Plan{Action: candidate(lane.Transfer)},
		},
		{
			name: "non-exempt fronts: the oldest front first",
			in: input(
				fronted(lane.Transfer, row(1, activity, time.Hour), 5),
				fronted(lane.Timer, row(1, userTimer, 3*time.Hour), 5),
			),
			want: lane.Plan{Action: candidate(lane.Timer)},
		},
		{
			name: "fronts of equal age: the lowest category first",
			in: input(
				fronted(lane.Timer, row(1, userTimer, 2*time.Hour), 5),
				fronted(lane.Transfer, row(1, activity, 2*time.Hour), 5),
			),
			want: lane.Plan{Action: candidate(lane.Transfer)},
		},
		{
			// spec: "From a queue's cached front alone (no range read yet), `Decide` returns `Candidate` for that queue, never a merge." Read as never a refresh either: the refresh comes from the range read.
			name: "a front that is a run to refresh goes first, as a candidate",
			in: remembering(runA, entry(lane.Merged, 2*time.Hour, 3*time.Hour),
				fronted(lane.Transfer, row(1, activity, 3*time.Hour), 5),
				fronted(lane.Timer, of(runA, row(51, userTimer, 10*time.Minute)), 5),
			),
			want: lane.Plan{Action: candidate(lane.Timer)},
		},
		// policy.md test 29
		{
			name: "the first queue in order held quiet, the second ready: the second acts",
			in: input(
				with(fronted(lane.Transfer, row(1, activity, 3*time.Hour), 5), func(q *lane.Queue) {
					q.LastMovedAt = now.Add(-time.Minute)
				}),
				fronted(lane.Timer, row(1, userTimer, time.Hour), 5),
			),
			want: lane.Plan{Action: candidate(lane.Timer), Holds: holds("transfer", lane.HoldQuiet)},
		},
		{
			name: "the first candidate's range read failed: the next one acts in the same tick",
			in: input(
				with(fronted(lane.Transfer, row(1, activity, 3*time.Hour), 5), func(q *lane.Queue) { q.ReadFailures = 1 }),
				ranged(lane.Timer, rows(1, 5, userTimer, time.Hour)),
			),
			want: lane.Plan{Action: merge(lane.Timer, 1, 5, 5), Holds: holds("transfer", lane.HoldRead)},
		},
	})
}

func TestDecideDrain(t *testing.T) {
	check(t, []decideCase{
		// policy.md test 30
		{
			// spec: "an odd row ends the drain and is reported". Reported as an `odd` escalation with the queue's row count, the form every other escalation takes.
			name: "drain with an odd row mid-range: max is the row before it, the odd row reported",
			in: drain(10, ranged(lane.Transfer, replaced(rows(1, 10, activity, oldAge),
				with(row(6, activity, oldAge), func(r *lane.Row) { r.NamespaceFound = false })))),
			want: lane.Plan{
				Action:      merge(lane.Transfer, 1, 5, 5),
				Escalations: escalate("transfer", lane.EscalateOdd, 10),
			},
		},
		{
			name: "drain through above last: max is at most last",
			in: drain(50, with(ranged(lane.Transfer, rows(1, 12, activity, oldAge)), func(q *lane.Queue) {
				q.Last, q.Count = 10, 10
			})),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 10, 10)},
		},
		{
			name: "drain through below last: max is at most through",
			in:   drain(5, ranged(lane.Transfer, rows(1, 10, activity, oldAge))),
			want: lane.Plan{Action: merge(lane.Transfer, 1, 5, 5)},
		},
	})
}

// policy.md test 32
func TestDecideIsPure(t *testing.T) {
	build := func() lane.Input {
		return remembering(runA, entry(lane.Merged, 2*time.Hour, 3*time.Hour),
			ranged(lane.Transfer, replaced(rows(96, 105, activity, freshAge),
				of(runA, row(98, activity, freshAge)), row(103, activity, oldAge))),
			fronted(lane.Visibility, row(31, visStart, freshAge), 4),
		)
	}
	want := lane.Plan{Action: merge(lane.Transfer, 96, 102, 7)}
	for _, c := range []struct {
		name  string
		build func() lane.Input
	}{
		{"rows in id order", build},
		{"rows shuffled", func() lane.Input {
			in := build()
			slices.Reverse(in.Queues[0].Range)
			return in
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := c.build()
			for range 2 {
				if got := lane.Decide(in); !reflect.DeepEqual(got, want) {
					t.Errorf("Decide() =\n%+v\nwant\n%+v", got, want)
				}
			}
			if !reflect.DeepEqual(in, c.build()) {
				t.Errorf("Decide changed its input")
			}
		})
	}
}

func row(id int64, typ lane.TaskType, age time.Duration) lane.Row {
	return lane.Row{
		ID:             id,
		Type:           typ,
		Run:            lane.RunKey{NamespaceID: "ns", WorkflowID: fmt.Sprintf("wf-%d", id), RunID: "run"},
		VisibilityTime: now.Add(-age),
		Decodable:      true,
		NamespaceFound: true,
	}
}

func rows(from, to int64, typ lane.TaskType, age time.Duration) []lane.Row {
	var rs []lane.Row
	for id := from; id <= to; id++ {
		rs = append(rs, row(id, typ, age))
	}
	return rs
}

func replaced(rs []lane.Row, by ...lane.Row) []lane.Row {
	out := slices.Clone(rs)
	for _, r := range by {
		out[slices.IndexFunc(out, func(o lane.Row) bool { return o.ID == r.ID })] = r
	}
	return out
}

func of(run lane.RunKey, r lane.Row) lane.Row {
	r.Run = run
	return r
}

func with[T any](v T, change func(*T)) T {
	change(&v)
	return v
}

func queue(c lane.Category) lane.Queue {
	return lane.Queue{
		Name:        map[lane.Category]string{lane.Transfer: "transfer", lane.Timer: "timer", lane.Visibility: "visibility"}[c],
		Category:    c,
		InScope:     true,
		LastMovedAt: now.Add(-time.Hour),
	}
}

func ranged(c lane.Category, rs []lane.Row) lane.Queue {
	q := queue(c)
	q.Min, q.Last, q.Count = rs[0].ID, rs[len(rs)-1].ID, int64(len(rs))
	front := rs[0]
	q.Front = &front
	q.Range = rs
	return q
}

func fronted(c lane.Category, front lane.Row, count int64) lane.Queue {
	q := queue(c)
	q.Min, q.Last, q.Count = front.ID, front.ID+count-1, count
	q.Front = &front
	return q
}

func outOfScope(c lane.Category, name string, count int64) lane.Queue {
	q := queue(c)
	q.Name, q.InScope = name, false
	q.Min, q.Last, q.Count = 1, count, count
	return q
}

func input(qs ...lane.Queue) lane.Input {
	g := lane.Guard{OK: true, ReadAt: now, LastBad: now.Add(-time.Hour)}
	return lane.Input{
		Now:       now,
		Queues:    qs,
		Guards:    lane.Guards{History: g, Matching: g, Worker: g},
		VersionOK: true,
		Config: lane.Config{
			Tick:         30 * time.Second,
			Cutoff:       6 * time.Hour,
			Quiet:        10 * time.Minute,
			JobRows:      500,
			CleanupRows:  100,
			RepeatWindow: 24 * time.Hour,
		},
	}
}

func remembering(run lane.RunKey, e lane.RepeatEntry, qs ...lane.Queue) lane.Input {
	in := input(qs...)
	in.Repeat = map[lane.RunKey]lane.RepeatEntry{run: e}
	return in
}

func drain(through int64, qs ...lane.Queue) lane.Input {
	in := input(qs...)
	in.Drain, in.Through = true, through
	return in
}

func ready() lane.Input {
	return input(ranged(lane.Transfer, rows(1, 10, activity, freshAge)))
}

func refreshable() lane.Input {
	return remembering(runA, entry(lane.Merged, 2*time.Hour, 3*time.Hour),
		ranged(lane.Transfer, replaced(rows(101, 105, activity, freshAge), of(runA, row(101, activity, freshAge)))))
}

func everyGuard(in *lane.Input, change func(*lane.Guard)) {
	change(&in.Guards.History)
	change(&in.Guards.Matching)
	change(&in.Guards.Worker)
}

func entry(kind lane.RepeatKind, at, oldestDue time.Duration) lane.RepeatEntry {
	return lane.RepeatEntry{
		Kind:      kind,
		At:        now.Add(-at),
		Last:      map[lane.Category]int64{lane.Transfer: 100, lane.Timer: 50, lane.Visibility: 30},
		OldestDue: now.Add(-oldestDue),
	}
}

func merge(c lane.Category, from, to int64, n int) lane.Action {
	return lane.Action{Kind: lane.Merge, Category: c, Min: from, Max: to, Rows: n}
}

func mergeCleanup(c lane.Category, from, to int64, n int) lane.Action {
	a := merge(c, from, to, n)
	a.Cleanup = true
	return a
}

func refresh(c lane.Category, run lane.RunKey) lane.Action {
	return lane.Action{Kind: lane.Refresh, Category: c, Run: run}
}

func candidate(c lane.Category) lane.Action {
	return lane.Action{Kind: lane.Candidate, Category: c}
}

func escalate(q string, reason lane.EscalationReason, n int64) []lane.Escalation {
	return []lane.Escalation{{Queue: q, Reason: reason, Rows: n}}
}

func holds(q string, reasons ...lane.HoldReason) []lane.Hold {
	var hs []lane.Hold
	for _, r := range reasons {
		hs = append(hs, lane.Hold{Queue: q, Reason: r})
	}
	return hs
}
