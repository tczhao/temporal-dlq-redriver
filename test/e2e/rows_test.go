//go:build e2e

package e2e

import (
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
)

// TestRepeatLadder is scenario 7. The transfer rows are copies of the seed's
// own row, so the refresh meets a real run.
func TestRepeatLadder(t *testing.T) {
	fresh(t)
	s := seed(t)
	visibility := row{run: newUUID()}
	p := startLane(t, laneFlags()...)
	s.plant(t, lane.Transfer, row{})
	s.plant(t, lane.Visibility, visibility)
	for _, c := range []string{"transfer", "visibility"} {
		p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": c, "result": "ok"})
	}

	s.plant(t, lane.Transfer, row{})
	s.plant(t, lane.Visibility, visibility)
	p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "refresh", "task_category": "transfer", "result": "ok"})
	p.waitLog(t, time.Minute, map[string]string{"msg": "escalation", "task_category": "visibility", "reason": "repeat"})

	s.plant(t, lane.Transfer, row{})
	p.waitLog(t, time.Minute, map[string]string{"msg": "escalation", "task_category": "transfer", "reason": "repeat"})
	if n := p.actions(t, "refresh", "ok"); n != 1 {
		t.Errorf("%v refreshes, want one", n)
	}
}

// TestAgeExemptionsAndCleanupPacing is scenario 8.
func TestAgeExemptionsAndCleanupPacing(t *testing.T) {
	fresh(t)
	s := seed(t)
	const cleanupPause = 15 * time.Second
	old := time.Now().Add(-time.Hour)
	s.plant(t, lane.Visibility, runs(3, row{due: old})...)
	cleanup := runs(150, row{typ: enumsspb.TASK_TYPE_DELETE_HISTORY_EVENT, due: old})
	s.plant(t, lane.Timer, append(cleanup, runs(1, row{typ: enumsspb.TASK_TYPE_USER_TIMER, due: old})...)...)

	p := startLane(t, laneFlags("--cutoff", "1m", "--cleanup-pause", cleanupPause.String())...)
	p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": "visibility", "rows": "3", "result": "ok"})
	first := p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": "timer", "rows": "100", "result": "ok"})
	second := p.waitLog(t, 2*time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": "timer", "rows": "50", "result": "ok"})
	gap := at(second).Sub(at(first))
	t.Logf("the second cleanup job ended %s after the first", gap)
	if gap < cleanupPause {
		t.Errorf("the second cleanup job ended %s after the first, want at least the %s pause", gap, cleanupPause)
	}
	p.waitLog(t, time.Minute, map[string]string{"msg": "escalation", "task_category": "timer", "reason": "old", "rows": "1"})
	if q, _ := queueNamed(t, lane.QueueName(lane.Timer, cluster)); q.Count != 1 {
		t.Errorf("%d timer rows left, want the old USER_TIMER alone", q.Count)
	}
}

// TestDrain is scenario 10.
func TestDrain(t *testing.T) {
	fresh(t)
	s := seed(t)
	old := row{due: time.Now().Add(-time.Hour)}
	first := s.plant(t, lane.Transfer, runs(600, old)...)
	odd := s.plant(t, lane.Transfer, row{run: newUUID(), typ: enumsspb.TASK_TYPE_USER_TIMER, due: old.due})
	drain := []string{"--category", "1", "--cutoff", "1m", "--through", strconv.FormatInt(odd+1000, 10)}

	t.Run("plan", func(t *testing.T) {
		p := start(t, "drain", drain...)
		if err := p.exit(t, time.Minute); err != nil {
			t.Fatal(err)
		}
		lines := parse(p.output())
		plan := find(lines, map[string]string{"msg": "drain plan"})
		if number(plan, "min_id") != first || number(plan, "through") != odd || number(plan, "jobs") != 2 {
			t.Errorf("plan %v, want min %d, through clamped to %d, two jobs", plan, first, odd)
		}
		if find(lines, map[string]string{"msg": "odd row", "message_id": strconv.FormatInt(odd, 10)}) == nil {
			t.Errorf("the plan does not report the odd row %d", odd)
		}
	})

	t.Run("write stops at the odd row", func(t *testing.T) {
		p := start(t, "drain", append(drain, "--write")...)
		if err := p.exit(t, 5*time.Minute); err == nil {
			t.Error("drain succeeded, want it stopped at the odd row")
		}
		lines := parse(p.output())
		for _, rows := range []string{"500", "100"} {
			if find(lines, map[string]string{"msg": "action", "action": "merge", "rows": rows, "result": "ok"}) == nil {
				t.Errorf("no %s-row job", rows)
			}
		}
		if find(lines, map[string]string{"msg": "drain end", "reason": "odd", "message_id": strconv.FormatInt(odd, 10)}) == nil {
			t.Errorf("the drain did not end on the odd row %d", odd)
		}
		if q := transferQueue(t); q.Min != odd || q.Count != 1 {
			t.Errorf("queue %+v, want the odd row alone", q)
		}
	})

	t.Run("an interrupted drain re-run waits out the job left running", func(t *testing.T) {
		empty(t)
		s.plant(t, lane.Transfer, runs(150, old)...)
		after := time.Now()
		p := start(t, "drain", append(drain, "--write", "--batch-size", "1")...)
		job := waitJob(t, transfer, after)
		_ = p.cmd.Process.Signal(os.Interrupt)
		_ = p.exit(t, time.Minute)
		if find(parse(p.output()), map[string]string{"msg": "drain end", "reason": "interrupted"}) == nil {
			t.Error("the drain did not report the interruption")
		}
		if run, err := jobRun(transfer, ""); err != nil || run.GetExecution().GetRunId() != job.GetExecution().GetRunId() || run.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Fatalf("the job left behind is %s (%v), want it still running", run.GetStatus(), err)
		}

		again := start(t, "drain", append(drain, "--write")...)
		again.waitLog(t, time.Minute, map[string]string{"msg": "waiting", "task_category": "transfer"})
		if err := again.exit(t, 7*time.Minute); err != nil {
			t.Fatalf("the re-run: %v", err)
		}
		if find(parse(again.output()), map[string]string{"msg": "drain end", "reason": "through"}) == nil {
			t.Error("the re-run did not finish through")
		}
		if run, _ := jobRun(transfer, ""); run.GetExecution().GetRunId() != job.GetExecution().GetRunId() {
			t.Error("the re-run started a job of its own; the one left running covered every row")
		}
		if q := transferQueue(t); q.Count != 0 {
			t.Errorf("%d rows left", q.Count)
		}
	})
}

// TestDeletedNamespaceIsOdd is scenario 13.
func TestDeletedNamespaceIsOdd(t *testing.T) {
	fresh(t)
	s := seed(t)
	s.plant(t, lane.Transfer, runs(2, row{ns: newUUID()})...)
	p := startLane(t, laneFlags()...)
	p.waitLog(t, time.Minute, map[string]string{"msg": "escalation", "task_category": "transfer", "reason": "odd", "rows": "2"})
	time.Sleep(10 * time.Second)
	for _, result := range []string{"ok", "failed", "cancelled"} {
		if n := p.actions(t, "merge", result); n != 0 {
			t.Errorf("%v merges %s, want none", n, result)
		}
	}
	if n := p.metric(t, `temporal_dlq_escalated_rows{reason="merge-failed"}`); n != 0 {
		t.Errorf("%v rows escalated merge-failed", n)
	}
	if q := transferQueue(t); q.Count != 2 {
		t.Errorf("%d transfer rows left, want both", q.Count)
	}
}
