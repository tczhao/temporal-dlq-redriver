//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"

	enumsspb "go.temporal.io/server/api/enums/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDetectThenMerge(t *testing.T) {
	const id = "s2"
	park(t, id, 1)

	t.Run("S1 detect in dry-run", func(t *testing.T) {
		before := transferQueue(t)
		summary := find(plan(t), map[string]string{"msg": "queue", "task_category": "transfer", "in_scope": "true"})
		if number(summary, "rows") < 1 {
			t.Fatalf("plan shows no parked transfer row: %v", summary)
		}
		p := startLane(t, "--mode", "dry-run", "--tick", "1s", "--quiet", "3s")
		p.waitLog(t, time.Minute, map[string]string{"msg": "plan", "mode": "dry-run", "action": "merge", "task_category": "transfer"})
		if rows := p.metric(t, `temporal_dlq_rows{task_category="transfer"}`); rows < 1 {
			t.Errorf("temporal_dlq_rows for transfer is %v", rows)
		}
		if info := p.metric(t, `temporal_dlq_info{mode="dry-run",version="dev",server_version="1.30.8"}`); info != 1 {
			t.Errorf("temporal_dlq_info is %v", info)
		}
		p.stop(t)
		if after := transferQueue(t); after.Count != before.Count || after.Last != before.Last {
			t.Errorf("the queue changed in dry-run: %+v, then %+v", before, after)
		}
		if _, err := latestJob(); status.Code(err) != codes.NotFound {
			t.Errorf("want no DLQ job after dry-run, got %v", err)
		}
	})

	t.Run("S2 merge end to end", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		attempts := workActivities(ctx, id)
		p := startLane(t, "--mode", "auto", "--tick", "1s", "--quiet", "5s", "--poll", "1s")
		select {
		case a := <-attempts:
			if a != 1 {
				t.Errorf("the activity ran at attempt %d, want 1", a)
			}
		case <-time.After(3 * time.Minute):
			t.Fatal("the parked activity never ran")
		}
		completeWorkflowTask(t, pollWorkflowTask(t, id), completeWorkflow())
		eventually(t, time.Minute, func() error { return completed(id) })
		p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": "transfer", "result": "ok"})
		eventually(t, time.Minute, func() error {
			if q := transferQueue(t); q.Count != 0 {
				return fmt.Errorf("%d rows left in the transfer DLQ", q.Count)
			}
			return nil
		})
		for result, want := range map[string]bool{"ok": true, "failed": false, "cancelled": false} {
			n := p.metric(t, fmt.Sprintf(`temporal_dlq_actions_total{action="merge",result="%s"}`, result))
			if (n > 0) != want {
				t.Errorf("merge %s count is %v", result, n)
			}
		}
		cancel()
		for a := range attempts {
			t.Errorf("the activity ran again, attempt %d", a)
		}
	})
}

// A person's tdbg merge without --last-message-id carries the queue's last ID
// as its max, the same max the lane plans: the lane must wait it out, never
// cancel it.
func TestPersonsDefaultMaxMergeIsWaitedOut(t *testing.T) {
	const id, rows = "r4", 300
	park(t, id, rows)
	q := transferQueue(t)
	mustCompose(t, "exec", "-T", "admin-tools", "tdbg", "--address", "frontend:7233",
		"dlq", "merge", "--dlq-type", "1", "--pagesize", "1")
	job := mustLatestJob(t)
	if job.GetOperationState() != enumsspb.DLQ_OPERATION_STATE_RUNNING || job.GetMaxMessageId() != q.Last {
		t.Fatalf("the person's job is %s with max %d, want running with max %d", job.GetOperationState(), job.GetMaxMessageId(), q.Last)
	}

	p := startLane(t, "--mode", "auto", "--tick", "1s", "--quiet", "1s", "--poll", "1s")
	planned := p.waitLog(t, time.Minute, map[string]string{"msg": "plan", "mode": "auto", "action": "merge", "task_category": "transfer"})
	if got := fmt.Sprint(planned["max_id"]); got != strconv.FormatInt(q.Last, 10) {
		t.Errorf("the lane planned max %s, want the person's max %d", got, q.Last)
	}
	p.waitLog(t, time.Minute, map[string]string{"msg": "hold", "task_category": "transfer", "reason": "job"})
	if held := p.metric(t, `temporal_dlq_holds{reason="job"}`); held != 1 {
		t.Errorf("temporal_dlq_holds for job is %v", held)
	}

	eventually(t, 5*time.Minute, func() error {
		if mustLatestJob(t).GetOperationState() == enumsspb.DLQ_OPERATION_STATE_RUNNING {
			return errors.New("the person's job is still running")
		}
		return nil
	})
	job = mustLatestJob(t)
	if job.GetOperationState() != enumsspb.DLQ_OPERATION_STATE_COMPLETED || job.GetLastProcessedMessageId() != q.Last {
		t.Errorf("the person's job ended %s at %d, want completed at %d", job.GetOperationState(), job.GetLastProcessedMessageId(), q.Last)
	}
	for _, result := range []string{"ok", "failed", "cancelled"} {
		if n := p.metric(t, fmt.Sprintf(`temporal_dlq_actions_total{action="merge",result="%s"}`, result)); n != 0 {
			t.Errorf("the lane counted merge %s %v times", result, n)
		}
	}
	if left := transferQueue(t).Count; left != 0 {
		t.Errorf("%d rows left in the transfer DLQ", left)
	}
}
