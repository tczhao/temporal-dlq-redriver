//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"testing"
	"time"

	enumspb "go.temporal.io/api/enums/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
)

func TestDetectThenMerge(t *testing.T) {
	fresh(t)
	const id = "dlq-e2e-s2"
	park(t, id, 1)

	t.Run("S1 detect in dry-run", func(t *testing.T) {
		before := transferQueue(t)
		summary := find(plan(t), map[string]string{"msg": "queue", "task_category": "transfer", "in_scope": "true"})
		if number(summary, "rows") < 1 {
			t.Fatalf("plan shows no parked transfer row: %v", summary)
		}
		started := time.Now()
		p := startLane(t, "--mode", "dry-run", "--tick", "1s", "--quiet", "3s")
		p.waitLog(t, time.Minute, map[string]string{"msg": "plan", "mode": "dry-run", "action": "merge", "task_category": "transfer"})
		if rows := p.metric(t, `temporal_dlq_rows{task_category="transfer"}`); rows < 1 {
			t.Errorf("temporal_dlq_rows for transfer is %v", rows)
		}
		body, err := p.scrape()
		if err != nil {
			t.Fatal(err)
		}
		if !regexp.MustCompile(`(?m)^temporal_dlq_info\{mode="dry-run",version="[^"]+",server_version="` + regexp.QuoteMeta(serverVersion) + `"\} 1$`).Match(body) {
			t.Errorf("no temporal_dlq_info for dry-run on %s in\n%s", serverVersion, body)
		}
		p.stop(t)
		if after := transferQueue(t); after.Count != before.Count || after.Last != before.Last {
			t.Errorf("the queue changed in dry-run: %+v, then %+v", before, after)
		}
		if run, err := jobRun(transfer, ""); err == nil && run.GetStartTime().AsTime().After(started) {
			t.Errorf("a DLQ job started in dry-run: %v", run)
		}
	})

	t.Run("S2 merge end to end", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		tasks := workActivities(ctx, id)
		p := startLane(t, "--mode", "auto", "--tick", "1s", "--quiet", "5s", "--poll", "1s")
		select {
		case task := <-tasks:
			if a := task.GetAttempt(); a != 1 {
				t.Errorf("the activity ran at attempt %d, want 1", a)
			}
		case <-time.After(3 * time.Minute):
			t.Fatal("the parked activity never ran")
		}
		completeWorkflowTask(t, pollWorkflowTask(t, id), completeWorkflow())
		eventually(t, time.Minute, func() error { return completed(id) })
		p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": "transfer", "result": "ok"})
		eventually(t, time.Minute, func() error {
			for _, l := range all(parse(p.output()), map[string]string{"msg": "job progress", "task_category": "transfer"}) {
				if fmt.Sprint(l["merged"]) == fmt.Sprint(l["rows"]) {
					return nil
				}
			}
			return errors.New("no job progress line with every row merged")
		})
		if n := p.metric(t, `temporal_dlq_job_rows{task_category="transfer"}`); n != 0 {
			t.Errorf("temporal_dlq_job_rows for transfer is %v after the job, want 0", n)
		}
		eventually(t, time.Minute, func() error {
			if q := transferQueue(t); q.Count != 0 {
				return fmt.Errorf("%d rows left in the transfer DLQ", q.Count)
			}
			return nil
		})
		for result, want := range map[string]bool{"ok": true, "failed": false, "cancelled": false} {
			if n := p.actions(t, "merge", result); (n > 0) != want {
				t.Errorf("merge %s count is %v", result, n)
			}
		}
		cancel()
		for task := range tasks {
			t.Errorf("the activity ran again, attempt %d", task.GetAttempt())
		}
	})
}

// A person's tdbg merge without --last-message-id carries the queue's last ID
// as its max, the same max the lane plans: the lane must wait it out, never
// cancel it.
func TestPersonsDefaultMaxMergeIsWaitedOut(t *testing.T) {
	fresh(t)
	const id, rows = "dlq-e2e-s14", 300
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
		if n := p.actions(t, "merge", result); n != 0 {
			t.Errorf("the lane counted merge %s %v times", result, n)
		}
	}
	if left := transferQueue(t).Count; left != 0 {
		t.Errorf("%d rows left in the transfer DLQ", left)
	}
}

// TestKillDuringJob is scenario 12: the lane is killed while its job runs, and
// a new one starts at once.
func TestKillDuringJob(t *testing.T) {
	fresh(t)
	const id, activities = "dlq-e2e-s12", 300
	park(t, id, activities)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tasks := workActivities(ctx, id)
	flags := laneFlags("--quiet", "2s", "--batch-size", "1")
	after := time.Now()
	killed := startLane(t, flags...)
	job := waitJob(t, transfer, after)
	time.Sleep(2 * time.Second)
	killed.kill()

	p := startLane(t, flags...)
	p.waitLog(t, time.Minute, map[string]string{"msg": "hold", "task_category": "transfer", "reason": "quiet"})
	p.waitLog(t, time.Minute, map[string]string{"msg": "hold", "task_category": "transfer", "reason": "job"})
	if got := waitClosed(t, transfer, job.GetExecution().GetRunId()); got != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		t.Errorf("the surviving job ended %s, want completed", got)
	}

	ran := map[string][]int32{}
	for settle := time.After(5 * time.Minute); len(ran) < activities; {
		select {
		case task := <-tasks:
			ran[task.GetActivityId()] = append(ran[task.GetActivityId()], task.GetAttempt())
		case <-settle:
			t.Fatalf("%d of %d activities ran", len(ran), activities)
		}
	}
	for settle := time.After(10 * time.Second); settle != nil; {
		select {
		case task := <-tasks:
			ran[task.GetActivityId()] = append(ran[task.GetActivityId()], task.GetAttempt())
		case <-settle:
			settle = nil
		}
	}
	for activity, attempts := range ran {
		if len(attempts) > 1 {
			t.Errorf("activity %s ran at attempts %v", activity, attempts)
		}
	}
	if q := transferQueue(t); q.Count != 0 {
		t.Errorf("%d rows left", q.Count)
	}
	if run, _ := jobRun(transfer, ""); run.GetExecution().GetRunId() != job.GetExecution().GetRunId() {
		t.Error("a second job ran on the queue; the surviving one covered every row")
	}
}
