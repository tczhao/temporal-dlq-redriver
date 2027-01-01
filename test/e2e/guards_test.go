//go:build e2e

package e2e

import (
	"context"
	"net/http"
	"strconv"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	enumspb "go.temporal.io/api/enums/v1"
)

// historyProxy is toxiproxy's listener between history and its Postgres.
const historyProxy = "/proxies/history-postgres"

// TestHistoryHealthHoldsMerges is scenario 3, G1: no merge while history's
// database is slow or refused, nor until a quiet window of clean readings.
func TestHistoryHealthHoldsMerges(t *testing.T) {
	fresh(t)
	s := seed(t)
	const quiet = 20 * time.Second
	p := startLane(t, laneFlags("--quiet", quiet.String())...)

	t.Run("latency", func(t *testing.T) {
		after := time.Now()
		first := s.plant(t, lane.Transfer, runs(1, row{})...)
		toxiproxy(t, http.MethodPost, historyProxy+"/toxics", `{"name":"latency","type":"latency","attributes":{"latency":1000}}`)
		if !unhealthy(30 * time.Second) {
			t.Error("DeepHealthCheck stayed SERVING with 1 s added to history's database")
		}
		toxiproxy(t, http.MethodDelete, historyProxy+"/toxics/latency", "")
		mergedAfterCleanWindow(t, p, after, first, quiet)
	})

	t.Run("refused", func(t *testing.T) {
		after := time.Now()
		first := s.plant(t, lane.Transfer, runs(1, row{})...)
		toxiproxy(t, http.MethodPost, historyProxy, `{"enabled":false}`)
		time.Sleep(30 * time.Second)
		toxiproxy(t, http.MethodPost, historyProxy, `{"enabled":true}`)
		mergedAfterCleanWindow(t, p, after, first, quiet)
	})
}

// unhealthy samples DeepHealthCheck for d and says whether it ever answered
// other than SERVING.
func unhealthy(d time.Duration) bool {
	seen := false
	for end := time.Now().Add(d); time.Now().Before(end); time.Sleep(500 * time.Millisecond) {
		if ok, err := serving(); err == nil && !ok {
			seen = true
		}
	}
	return seen
}

func serving() (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return reader.DeepHealthCheck(ctx)
}

// mergedAfterCleanWindow wants the row planted at first merged, and its job
// started no sooner than a quiet window after the last reading that was not
// SERVING. The lane reads once a tick, so it may have missed the test's last
// bad reading by up to a tick.
func mergedAfterCleanWindow(t *testing.T, p *process, after time.Time, first int64, quiet time.Duration) {
	t.Helper()
	bad := time.Now()
	for deadline := bad.Add(3 * time.Minute); time.Since(bad) < 10*time.Second; time.Sleep(500 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("history never turned healthy")
		}
		if ok, err := serving(); err != nil || !ok {
			bad = time.Now()
		}
	}
	gap := waitJob(t, transfer, after).GetStartTime().AsTime().Sub(bad)
	t.Logf("the job started %s after the last unhealthy reading", gap)
	if gap < quiet-2*time.Second {
		t.Errorf("the job started %s after the last unhealthy reading, want a %s window of clean ones", gap, quiet)
	}
	p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "merge", "min_id": strconv.FormatInt(first, 10), "result": "ok"})
}

// TestNewParksHoldMerges is scenario 4, G2.
func TestNewParksHoldMerges(t *testing.T) {
	fresh(t)
	s := seed(t)
	const quiet = 10 * time.Second
	after := time.Now()
	p := startLane(t, laneFlags("--quiet", quiet.String())...)
	var last time.Time
	for range 8 {
		last = time.Now()
		s.plant(t, lane.Transfer, runs(1, row{})...)
		time.Sleep(quiet / 3)
	}
	gap := waitJob(t, transfer, after).GetStartTime().AsTime().Sub(last)
	t.Logf("the job started %s after the last park", gap)
	if gap < quiet {
		t.Errorf("the job started %s after the last park, want a full %s quiet window", gap, quiet)
	}
	p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": "transfer", "rows": "8", "result": "ok"})
}

// TestMatchingDownHoldsActions is scenario 5, G3: with no matching, neither a
// merge nor a refresh. The quiet window outlasts history's reconnect backoff
// to the restarted matching (up to 10 s), so no job's task parks after it.
func TestMatchingDownHoldsActions(t *testing.T) {
	fresh(t)
	s := seed(t)
	merged := row{run: newUUID()}
	p := startLane(t, laneFlags("--quiet", "20s")...)
	s.plant(t, lane.Transfer, merged)
	p.waitLog(t, time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": "transfer", "result": "ok"})

	mustCompose(t, "stop", "matching")
	gone(t, func(c lane.Cluster) int { return c.MatchingMembers })
	s.plant(t, lane.Transfer, merged)
	s.plant(t, lane.Visibility, runs(1, row{})...)
	for _, c := range []string{"transfer", "visibility"} {
		p.waitLog(t, time.Minute, map[string]string{"msg": "hold", "task_category": c, "reason": "matching"})
	}
	time.Sleep(30 * time.Second)
	for _, result := range []string{"ok", "failed", "gone"} {
		if n := p.actions(t, "refresh", result); n != 0 {
			t.Errorf("%v refreshes %s while matching was down", n, result)
		}
	}
	if n := p.actions(t, "merge", "ok"); n != 1 {
		t.Errorf("%v merges, want only the one before matching went down", n)
	}

	mustCompose(t, "start", "matching")
	p.waitLog(t, 2*time.Minute, map[string]string{"msg": "action", "action": "refresh", "task_category": "transfer"})
	p.waitLog(t, 2*time.Minute, map[string]string{"msg": "action", "action": "merge", "task_category": "visibility", "result": "ok"})
}

// TestWorkerGuardAndStuckJobs is scenario 6: G4, and a job the worker stops
// serving.
func TestWorkerGuardAndStuckJobs(t *testing.T) {
	s := seed(t)
	merge := func(result string) map[string]string {
		return map[string]string{"msg": "action", "action": "merge", "task_category": "transfer", "result": result}
	}

	t.Run("worker stopped", func(t *testing.T) {
		fresh(t)
		mustCompose(t, "stop", "worker")
		gone(t, func(c lane.Cluster) int { return c.WorkerMembers })
		s.plant(t, lane.Transfer, runs(1, row{})...)
		p := startLane(t, laneFlags()...)
		p.waitLog(t, time.Minute, map[string]string{"msg": "hold", "task_category": "transfer", "reason": "worker"})
		time.Sleep(10 * time.Second)
		if n := p.actions(t, "merge", "ok"); n != 0 {
			t.Errorf("%v merges while the worker was stopped", n)
		}
		mustCompose(t, "start", "worker")
		p.waitLog(t, 2*time.Minute, merge("ok"))
	})

	t.Run("paused after the first Describe", func(t *testing.T) {
		fresh(t)
		s.plant(t, lane.Transfer, runs(300, row{})...)
		after := time.Now()
		p := startLane(t, laneFlags("--batch-size", "1", "--job-deadline", "15s")...)
		for i := 1; i <= 2; i++ {
			job := waitJob(t, transfer, after)
			time.Sleep(3 * time.Second)
			pause(t, "worker")
			if got := waitClosed(t, transfer, job.GetExecution().GetRunId()); got != enumspb.WORKFLOW_EXECUTION_STATUS_TERMINATED {
				t.Fatalf("job %d ended %s, want terminated by the lane", i, got)
			}
			mustCompose(t, "unpause", "worker")
			p.waitLogs(t, time.Minute, merge("cancelled"), i)
			// Not the time now: the lane may have started the next job already.
			after = job.GetStartTime().AsTime()
		}
		p.waitLog(t, time.Minute, map[string]string{"msg": "escalation", "task_category": "transfer", "reason": "merge-failed"})
		if n := p.actions(t, "merge", "failed"); n != 0 {
			t.Errorf("%v merges failed, want only the two cancellations", n)
		}
	})

	t.Run("paused before the first Describe", func(t *testing.T) {
		fresh(t)
		s.plant(t, lane.Transfer, runs(300, row{})...)
		after := time.Now()
		p := startLane(t, laneFlags("--batch-size", "1", "--job-deadline", "15s", "--poll", "5s")...)
		job := waitJob(t, transfer, after)
		pause(t, "worker")
		p.waitLog(t, 2*time.Minute, merge("failed"))
		if run, err := jobRun(transfer, job.GetExecution().GetRunId()); err != nil || run.GetStatus() != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			t.Errorf("the job is %s (%v), want still running: never cancelled", run.GetStatus(), err)
		}
		if n := p.actions(t, "merge", "cancelled"); n != 0 {
			t.Errorf("%v merges cancelled, want none", n)
		}
	})
}
