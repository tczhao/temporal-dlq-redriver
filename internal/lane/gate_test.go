package lane_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// policy.md:69: "| `version` | the server version is outside the tested range, or unknown | every write |"; flow.md:177: "an unknown version forces dry-run unless `--allow-untested-version`"; flow.md:235, test 4. The lane starts at 1.30.8 and the cluster then reports the case's version, so the gate is judged again on each DescribeCluster.
func TestTheVersionGate(t *testing.T) {
	cases := []struct {
		name    string
		version string
		allow   bool
		merges  int
		holds   []lane.Hold
	}{
		{"1.30.8, a tested minor: merge", "1.30.8", false, 1, nil},
		{"1.31.6, a tested minor: merge", "1.31.6", false, 1, nil},
		{"1.32.3, a tested minor: merge", "1.32.3", false, 1, nil},
		{"1.33.0, a tested minor: merge", "1.33.0", false, 1, nil},
		{"1.34.0: forced dry-run, hold version", "1.34.0", false, 0, holds(transferQ, lane.HoldVersion)},
		{"1.34.0 with --allow-untested-version: merge", "1.34.0", true, 1, nil},
		{"1.3.0, not 1.30: hold version", "1.3.0", false, 0, holds(transferQ, lane.HoldVersion)},
		{"no version: unknown, hold version", "", false, 0, holds(transferQ, lane.HoldVersion)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := newFake(queued(lane.Transfer, rows(1, 10, activity, freshAge)))
			f.version = c.version
			o := options(f)
			o.AllowUntested = c.allow
			r := afterQuiet(t, lane.New(f, f, o), f)
			if n := len(f.seen("MergeDLQTasks")); n != c.merges || !reflect.DeepEqual(r.Plan.Holds, c.holds) {
				t.Errorf("%d merges and holds %v, want %d and %v", n, r.Plan.Holds, c.merges, c.holds)
			}
			if c.merges == 0 && len(f.writes()) != 0 {
				t.Errorf("writes = %v, want none", f.writes())
			}
			if r.ServerVersion != c.version {
				t.Errorf("reported server version %q, want %q", r.ServerVersion, c.version)
			}
		})
	}
}

// operate.md:295, test 4: "The probe timestamp moves only on a successful ListQueues"; operate.md:112: `info` carries `server_version`, and `rows` comes from every listed queue.
func TestATickReportsItsProbeQueuesAndServerVersion(t *testing.T) {
	f := newFake(queued(lane.Transfer, rows(1, 10, activity, oldAge)))
	l := auto(f)

	r := tick(t, l, f, 0)
	if !r.ProbedAt.Equal(now) || len(r.Queues) != 1 || r.Queues[0].Name != transferQ || r.Queues[0].Count != 10 {
		t.Errorf("probed at %v with queues %+v, want %v and the transfer queue of 10 rows", r.ProbedAt, r.Queues, now)
	}
	if r.ServerVersion != "1.30.8" {
		t.Errorf("server version %q, want the start's 1.30.8", r.ServerVersion)
	}

	f.errs["ListQueues"] = status.Error(codes.Unavailable, "")
	r = tick(t, l, f, 30*time.Second)
	if !r.ProbedAt.IsZero() || r.Queues != nil || r.ServerVersion != "1.30.8" {
		t.Errorf("a failed ListQueues: probed at %v, queues %+v, server version %q; want no probe, no queues, 1.30.8", r.ProbedAt, r.Queues, r.ServerVersion)
	}
}
