package main

import (
	"bytes"
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"github.com/tczhao/temporal-dlq-redriver/internal/telemetry"
)

// upgrading is a cluster whose server reports the next version at each
// DescribeCluster, then stays on the last. It cancels after a number of ticks.
type upgrading struct {
	fake
	versions []string
	ticks    int
	cancel   context.CancelFunc
}

func (f *upgrading) DescribeCluster(ctx context.Context) (lane.Cluster, error) {
	c, err := f.fake.DescribeCluster(ctx)
	c.ServerVersion = f.versions[0]
	f.versions = f.versions[min(1, len(f.versions)-1):]
	return c, err
}

func (f *upgrading) ListQueues(ctx context.Context, pageSize int, token []byte) ([]lane.Queue, []byte, error) {
	if f.ticks--; f.ticks == 0 {
		f.cancel()
	}
	return f.fake.ListQueues(ctx, pageSize, token)
}

const (
	connected = `{"level":"INFO","msg":"connected","mode":"dry-run","version":"test","server_version":"1.30.8"}`
	empty     = `{"level":"INFO","msg":"the DLQ is empty"}`
	upgraded  = `{"level":"INFO","msg":"connected","mode":"dry-run","version":"test","server_version":"9.9.9"}`
	untested  = `{"level":"WARN","msg":"untested server version: nothing is merged or refreshed without --allow-untested-version","server_version":"9.9.9"}`
)

func wantLines(t *testing.T, out string, want []string) {
	t.Helper()
	if got := untimed(t, out); !slices.Equal(got, want) {
		t.Errorf("printed\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

func TestPlanOnAnEmptyDLQSaysSo(t *testing.T) {
	drained := lane.Queue{Name: lane.QueueName(lane.Transfer, "active"), Min: 11, Last: 10}
	for _, tc := range []struct {
		name   string
		queues []lane.Queue
		want   []string
	}{
		{"no queue was ever made", nil, []string{connected, empty}},
		{"a queue with no rows left", []lane.Queue{drained}, []string{
			connected,
			`{"level":"INFO","msg":"queue","queue":"1_active_active_B8jqXXpO","task_category":"transfer","in_scope":true,"rows":0}`,
			empty,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			f := &fake{queues: tc.queues}
			if err := plan(t.Context(), f, defaults, telemetry.New(telemetry.NewLogger(&out), "dry-run", "test"), fixed(now)); err != nil {
				t.Fatal(err)
			}
			wantLines(t, out.String(), tc.want)
		})
	}
}

func TestPlanWarnsOfAnUntestedServerBeforeAnyRowParks(t *testing.T) {
	allowed := defaults
	allowed.allowUntested = true
	for _, tc := range []struct {
		name string
		c    config
		want []string
	}{
		{"by default", defaults, []string{upgraded, untested, empty}},
		{"with --allow-untested-version", allowed, []string{upgraded, empty}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out bytes.Buffer
			f := &upgrading{versions: []string{"9.9.9"}}
			if err := plan(t.Context(), f, tc.c, telemetry.New(telemetry.NewLogger(&out), "dry-run", "test"), fixed(now)); err != nil {
				t.Fatal(err)
			}
			wantLines(t, out.String(), tc.want)
		})
	}
}

func runTicks(t *testing.T, f *upgrading) string {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.cancel = cancel
	c := defaults
	c.metricsAddr = freeAddr(t)
	var out bytes.Buffer
	if err := run(ctx, f, nil, c, telemetry.New(telemetry.NewLogger(&out), "dry-run", "test"), &stepper{t: now}); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

func TestRunSaysWhatItConnectedToAndFoundOnce(t *testing.T) {
	wantLines(t, runTicks(t, &upgrading{versions: []string{"1.30.8"}, ticks: 5}), []string{connected, empty})
}

// The guards read DescribeCluster every tick while a front is fresh, so a
// server upgraded under a running lane is noticed there.
func TestRunWarnsOnceWhenTheServerIsUpgradedToAnUntestedVersion(t *testing.T) {
	f := &upgrading{versions: []string{"1.30.8", "1.30.8", "9.9.9"}, ticks: 5}
	f.queues = []lane.Queue{{Name: lane.QueueName(lane.Transfer, "active"), Min: 1, Last: 10, Count: 10}}
	f.rows = map[lane.Category][]lane.Row{lane.Transfer: rows(10, lane.TransferActivityTask, 0)}
	out := runTicks(t, f)
	for _, line := range []string{connected, upgraded, untested} {
		if n := strings.Count(out, strings.TrimPrefix(line, "{")); n != 1 {
			t.Errorf("%d of %s in\n%s\nwant 1", n, line, out)
		}
	}
	if strings.Contains(out, "the DLQ is empty") {
		t.Errorf("printed an empty DLQ with 10 rows parked:\n%s", out)
	}
}
