package main

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"github.com/tczhao/temporal-dlq-redriver/internal/telemetry"
	"google.golang.org/grpc/codes"
)

var errUnavailable = &admin.Error{Method: "DescribeCluster", Code: codes.Unavailable}

// outage is a frontend whose DescribeCluster fails a set number of times
// before it answers. Each failure scrapes /metrics, so the test sees what the
// lane serves while it waits. The first ListQueues cancels.
type outage struct {
	fake
	clock       *stepper
	metrics     string
	fails       int
	cancelAfter int
	cancel      context.CancelFunc
	described   []time.Duration
	scrapes     []string
	listed      []time.Duration
}

func (f *outage) DescribeCluster(ctx context.Context) (lane.Cluster, error) {
	f.described = append(f.described, f.clock.t.Sub(now))
	if len(f.described) == f.cancelAfter {
		f.cancel()
	}
	if len(f.described) > f.fails {
		return f.fake.DescribeCluster(ctx)
	}
	f.scrapes = append(f.scrapes, scrape(f.metrics))
	return lane.Cluster{}, errUnavailable
}

func (f *outage) ListQueues(ctx context.Context, pageSize int, token []byte) ([]lane.Queue, []byte, error) {
	f.listed = append(f.listed, f.clock.t.Sub(now))
	f.cancel()
	return f.fake.ListQueues(ctx, pageSize, token)
}

func scrape(addr string) string {
	resp, err := http.Get("http://" + addr + "/metrics")
	if err != nil {
		return err.Error()
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return err.Error()
	}
	return string(b)
}

// freeAddr is a loopback address nothing listens on.
func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

func runDuringOutage(t *testing.T, fails, cancelAfter int) (*outage, error) {
	t.Helper()
	clk := &stepper{t: now}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	c := defaults
	c.metricsAddr = freeAddr(t)
	f := &outage{clock: clk, metrics: c.metricsAddr, fails: fails, cancelAfter: cancelAfter, cancel: cancel}
	err := run(ctx, f, nil, c, telemetry.New(telemetry.NewLogger(io.Discard), "dry-run", "test"), clk)
	return f, err
}

// A lane started while the frontend is unreachable serves /metrics with no
// good probe, so alert 4 still fires, and no rows, so alert 1 still fires. It
// asks DescribeCluster again every tick; the tick it answers, the lane starts
// and probes.
func TestALaneStartedDuringAFrontendOutageWaitsAndServesMetrics(t *testing.T) {
	f, err := runDuringOutage(t, 2, 0)
	if err != nil {
		t.Fatalf("run returned %v, want it to wait for the frontend", err)
	}
	if want := []time.Duration{0, 30 * time.Second, time.Minute}; !slices.Equal(f.described, want) {
		t.Errorf("DescribeCluster at %v, want %v: once a tick until it answers", f.described, want)
	}
	if len(f.scrapes) != 2 {
		t.Errorf("%d scrapes, want one per failed DescribeCluster", len(f.scrapes))
	}
	for i, s := range f.scrapes {
		if !strings.Contains(s, "\ntemporal_dlq_last_probe_timestamp_seconds 0\n") {
			t.Errorf("/metrics during failure %d:\n%s\nwant it served, with the probe timestamp 0", i+1, s)
		}
		if strings.Contains(s, "\ntemporal_dlq_rows{") {
			t.Errorf("/metrics during failure %d:\n%s\nwant no temporal_dlq_rows sample: a 0 silences alert 1", i+1, s)
		}
	}
	if want := []time.Duration{time.Minute}; !slices.Equal(f.listed, want) {
		t.Errorf("ListQueues at %v, want %v: the lane's first tick in the tick DescribeCluster answered", f.listed, want)
	}
}

// flow.md:153: "SIGTERM: no new action". A cancel while the lane waits for
// the frontend ends run without an error and without starting the lane.
func TestACancelWhileWaitingForTheFrontendEndsRunCleanly(t *testing.T) {
	f, err := runDuringOutage(t, 5, 2)
	if err != nil {
		t.Errorf("run returned %v, want nil", err)
	}
	if want := []time.Duration{0, 30 * time.Second}; !slices.Equal(f.described, want) {
		t.Errorf("DescribeCluster at %v, want %v: none after the cancel", f.described, want)
	}
	if len(f.listed) != 0 {
		t.Errorf("ListQueues at %v, want none: the lane never started", f.listed)
	}
}

// plan and drain are one-shot runs a person watches: they fail at once.
func TestPlanAndDrainFailAtOnceWhenTheFrontendIsUnreachable(t *testing.T) {
	drained := defaults
	drained.category, drained.through = 1, 10
	for _, tc := range []struct {
		name string
		do   func(context.Context, lane.Reader, *telemetry.Telemetry) error
	}{
		{"plan", func(ctx context.Context, r lane.Reader, tel *telemetry.Telemetry) error {
			return plan(ctx, r, defaults, tel, fixed(now))
		}},
		{"drain", func(ctx context.Context, r lane.Reader, tel *telemetry.Telemetry) error {
			return drain(ctx, r, nil, drained, tel, fixed(now))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &outage{clock: &stepper{t: now}, fails: 1}
			err := tc.do(t.Context(), f, telemetry.New(telemetry.NewLogger(io.Discard), "dry-run", "test"))
			if !errors.Is(err, errUnavailable) {
				t.Errorf("error %v, want %v", err, errUnavailable)
			}
			if len(f.described) != 1 {
				t.Errorf("%d DescribeCluster calls, want 1", len(f.described))
			}
		})
	}
}
