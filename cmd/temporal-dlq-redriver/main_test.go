package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"github.com/tczhao/temporal-dlq-redriver/internal/telemetry"
)

var (
	now = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	defaults = config{
		admin: admin.Options{Address: "frontend:7233"},
		mode:  "dry-run",
		lane: lane.Config{
			Tick:         30 * time.Second,
			Cutoff:       6 * time.Hour,
			Quiet:        10 * time.Minute,
			JobRows:      500,
			CleanupRows:  100,
			RepeatWindow: 24 * time.Hour,
			SlowRead:     time.Second,
			Poll:         5 * time.Second,
			JobDeadline:  5 * time.Minute,
			CleanupPause: 5 * time.Minute,
		},
		batchSize:   25,
		metricsAddr: ":9090",
	}

	errWrite = errors.New("a write")
)

type fixed time.Time

func (c fixed) Now() time.Time                     { return time.Time(c) }
func (fixed) Sleep(context.Context, time.Duration) {}

// stepper only moves when the loop sleeps or a tick spends time.
type stepper struct{ t time.Time }

func (c *stepper) Now() time.Time                           { return c.t }
func (c *stepper) Sleep(_ context.Context, d time.Duration) { c.t = c.t.Add(max(d, 0)) }

var _ lane.Writer = (*fake)(nil)

// fake is a healthy 1.30.8 cluster named active. Every Writer method records
// its name and fails.
type fake struct {
	queues []lane.Queue
	rows   map[lane.Category][]lane.Row
	writes []string
}

func (f *fake) ListQueues(context.Context, int, []byte) ([]lane.Queue, []byte, error) {
	return f.queues, nil, nil
}

func (f *fake) GetDLQTasks(_ context.Context, c lane.Category, _ string, pageSize int, _ []byte) ([]lane.Row, []byte, error) {
	rows := f.rows[c]
	return rows[:min(pageSize, len(rows))], nil, nil
}

func (f *fake) GetNamespace(context.Context, string) (bool, error) { return true, nil }

func (f *fake) DeepHealthCheck(context.Context) (bool, error) { return true, nil }

func (f *fake) DescribeCluster(context.Context) (lane.Cluster, error) {
	return lane.Cluster{Name: "active", ServerVersion: "1.30.8", MatchingMembers: 1, WorkerMembers: 1}, nil
}

func (f *fake) DescribeLatestJob(context.Context, string) (lane.Job, error) {
	f.writes = append(f.writes, "DescribeLatestJob")
	return lane.Job{}, errWrite
}

func (f *fake) MergeDLQTasks(context.Context, lane.Category, string, int64) ([]byte, error) {
	f.writes = append(f.writes, "MergeDLQTasks")
	return nil, errWrite
}

func (f *fake) DescribeDLQJob(context.Context, []byte) (lane.Job, error) {
	f.writes = append(f.writes, "DescribeDLQJob")
	return lane.Job{}, errWrite
}

func (f *fake) CancelDLQJob(context.Context, []byte, string) (bool, error) {
	f.writes = append(f.writes, "CancelDLQJob")
	return false, errWrite
}

func (f *fake) RefreshWorkflowTasks(context.Context, lane.RunKey) error {
	f.writes = append(f.writes, "RefreshWorkflowTasks")
	return errWrite
}

func rows(n int64, typ lane.TaskType, age time.Duration) []lane.Row {
	var rs []lane.Row
	for id := int64(1); id <= n; id++ {
		rs = append(rs, lane.Row{
			ID:             id,
			Type:           typ,
			Run:            lane.RunKey{NamespaceID: "ns", WorkflowID: "wf", RunID: "run"},
			VisibilityTime: now.Add(-age),
			Decodable:      true,
		})
	}
	return rs
}

// operate.md:11-18 and :27-41: the connection and configuration flags with their defaults; operate.md:99: "/metrics on port 9090".
func TestFlagsAndTheirDefaults(t *testing.T) {
	every := config{
		admin: admin.Options{
			Address:       "frontend:7233",
			TLSCA:         "ca.pem",
			TLSCert:       "cert.pem",
			TLSKey:        "key.pem",
			TLSServerName: "frontend.internal",
			TokenFile:     "token",
		},
		mode: "auto",
		lane: lane.Config{
			Tick:         time.Minute,
			Cutoff:       3 * time.Minute,
			Quiet:        20 * time.Second,
			JobRows:      300,
			CleanupRows:  50,
			RepeatWindow: 12 * time.Hour,
			SlowRead:     2 * time.Second,
			Poll:         3 * time.Second,
			JobDeadline:  30 * time.Second,
			CleanupPause: time.Minute,
		},
		batchSize:     10,
		metricsAddr:   ":9191",
		allowUntested: true,
	}
	cases := []struct {
		name string
		args []string
		want config
	}{
		{"run with defaults", []string{"run", "--address", "frontend:7233"}, defaults},
		{"plan with defaults", []string{"plan", "--address", "frontend:7233"}, defaults},
		{"every flag set", []string{
			"run",
			"--address", "frontend:7233",
			"--tls-ca", "ca.pem",
			"--tls-cert", "cert.pem",
			"--tls-key", "key.pem",
			"--tls-server-name", "frontend.internal",
			"--token-file", "token",
			"--mode", "auto",
			"--tick", "1m",
			"--cutoff", "3m",
			"--quiet", "20s",
			"--job-rows", "300",
			"--batch-size", "10",
			"--job-deadline", "30s",
			"--cleanup-rows", "50",
			"--cleanup-pause", "1m",
			"--repeat-window", "12h",
			"--slow-read", "2s",
			"--poll", "3s",
			"--metrics-addr", ":9191",
			"--allow-untested-version",
		}, every},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := parse(c.args[0], c.args[1:], io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("parse(%q) =\n%+v\nwant\n%+v", c.args, got, c.want)
			}
		})
	}
}

// Rows and caps at least 1, durations above 0, a mode of the two; operate.md:20: "`--token-file` together with `--insecure` is refused"; execute.md:19: BatchSize "max 1000".
func TestInvalidFlagsFailWithAClearMessage(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"run"}, "--address"},
		{[]string{"run", "--address", "frontend:7233", "--job-rows", "0"}, "--job-rows"},
		{[]string{"run", "--address", "frontend:7233", "--cleanup-rows", "0"}, "--cleanup-rows"},
		{[]string{"run", "--address", "frontend:7233", "--batch-size", "0"}, "--batch-size"},
		{[]string{"run", "--address", "frontend:7233", "--batch-size", "1001"}, "--batch-size"},
		{[]string{"run", "--address", "frontend:7233", "--tick", "0s"}, "--tick"},
		{[]string{"plan", "--address", "frontend:7233", "--quiet", "-1m"}, "--quiet"},
		{[]string{"run", "--address", "frontend:7233", "--mode", "fast"}, "--mode"},
		{[]string{"run", "--address", "frontend:7233", "--insecure", "--token-file", "token"}, "token"},
	}
	for _, c := range cases {
		t.Run(strings.Join(c.args, " "), func(t *testing.T) {
			err := cli(t.Context(), c.args, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("error %v, want one naming %s", err, c.want)
			}
		})
	}
}

// operate.md, Configuration: "An argument that is not a flag is refused". Go's flag package reads `--write false` as `--write` and stops there, so the flags after it would be dropped too.
func TestAStrayArgumentIsRefused(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"drain", "--address", "frontend:7233", "--category", "1", "--through", "1700", "--write", "false"}, `"false"`},
		{[]string{"run", "--address", "frontend:7233", "--insecure", "true", "--mode", "auto"}, `"true"`},
		{[]string{"run", "--address", "frontend:7233", "auto"}, `"auto"`},
		{[]string{"plan", "frontend:7233"}, `"frontend:7233"`},
	}
	for _, c := range cases {
		t.Run(strings.Join(c.args, " "), func(t *testing.T) {
			got, err := parse(c.args[0], c.args[1:], io.Discard)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("parse gave write=%v mode=%s and error %v, want an error naming %s", got.write, got.mode, err, c.want)
			}
		})
	}
}

// operate.md, Configuration: "an on/off flag takes its value after `=`".
func TestAnOnOffFlagTakesItsValueAfterEquals(t *testing.T) {
	got, err := parse("drain", []string{"--address", "frontend:7233", "--category", "1", "--through", "1700", "--write=false"}, io.Discard)
	if err != nil || got.write {
		t.Errorf("--write=false gave write=%v and error %v, want false and no error", got.write, err)
	}
}

// execute.md:115-116: `drain --category <id> --through <message-id> [--write]`; execute.md:119: "using the same connection flags as the lane"; operate.md:150: its jobs follow the tuning flags. Message ID 0 is the server's first (common/persistence/queue_v2.go:13).
func TestDrainFlags(t *testing.T) {
	planned := defaults
	planned.category, planned.through = 2, 1700
	written := defaults
	written.category, written.through, written.write = 4, 0, true
	written.lane.CleanupPause = time.Minute
	cases := []struct {
		name string
		args []string
		want config
	}{
		{"the plan", []string{"drain", "--address", "frontend:7233", "--category", "2", "--through", "1700"}, planned},
		{"write through message ID 0", []string{"drain", "--address", "frontend:7233", "--category", "4", "--through", "0", "--write", "--cleanup-pause", "1m"}, written},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got, err := parse(c.args[0], c.args[1:], io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("parse(%q) =\n%+v\nwant\n%+v", c.args, got, c.want)
			}
		})
	}
}

// execute.md:128: "In-scope queues only", so `--category` is 1, 2 or 4 (operate.md:200); execute.md:115: `--through <message-id>` has no default.
func TestDrainNeedsAnInScopeCategoryAndThrough(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"drain", "--address", "frontend:7233", "--through", "1700"}, "--category"},
		{[]string{"drain", "--address", "frontend:7233", "--category", "3", "--through", "1700"}, "--category"},
		{[]string{"drain", "--address", "frontend:7233", "--category", "7", "--through", "1700"}, "--category"},
		{[]string{"drain", "--address", "frontend:7233", "--category", "1"}, "--through"},
		{[]string{"drain", "--address", "frontend:7233", "--category", "1", "--through", "-1"}, "--through"},
	}
	for _, c := range cases {
		t.Run(strings.Join(c.args, " "), func(t *testing.T) {
			err := cli(t.Context(), c.args, io.Discard, io.Discard)
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Errorf("error %v, want one naming %s", err, c.want)
			}
		})
	}
}

var timeField = regexp.MustCompile(`^\{"time":"[^"]+",`)

// untimed splits output into lines and drops the time field each must carry
// first, so the rest can be compared exactly.
func untimed(t *testing.T, out string) []string {
	t.Helper()
	ls := strings.Split(strings.TrimSuffix(out, "\n"), "\n")
	for i, l := range ls {
		if !timeField.MatchString(l) {
			t.Errorf("no time field first in %s", l)
		}
		ls[i] = timeField.ReplaceAllString(l, "{")
	}
	return ls
}

// flow.md:18: `plan` is "one read-only pass, printed"; flow.md:20: "`plan` has no history, so holds that need one (quiet window, startup) show as holds"; flow.md:126, I3: `plan` gets no `Writer`. The owner added a per-queue summary first, so a held plan still says what is there.
func TestPlanPrintsThePlanAndNeverWrites(t *testing.T) {
	f := &fake{
		queues: []lane.Queue{
			{Name: lane.QueueName(lane.Transfer, "active"), Min: 1, Last: 10, Count: 10},
			{Name: lane.QueueName(lane.Timer, "active"), Min: 1, Last: 5, Count: 5},
			{Name: lane.QueueName(lane.Category(7), "active"), Min: 1, Last: 2, Count: 2},
		},
		rows: map[lane.Category][]lane.Row{
			lane.Transfer: rows(10, lane.TransferActivityTask, time.Hour),
			lane.Timer:    rows(5, lane.UserTimer, 7*time.Hour),
		},
	}
	var out bytes.Buffer
	if err := plan(t.Context(), f, defaults, telemetry.New(telemetry.NewLogger(&out), "dry-run", "test"), fixed(now)); err != nil {
		t.Fatal(err)
	}
	want := []string{
		connected,
		`{"level":"INFO","msg":"queue","queue":"1_active_active_B8jqXXpO","task_category":"transfer","in_scope":true,"rows":10,"age":"1h0m0s"}`,
		`{"level":"INFO","msg":"queue","queue":"2_active_active_B8jqXXpO","task_category":"timer","in_scope":true,"rows":5,"age":"7h0m0s"}`,
		`{"level":"INFO","msg":"queue","queue":"7_active_active_B8jqXXpO","task_category":"other","in_scope":false,"rows":2}`,
		`{"level":"WARN","msg":"escalation","task_category":"timer","reason":"old","rows":5,"front_id":1,"age":"7h0m0s"}`,
		`{"level":"WARN","msg":"escalation","task_category":"other","reason":"odd","rows":2}`,
		`{"level":"INFO","msg":"hold","task_category":"transfer","reason":"quiet"}`,
		`{"level":"INFO","msg":"hold","task_category":"transfer","reason":"startup"}`,
	}
	if got := untimed(t, out.String()); !slices.Equal(got, want) {
		t.Errorf("plan printed\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if len(f.writes) != 0 {
		t.Errorf("writes = %v, want none", f.writes)
	}
}

// flow.md:57: "Ticks never overlap: the next starts 30 s after the previous one started, or at once if that one ran longer"; flow.md:240, test 6; flow.md:153: "SIGTERM: no new action".
func TestTheLoopKeepsItsCadenceWithoutOverlapAndStopsWhenCancelled(t *testing.T) {
	clk := &stepper{t: now}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runs := []time.Duration{10 * time.Second, 40 * time.Second, 5 * time.Second, time.Second}
	var starts, ends []time.Duration
	loop(ctx, clk, 30*time.Second, func(context.Context) {
		if len(starts) == len(runs) {
			t.Fatal("a tick started after the cancel")
		}
		starts = append(starts, clk.t.Sub(now))
		clk.t = clk.t.Add(runs[len(ends)])
		ends = append(ends, clk.t.Sub(now))
		if len(ends) == len(runs) {
			cancel()
		}
	})
	if want := []time.Duration{0, 30 * time.Second, 70 * time.Second, 100 * time.Second}; !slices.Equal(starts, want) {
		t.Errorf("ticks started at %v, want %v: 30 s apart, at once after an overrun, none after the cancel", starts, want)
	}
	for i := 1; i < len(starts); i++ {
		if starts[i] < ends[i-1] {
			t.Errorf("tick %d started at %v, before tick %d ended at %v", i+1, starts[i], i, ends[i-1])
		}
	}
}

func TestTheVersionComesFromTheReleaseThenTheModule(t *testing.T) {
	module := func(v string) *debug.BuildInfo {
		return &debug.BuildInfo{Main: debug.Module{Path: "github.com/tczhao/temporal-dlq-redriver", Version: v}}
	}
	for _, tc := range []struct {
		name    string
		ldflags string
		info    *debug.BuildInfo
		want    string
	}{
		{"a release build", "v0.1.2", module("(devel)"), "v0.1.2"},
		{"go install at a tag", "dev", module("v0.1.2"), "v0.1.2"},
		{"a build from a checkout", "dev", module("v0.0.0-20261202073310-5f5f7ae761ac+dirty"), "v0.0.0-20261202073310-5f5f7ae761ac+dirty"},
		{"a build without a module version", "dev", module("(devel)"), "dev"},
		{"no build info", "dev", nil, "dev"},
	} {
		if got := buildVersion(tc.ldflags, tc.info); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}
