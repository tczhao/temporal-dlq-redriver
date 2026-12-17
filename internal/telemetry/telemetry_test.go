package telemetry_test

import (
	"bytes"
	"io"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"github.com/tczhao/temporal-dlq-redriver/internal/telemetry"
	"google.golang.org/grpc/codes"
)

const cluster = "active"

var (
	probed      = time.Unix(1_800_000_000, 0).UTC()
	transferQ   = lane.QueueName(lane.Transfer, cluster)
	timerQ      = lane.QueueName(lane.Timer, cluster)
	visibilityQ = lane.QueueName(lane.Visibility, cluster)
	outboundQ   = lane.QueueName(lane.Category(7), cluster)
	standbyQ    = "1_active_standby_8lVDM7NX"
	run         = lane.RunKey{NamespaceID: "ns-7f3a9c", WorkflowID: "checkout-4411", RunID: "0b9e21d4-run"}
)

// inScope is a queue as the lane reports it, its front cached frontAge old at
// the probe.
func inScope(c lane.Category, first, count int64, frontAge time.Duration) lane.Queue {
	q := lane.Queue{Name: lane.QueueName(c, cluster), Category: c, InScope: true, Min: first, Last: first + count - 1, Count: count}
	if count > 0 {
		q.Front = &lane.Row{ID: first, Type: lane.TransferActivityTask, Run: run, VisibilityTime: probed.Add(-frontAge), Decodable: true, NamespaceFound: true}
	}
	return q
}

func outOfScope(name string, count int64) lane.Queue {
	return lane.Queue{Name: name, Min: 1, Last: count, Count: count}
}

func scrape(t *testing.T, tel *telemetry.Telemetry) string {
	t.Helper()
	rec := httptest.NewRecorder()
	tel.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	if ct := rec.Header().Get("Content-Type"); ct != "text/plain; version=0.0.4; charset=utf-8" {
		t.Errorf("Content-Type = %q, want the text exposition format 0.0.4", ct)
	}
	return rec.Body.String()
}

var timeField = regexp.MustCompile(`^\{"time":"[^"]+",`)

// lines drops the time field each line must carry first, so the rest can be
// compared exactly.
func lines(t *testing.T, b *bytes.Buffer) []string {
	t.Helper()
	defer b.Reset()
	if b.Len() == 0 {
		return nil
	}
	ls := strings.Split(strings.TrimSuffix(b.String(), "\n"), "\n")
	for i, l := range ls {
		if !timeField.MatchString(l) {
			t.Errorf("no time field first in %s", l)
		}
		ls[i] = timeField.ReplaceAllString(l, "{")
	}
	return ls
}

// operate.md:101-112: the ten metrics, their types and closed label sets, and "`info{mode}` is the configured mode, even while the version gate forces dry-run"; operate.md:108: admin errors by "the nine allowlisted" methods and gRPC codes; operate.md:294, test 3: "A cleared escalation or hold drops its gauge to 0 rather than going stale".
func TestMetricsShowTheLatestReport(t *testing.T) {
	tel := telemetry.New(telemetry.NewLogger(io.Discard), "auto", "v0.4.0")
	tel.Publish(lane.Report{
		ProbedAt:      probed.Add(-30 * time.Second),
		ServerVersion: "1.30.8",
		Queues: []lane.Queue{
			inScope(lane.Transfer, 1, 4, time.Hour),
			inScope(lane.Timer, 1, 2, time.Hour),
			inScope(lane.Visibility, 1, 3, time.Hour),
		},
		Plan: lane.Plan{
			Action:      lane.Action{Kind: lane.Merge, Category: lane.Visibility, Min: 1, Max: 3, Rows: 3},
			Escalations: []lane.Escalation{{Queue: transferQ, Reason: lane.EscalateRepeat, Rows: 4}},
			Holds:       []lane.Hold{{Queue: timerQ, Reason: lane.HoldQuiet}},
		},
		Result: lane.ResultOK,
	})
	tel.Publish(lane.Report{
		ProbedAt:      probed,
		ServerVersion: "1.31.0",
		Queues: []lane.Queue{
			inScope(lane.Transfer, 1, 10, 7*time.Hour),
			inScope(lane.Timer, 3, 0, 0),
			inScope(lane.Visibility, 4, 3, time.Hour),
			outOfScope(outboundQ, 2),
			outOfScope(standbyQ, 5),
		},
		Plan: lane.Plan{
			Escalations: []lane.Escalation{
				{Queue: transferQ, Reason: lane.EscalateOld, Rows: 10},
				{Queue: outboundQ, Reason: lane.EscalateOdd, Rows: 2},
				{Queue: standbyQ, Reason: lane.EscalateOdd, Rows: 5},
			},
			Holds: []lane.Hold{{Queue: visibilityQ, Reason: lane.HoldVersion}},
		},
	})
	tel.AdminCall("GetDLQTasks", codes.Unavailable)
	tel.AdminCall("GetDLQTasks", codes.Unavailable)
	tel.AdminCall("ListQueues", codes.OK)
	tel.AdminCall("ListQueues", codes.Code(42))
	tel.AdminCall("UpdateNamespace", codes.PermissionDenied)

	want := `# TYPE temporal_dlq_rows gauge
temporal_dlq_rows{task_category="transfer"} 10
temporal_dlq_rows{task_category="timer"} 0
temporal_dlq_rows{task_category="visibility"} 3
temporal_dlq_rows{task_category="other"} 7
# TYPE temporal_dlq_oldest_age_seconds gauge
temporal_dlq_oldest_age_seconds{task_category="transfer"} 25200
temporal_dlq_oldest_age_seconds{task_category="timer"} 0
temporal_dlq_oldest_age_seconds{task_category="visibility"} 3600
# TYPE temporal_dlq_escalated_rows gauge
temporal_dlq_escalated_rows{reason="old"} 10
temporal_dlq_escalated_rows{reason="repeat"} 0
temporal_dlq_escalated_rows{reason="merge-failed"} 0
temporal_dlq_escalated_rows{reason="odd"} 7
# TYPE temporal_dlq_holds gauge
temporal_dlq_holds{reason="version"} 1
temporal_dlq_holds{reason="access"} 0
temporal_dlq_holds{reason="job"} 0
temporal_dlq_holds{reason="pace"} 0
temporal_dlq_holds{reason="quiet"} 0
temporal_dlq_holds{reason="startup"} 0
temporal_dlq_holds{reason="read"} 0
temporal_dlq_holds{reason="history"} 0
temporal_dlq_holds{reason="matching"} 0
temporal_dlq_holds{reason="worker"} 0
# TYPE temporal_dlq_job_rows gauge
temporal_dlq_job_rows{task_category="transfer"} 0
temporal_dlq_job_rows{task_category="timer"} 0
temporal_dlq_job_rows{task_category="visibility"} 0
# TYPE temporal_dlq_job_merged_rows gauge
temporal_dlq_job_merged_rows{task_category="transfer"} 0
temporal_dlq_job_merged_rows{task_category="timer"} 0
temporal_dlq_job_merged_rows{task_category="visibility"} 0
# TYPE temporal_dlq_actions_total counter
temporal_dlq_actions_total{action="merge",result="ok"} 1
temporal_dlq_actions_total{action="merge",result="failed"} 0
temporal_dlq_actions_total{action="merge",result="cancelled"} 0
temporal_dlq_actions_total{action="refresh",result="ok"} 0
temporal_dlq_actions_total{action="refresh",result="failed"} 0
temporal_dlq_actions_total{action="refresh",result="gone"} 0
# TYPE temporal_dlq_admin_errors_total counter
temporal_dlq_admin_errors_total{method="ListQueues",code="Unknown"} 1
temporal_dlq_admin_errors_total{method="GetDLQTasks",code="Unavailable"} 2
# TYPE temporal_dlq_last_probe_timestamp_seconds gauge
temporal_dlq_last_probe_timestamp_seconds 1800000000
# TYPE temporal_dlq_info gauge
temporal_dlq_info{mode="auto",version="v0.4.0",server_version="1.31.0"} 1
`
	if got := scrape(t, tel); got != want {
		t.Errorf("/metrics =\n%s\nwant\n%s", got, want)
	}
}

// operate.md:295, test 4: "The probe timestamp moves only on a successful ListQueues"; the other values stay too, so a frontend outage does not read as an empty DLQ.
func TestAFailedProbeLeavesTheLastValues(t *testing.T) {
	tel := telemetry.New(telemetry.NewLogger(io.Discard), "auto", "v0.4.0")
	tel.Publish(lane.Report{
		ProbedAt:      probed,
		ServerVersion: "1.30.8",
		Queues:        []lane.Queue{inScope(lane.Transfer, 1, 10, 7*time.Hour)},
		Plan:          lane.Plan{Escalations: []lane.Escalation{{Queue: transferQ, Reason: lane.EscalateOld, Rows: 10}}},
	})
	before := scrape(t, tel)
	if !strings.Contains(before, "temporal_dlq_last_probe_timestamp_seconds 1800000000\n") {
		t.Fatalf("/metrics =\n%s\nwant the probe at 1800000000", before)
	}
	tel.Publish(lane.Report{ServerVersion: "1.30.8"})
	if after := scrape(t, tel); after != before {
		t.Errorf("after a failed probe /metrics =\n%s\nwant it unchanged:\n%s", after, before)
	}
}

// flow.md:125, I2: "No namespace, workflow or run IDs leave the process ... tests grep every sink"; operate.md:292, test 1: "input carrying known IDs produces no label outside the enums". A queue name is not a label value either.
func TestNoIDReachesMetricsOrLogs(t *testing.T) {
	var logs bytes.Buffer
	tel := telemetry.New(telemetry.NewLogger(&logs), "auto", "v0.4.0")
	transfer := inScope(lane.Transfer, 1, 3, time.Hour)
	transfer.Range = []lane.Row{*transfer.Front}
	tel.Publish(lane.Report{
		ProbedAt:      probed,
		ServerVersion: "1.30.8",
		Queues:        []lane.Queue{transfer, inScope(lane.Timer, 1, 4, 7*time.Hour), outOfScope(standbyQ, 2)},
		Plan: lane.Plan{
			Action: lane.Action{Kind: lane.Refresh, Category: lane.Transfer, Run: run},
			Escalations: []lane.Escalation{
				{Queue: timerQ, Reason: lane.EscalateOld, Rows: 4},
				{Queue: standbyQ, Reason: lane.EscalateOdd, Rows: 2},
			},
		},
		Result: lane.ResultFailed,
	})
	metrics := scrape(t, tel)
	if !strings.Contains(metrics, `temporal_dlq_actions_total{action="refresh",result="failed"} 1`) || !strings.Contains(logs.String(), `"msg":"action"`) {
		t.Fatalf("want the refresh in /metrics and in the logs, got\n%s\n%s", metrics, logs.String())
	}
	for _, id := range []string{run.NamespaceID, run.WorkflowID, run.RunID, standbyQ} {
		if strings.Contains(metrics, id) || strings.Contains(logs.String(), id) {
			t.Errorf("%q reached /metrics or the logs", id)
		}
	}
}

// operate.md:116: "The logger keeps an allowlist of fields (level, msg, task_category, task_type, min_id, max_id, front_id, message_id, rows, age, method, code, action, result, reason, mode) and drops anything else"; operate.md:293, test 2. The owner added time to the allowlist.
func TestTheLoggerDropsFieldsOutsideTheAllowlist(t *testing.T) {
	var out bytes.Buffer
	telemetry.NewLogger(&out).With("run_id", run.RunID).Info("plan", "task_category", "transfer", "workflow_id", run.WorkflowID, "rows", 3)
	want := []string{`{"level":"INFO","msg":"plan","task_category":"transfer","rows":3}`}
	if got := lines(t, &out); !slices.Equal(got, want) {
		t.Errorf("logged %s, want %s", got, want)
	}
}

// execute.md:149: "One JSON line per planned action, escalation and hold, logged when the plan changes"; operate.md:116: "Server errors are logged as method and code only".
func TestLinesAreLoggedOncePerChange(t *testing.T) {
	var out bytes.Buffer
	tel := telemetry.New(telemetry.NewLogger(&out), "dry-run", "v0.4.0")
	queues := []lane.Queue{
		inScope(lane.Transfer, 1, 12, time.Hour),
		inScope(lane.Timer, 1, 5, 7*time.Hour),
		inScope(lane.Visibility, 1, 2, time.Hour),
	}
	first := lane.Plan{
		Action:      lane.Action{Kind: lane.Merge, Category: lane.Transfer, Min: 1, Max: 10, Rows: 10},
		Escalations: []lane.Escalation{{Queue: timerQ, Reason: lane.EscalateOld, Rows: 5}},
		Holds:       []lane.Hold{{Queue: visibilityQ, Reason: lane.HoldQuiet}},
	}
	moved := first
	moved.Action.Max, moved.Action.Rows, moved.Holds = 12, 12, nil

	steps := []struct {
		name   string
		report lane.Report
		want   []string
	}{
		{"the first report: every line", lane.Report{ProbedAt: probed, Queues: queues, Plan: first}, []string{
			`{"level":"INFO","msg":"plan","mode":"dry-run","action":"merge","task_category":"transfer","min_id":1,"max_id":10,"rows":10}`,
			`{"level":"WARN","msg":"escalation","task_category":"timer","reason":"old","rows":5,"front_id":1,"age":"7h0m0s"}`,
			`{"level":"INFO","msg":"hold","task_category":"visibility","reason":"quiet"}`,
		}},
		{"30 s on, the same plan with older fronts: nothing", lane.Report{ProbedAt: probed.Add(30 * time.Second), Queues: queues, Plan: first}, nil},
		{"a park moves max and the hold clears: the plan line", lane.Report{ProbedAt: probed.Add(time.Minute), Queues: queues, Plan: moved}, []string{
			`{"level":"INFO","msg":"plan","mode":"dry-run","action":"merge","task_category":"transfer","min_id":1,"max_id":12,"rows":12}`,
		}},
		{"a failed probe: nothing", lane.Report{}, nil},
		{"the probe back, the plan unchanged: nothing", lane.Report{ProbedAt: probed.Add(2 * time.Minute), Queues: queues, Plan: moved}, nil},
	}
	for _, s := range steps {
		tel.Publish(s.report)
		if got := lines(t, &out); !slices.Equal(got, s.want) {
			t.Errorf("%s: logged\n%s\nwant\n%s", s.name, strings.Join(got, "\n"), strings.Join(s.want, "\n"))
		}
	}

	for _, code := range []codes.Code{codes.Unavailable, codes.Unavailable, codes.OK, codes.Unavailable} {
		tel.AdminCall("GetDLQTasks", code)
	}
	want := `{"level":"WARN","msg":"admin error","method":"GetDLQTasks","code":"Unavailable"}`
	if got := lines(t, &out); !slices.Equal(got, []string{want, want}) {
		t.Errorf("Unavailable, Unavailable, OK, Unavailable: logged\n%s\nwant the error once, then again after the OK", strings.Join(got, "\n"))
	}
}

// operate.md:138: NotFound is an answer, not an error, for DescribeDLQJob, GetNamespace and RefreshWorkflowTasks. The e2e run counted and logged the ownership pre-check's NotFound for a queue with no job yet.
func TestNotFoundIsNoErrorForThreeMethods(t *testing.T) {
	var out bytes.Buffer
	tel := telemetry.New(telemetry.NewLogger(&out), "auto", "v0.4.0")
	for _, method := range []string{"DescribeDLQJob", "GetNamespace", "RefreshWorkflowTasks", "GetDLQTasks"} {
		tel.AdminCall(method, codes.NotFound)
	}
	tel.AdminCall("DescribeDLQJob", codes.Unavailable)

	wantLogs := []string{
		`{"level":"WARN","msg":"admin error","method":"GetDLQTasks","code":"NotFound"}`,
		`{"level":"WARN","msg":"admin error","method":"DescribeDLQJob","code":"Unavailable"}`,
	}
	if got := lines(t, &out); !slices.Equal(got, wantLogs) {
		t.Errorf("logged\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(wantLogs, "\n"))
	}
	want := `# TYPE temporal_dlq_admin_errors_total counter
temporal_dlq_admin_errors_total{method="GetDLQTasks",code="NotFound"} 1
temporal_dlq_admin_errors_total{method="DescribeDLQJob",code="Unavailable"} 1
# TYPE temporal_dlq_last_probe_timestamp_seconds gauge
`
	if got := scrape(t, tel); !strings.Contains(got, want) {
		t.Errorf("/metrics =\n%s\nwant it to contain\n%s", got, want)
	}
}

// execute.md:120: the drain plan gives "rows per task type (odd rows counted), the front's age, the jobs it would run and how many are paced cleanup jobs"; execute.md:123: an odd row is "reported with its message ID and task type"; execute.md:149: "Message IDs are allowed in logs". Every job outcome is a line, a repeated one too, and the drain ends with one summary line. The owner added a `waiting` line, so a wait for a foreign job is never silent.
func TestDrainLines(t *testing.T) {
	var out bytes.Buffer
	tel := telemetry.New(telemetry.NewLogger(&out), "drain", "v0.5.0")
	job := lane.Action{Kind: lane.Merge, Category: lane.Transfer, Min: 1, Max: 10, Rows: 10}
	steps := []struct {
		name  string
		print func()
		want  []string
	}{
		{"the plan", func() {
			tel.DrainPlan(lane.DrainPlan{
				Category:    lane.Timer,
				Min:         1,
				Through:     1100,
				Age:         7 * time.Hour,
				Types:       map[lane.TaskType]int{lane.UserTimer: 849, lane.DeleteHistoryEvent: 150, "STATE_MACHINE_OUTBOUND": 1},
				Odd:         []lane.OddRow{{ID: 950, Type: lane.UserTimer}, {ID: 980, Type: "STATE_MACHINE_OUTBOUND"}},
				Jobs:        3,
				CleanupJobs: 2,
			})
		}, []string{
			`{"level":"INFO","msg":"drain plan","task_category":"timer","min_id":1,"through":1100,"jobs":3,"cleanup_jobs":2,"age":"7h0m0s"}`,
			`{"level":"INFO","msg":"drain rows","task_category":"timer","task_type":"DELETE_HISTORY_EVENT","rows":150}`,
			`{"level":"INFO","msg":"drain rows","task_category":"timer","task_type":"STATE_MACHINE_OUTBOUND","rows":1}`,
			`{"level":"INFO","msg":"drain rows","task_category":"timer","task_type":"USER_TIMER","rows":849}`,
			`{"level":"WARN","msg":"odd row","task_category":"timer","message_id":950,"task_type":"USER_TIMER"}`,
			`{"level":"WARN","msg":"odd row","task_category":"timer","message_id":980,"task_type":"STATE_MACHINE_OUTBOUND"}`,
		}},
		{"a job failed twice", func() {
			tel.DrainJob(job, lane.ResultFailed)
			tel.DrainJob(job, lane.ResultFailed)
		}, []string{
			`{"level":"INFO","msg":"action","mode":"drain","action":"merge","task_category":"transfer","min_id":1,"max_id":10,"rows":10,"result":"failed"}`,
			`{"level":"INFO","msg":"action","mode":"drain","action":"merge","task_category":"transfer","min_id":1,"max_id":10,"rows":10,"result":"failed"}`,
		}},
		{"waiting out a foreign job", func() {
			tel.DrainWait(lane.Transfer, 5*time.Minute)
		}, []string{
			`{"level":"INFO","msg":"waiting","task_category":"transfer","next_check":"5m0s"}`,
		}},
		{"stopped at an odd row", func() {
			tel.DrainEnd(lane.DrainReport{Category: lane.Transfer, Through: 1000, Min: 700, Jobs: 2, Reason: lane.DrainReason(lane.EscalateOdd), Odd: &lane.OddRow{ID: 700, Type: lane.TransferActivityTask}})
		}, []string{
			`{"level":"WARN","msg":"drain end","task_category":"transfer","min_id":700,"through":1000,"jobs":2,"reason":"odd","message_id":700,"task_type":"TRANSFER_ACTIVITY_TASK"}`,
		}},
		{"through", func() {
			tel.DrainEnd(lane.DrainReport{Category: lane.Transfer, Through: 1100, Min: 1101, Jobs: 3, Reason: lane.DrainThrough})
		}, []string{
			`{"level":"INFO","msg":"drain end","task_category":"transfer","min_id":1101,"through":1100,"jobs":3,"reason":"through"}`,
		}},
	}
	for _, s := range steps {
		s.print()
		if got := lines(t, &out); !slices.Equal(got, s.want) {
			t.Errorf("%s: logged\n%s\nwant\n%s", s.name, strings.Join(got, "\n"), strings.Join(s.want, "\n"))
		}
	}
}

// operate.md:112: "`info` carries the two version strings"; server_version comes from the server, so the text format's escapes for `\`, `"` and a newline apply.
func TestInfoEscapesItsLabelValues(t *testing.T) {
	tel := telemetry.New(telemetry.NewLogger(io.Discard), "auto", "v0.4.0")
	tel.Publish(lane.Report{ProbedAt: probed, ServerVersion: "1.31.0 \"rc\\1\"\n"})
	want := `temporal_dlq_info{mode="auto",version="v0.4.0",server_version="1.31.0 \"rc\\1\"\n"} 1` + "\n"
	if got := scrape(t, tel); !strings.HasSuffix(got, want) {
		t.Errorf("/metrics =\n%s\nwant it to end with\n%s", got, want)
	}
}

// A running job shows as its rows and the rows merged so far; a progress line
// is logged only when those change, and both gauges drop to 0 once it ends.
func TestJobProgressShowsWhileTheJobRuns(t *testing.T) {
	var out bytes.Buffer
	tel := telemetry.New(telemetry.NewLogger(&out), "auto", "v0.4.0")
	tel.Progress(lane.Progress{Category: lane.Transfer, Rows: 500})
	tel.Progress(lane.Progress{Category: lane.Transfer, Rows: 500})
	tel.Progress(lane.Progress{Category: lane.Transfer, Rows: 500, Merged: 125})

	want := []string{
		`{"level":"INFO","msg":"job progress","task_category":"transfer","merged":0,"rows":500}`,
		`{"level":"INFO","msg":"job progress","task_category":"transfer","merged":125,"rows":500}`,
	}
	if got := lines(t, &out); !slices.Equal(got, want) {
		t.Errorf("lines =\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	running := scrape(t, tel)
	for _, s := range []string{
		`temporal_dlq_job_rows{task_category="transfer"} 500`,
		`temporal_dlq_job_merged_rows{task_category="transfer"} 125`,
		`temporal_dlq_job_rows{task_category="timer"} 0`,
	} {
		if !strings.Contains(running, s+"\n") {
			t.Errorf("/metrics while the job runs has no %s", s)
		}
	}

	tel.Progress(lane.Progress{Category: lane.Transfer})
	if got := lines(t, &out); len(got) != 0 {
		t.Errorf("the job ending logged %q, want nothing", got)
	}
	ended := scrape(t, tel)
	for _, s := range []string{
		`temporal_dlq_job_rows{task_category="transfer"} 0`,
		`temporal_dlq_job_merged_rows{task_category="transfer"} 0`,
	} {
		if !strings.Contains(ended, s+"\n") {
			t.Errorf("/metrics after the job has no %s", s)
		}
	}
}
