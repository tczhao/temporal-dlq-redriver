package telemetry

import (
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"google.golang.org/grpc/codes"
)

var (
	taskCategories    = []string{"transfer", "timer", "visibility", "other"}
	escalationReasons = []lane.EscalationReason{lane.EscalateOld, lane.EscalateRepeat, lane.EscalateMergeFailed, lane.EscalateOdd}
	holdReasons       = []lane.HoldReason{lane.HoldVersion, lane.HoldAccess, lane.HoldJob, lane.HoldPace, lane.HoldQuiet, lane.HoldStartup, lane.HoldRead, lane.HoldHistory, lane.HoldMatching, lane.HoldWorker}
	outcomes          = []outcome{
		{lane.Merge, lane.ResultOK}, {lane.Merge, lane.ResultFailed}, {lane.Merge, lane.ResultCancelled},
		{lane.Refresh, lane.ResultOK}, {lane.Refresh, lane.ResultFailed}, {lane.Refresh, lane.ResultGone},
	}
	methods = []string{
		"ListQueues", "GetDLQTasks", "GetNamespace", "DeepHealthCheck", "DescribeCluster",
		"MergeDLQTasks", "DescribeDLQJob", "CancelDLQJob", "RefreshWorkflowTasks",
	}
	escape = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`).Replace
)

func (t *Telemetry) ServeHTTP(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = io.WriteString(w, t.exposition())
}

func (t *Telemetry) exposition() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	var b strings.Builder
	t.writeQueues(&b)
	t.writeJobs(&b)
	t.writeActions(&b)
	family(&b, "temporal_dlq_last_probe_timestamp_seconds", "gauge")
	sample(&b, "temporal_dlq_last_probe_timestamp_seconds", seconds(t.probedAt))
	family(&b, "temporal_dlq_info", "gauge")
	sample(&b, "temporal_dlq_info", 1, "mode", t.mode, "version", t.version, "server_version", t.serverVersion)
	return b.String()
}

func (t *Telemetry) writeQueues(b *strings.Builder) {
	// Before the first good probe, 0 rows would tell alert 1 every queue is
	// empty and silence it.
	if !t.probedAt.IsZero() {
		family(b, "temporal_dlq_rows", "gauge")
		for _, c := range taskCategories {
			sample(b, "temporal_dlq_rows", float64(t.rows[c]), "task_category", c)
		}
	}
	family(b, "temporal_dlq_oldest_age_seconds", "gauge")
	for _, c := range taskCategories[:3] {
		sample(b, "temporal_dlq_oldest_age_seconds", t.ages[c], "task_category", c)
	}
	family(b, "temporal_dlq_escalated_rows", "gauge")
	for _, r := range escalationReasons {
		sample(b, "temporal_dlq_escalated_rows", float64(t.escalated[r]), "reason", string(r))
	}
	family(b, "temporal_dlq_holds", "gauge")
	for _, r := range holdReasons {
		sample(b, "temporal_dlq_holds", one(t.held[r]), "reason", string(r))
	}
}

func (t *Telemetry) writeJobs(b *strings.Builder) {
	family(b, "temporal_dlq_job_rows", "gauge")
	for _, c := range taskCategories[:3] {
		sample(b, "temporal_dlq_job_rows", float64(t.jobs[c].Rows), "task_category", c)
	}
	family(b, "temporal_dlq_job_merged_rows", "gauge")
	for _, c := range taskCategories[:3] {
		sample(b, "temporal_dlq_job_merged_rows", float64(t.jobs[c].Merged), "task_category", c)
	}
}

func (t *Telemetry) writeActions(b *strings.Builder) {
	family(b, "temporal_dlq_actions_total", "counter")
	for _, o := range outcomes {
		sample(b, "temporal_dlq_actions_total", float64(t.actions[o]), "action", string(o.action), "result", string(o.result))
	}
	family(b, "temporal_dlq_admin_errors_total", "counter")
	for _, m := range methods {
		for c := codes.Canceled; c <= codes.Unauthenticated; c++ {
			if n := t.failures[failure{m, c}]; n > 0 {
				sample(b, "temporal_dlq_admin_errors_total", float64(n), "method", m, "code", c.String())
			}
		}
	}
}

func family(b *strings.Builder, name, kind string) {
	fmt.Fprintf(b, "# TYPE %s %s\n", name, kind)
}

func sample(b *strings.Builder, name string, v float64, labels ...string) {
	var pairs []string
	for i := 0; i < len(labels); i += 2 {
		pairs = append(pairs, fmt.Sprintf(`%s="%s"`, labels[i], escape(labels[i+1])))
	}
	b.WriteString(name)
	if len(pairs) > 0 {
		b.WriteString("{" + strings.Join(pairs, ",") + "}")
	}
	fmt.Fprintf(b, " %s\n", strconv.FormatFloat(v, 'f', -1, 64))
}

func one(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

func seconds(at time.Time) float64 {
	if at.IsZero() {
		return 0
	}
	return float64(at.UnixNano()) / 1e9
}
