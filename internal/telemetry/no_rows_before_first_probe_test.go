package telemetry_test

import (
	"io"
	"strings"
	"testing"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"github.com/tczhao/temporal-dlq-redriver/internal/telemetry"
)

// operate.md alert 1: "Built from the server's counter, so it fires even when
// the lane is down". Its `unless` drops a category the lane reports at 0 rows,
// so until the first good probe the lane reports no rows at all, not 0.
func TestNoRowsAreReportedBeforeTheFirstGoodProbe(t *testing.T) {
	tel := telemetry.New(telemetry.NewLogger(io.Discard), "auto", "v0.4.0")
	if got := scrape(t, tel); strings.Contains(got, "temporal_dlq_rows") {
		t.Errorf("a fresh lane's /metrics =\n%s\nwant no temporal_dlq_rows", got)
	}
	tel.Publish(lane.Report{ServerVersion: "1.30.8"})
	if got := scrape(t, tel); strings.Contains(got, "temporal_dlq_rows") {
		t.Errorf("after a failed first probe /metrics =\n%s\nwant no temporal_dlq_rows", got)
	}
	tel.Publish(lane.Report{ProbedAt: probed, ServerVersion: "1.30.8", Queues: []lane.Queue{inScope(lane.Transfer, 1, 4, 0)}})
	got := scrape(t, tel)
	for _, s := range []string{
		`temporal_dlq_rows{task_category="transfer"} 4`,
		`temporal_dlq_rows{task_category="timer"} 0`,
	} {
		if !strings.Contains(got, s+"\n") {
			t.Errorf("after the first good probe /metrics has no %s", s)
		}
	}
}
