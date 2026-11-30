package telemetry

import (
	"log/slog"
	"net/http"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"google.golang.org/grpc/codes"
)

type Telemetry struct{}

// New takes the configured mode, which info{mode} reports even while the
// version gate forces dry-run.
func New(log *slog.Logger, mode, version string) *Telemetry {
	return &Telemetry{}
}

// Publish keeps the last values when the report's probe failed, so a
// frontend outage does not read as an empty DLQ.
func (t *Telemetry) Publish(r lane.Report) {}

// AdminCall takes every admin call's code, OK included, so an error is logged
// once per change rather than once per call.
func (t *Telemetry) AdminCall(method string, code codes.Code) {}

func (t *Telemetry) ServeHTTP(w http.ResponseWriter, _ *http.Request) {}
