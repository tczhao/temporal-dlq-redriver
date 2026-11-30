package admin

import (
	"context"
	"errors"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
)

type JobState string

const (
	JobRunning   JobState = "running"
	JobCompleted JobState = "completed"
	JobFailed    JobState = "failed"
)

type Job struct {
	State     JobState
	StartTime time.Time
}

type Writer struct {
	client adminservice.AdminServiceClient
}

func NewWriter(cc grpc.ClientConnInterface) *Writer {
	return &Writer{client: adminservice.NewAdminServiceClient(cc)}
}

func JobToken(queue string) ([]byte, error) {
	return nil, errors.New("unimplemented")
}

func (w *Writer) MergeDLQTasks(ctx context.Context, category lane.Category, cluster string, maxID int64) ([]byte, error) {
	return nil, errors.New("unimplemented")
}

func (w *Writer) DescribeDLQJob(ctx context.Context, token []byte) (Job, error) {
	return Job{}, errors.New("unimplemented")
}

func (w *Writer) CancelDLQJob(ctx context.Context, token []byte, reason string) (bool, error) {
	return false, errors.New("unimplemented")
}

func (w *Writer) RefreshWorkflowTasks(ctx context.Context, run lane.RunKey) error {
	return errors.New("unimplemented")
}
