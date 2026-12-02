package admin

import (
	"context"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/api/adminservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

var _ lane.Writer = (*Writer)(nil)

type Writer struct {
	client    adminservice.AdminServiceClient
	batchSize int32
}

func NewWriter(cc grpc.ClientConnInterface, batchSize int) *Writer {
	return &Writer{client: adminservice.NewAdminServiceClient(cc), batchSize: int32(batchSize)}
}

// JobToken names the latest job on a queue: the server's workflow ID for it
// (service/frontend/admin_handler.go:2336-2347) with an empty run ID.
func JobToken(queue string) ([]byte, error) {
	return proto.Marshal(&adminservice.DLQJobToken{WorkflowId: "manage-dlq-tasks-" + queue})
}

func (w *Writer) MergeDLQTasks(ctx context.Context, category lane.Category, cluster string, maxID int64) ([]byte, error) {
	resp, err := w.client.MergeDLQTasks(ctx, &adminservice.MergeDLQTasksRequest{
		DlqKey:                   dlqKey(category, cluster),
		InclusiveMaxTaskMetadata: &commonspb.HistoryDLQTaskMetadata{MessageId: maxID},
		BatchSize:                w.batchSize,
	})
	if err != nil {
		return nil, err
	}
	return resp.GetJobToken(), nil
}

func (w *Writer) DescribeLatestJob(ctx context.Context, queue string) (lane.Job, error) {
	token, err := JobToken(queue)
	if err != nil {
		return lane.Job{}, err
	}
	return w.DescribeDLQJob(ctx, token)
}

func (w *Writer) DescribeDLQJob(ctx context.Context, token []byte) (lane.Job, error) {
	resp, err := w.client.DescribeDLQJob(ctx, &adminservice.DescribeDLQJobRequest{JobToken: token})
	if err != nil {
		return lane.Job{}, err
	}
	return lane.Job{State: jobState(resp.GetOperationState()), StartTime: resp.GetStartTime().AsTime(), Merged: resp.GetMessagesProcessed()}, nil
}

func jobState(s enumsspb.DLQOperationState) lane.JobState {
	switch s {
	case enumsspb.DLQ_OPERATION_STATE_RUNNING:
		return lane.JobRunning
	case enumsspb.DLQ_OPERATION_STATE_COMPLETED:
		return lane.JobCompleted
	}
	return lane.JobFailed
}

func (w *Writer) CancelDLQJob(ctx context.Context, token []byte, reason string) (bool, error) {
	resp, err := w.client.CancelDLQJob(ctx, &adminservice.CancelDLQJobRequest{JobToken: token, Reason: reason})
	if err != nil {
		return false, err
	}
	return resp.GetCanceled(), nil
}

func (w *Writer) RefreshWorkflowTasks(ctx context.Context, run lane.RunKey) error {
	_, err := w.client.RefreshWorkflowTasks(ctx, &adminservice.RefreshWorkflowTasksRequest{
		NamespaceId: run.NamespaceID,
		Execution:   &commonpb.WorkflowExecution{WorkflowId: run.WorkflowID, RunId: run.RunID},
	})
	return err
}
