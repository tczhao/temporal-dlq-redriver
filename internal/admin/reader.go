package admin

import (
	"context"
	"strings"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// The server's QueueTypeHistoryDLQ (common/persistence/queue_v2.go:10), which
// no proto package exports.
const historyDLQ = 2

type Cluster struct {
	Name            string
	ServerVersion   string
	MatchingMembers int
	WorkerMembers   int
}

type Reader struct {
	client adminservice.AdminServiceClient
}

func NewReader(cc grpc.ClientConnInterface) *Reader {
	return &Reader{client: adminservice.NewAdminServiceClient(cc)}
}

func (r *Reader) ListQueues(ctx context.Context, pageSize int, token []byte) ([]lane.Queue, []byte, error) {
	resp, err := r.client.ListQueues(ctx, &adminservice.ListQueuesRequest{
		QueueType:     historyDLQ,
		PageSize:      int32(pageSize),
		NextPageToken: token,
	})
	if err != nil {
		return nil, nil, err
	}
	queues := make([]lane.Queue, len(resp.GetQueues()))
	for i, q := range resp.GetQueues() {
		queues[i] = lane.Queue{
			Name:  q.GetQueueName(),
			Min:   q.GetLastMessageId() - q.GetMessageCount() + 1,
			Last:  q.GetLastMessageId(),
			Count: q.GetMessageCount(),
		}
	}
	return queues, resp.GetNextPageToken(), nil
}

func (r *Reader) GetDLQTasks(ctx context.Context, category lane.Category, cluster string, pageSize int, token []byte) ([]lane.Row, []byte, error) {
	resp, err := r.client.GetDLQTasks(ctx, &adminservice.GetDLQTasksRequest{
		DlqKey:        dlqKey(category, cluster),
		PageSize:      int32(pageSize),
		NextPageToken: token,
	})
	if err != nil {
		return nil, nil, err
	}
	rows := make([]lane.Row, len(resp.GetDlqTasks()))
	for i, task := range resp.GetDlqTasks() {
		rows[i] = decode(category, task)
	}
	return rows, resp.GetNextPageToken(), nil
}

func dlqKey(category lane.Category, cluster string) *commonspb.HistoryDLQKey {
	return &commonspb.HistoryDLQKey{TaskCategory: int32(category), SourceCluster: cluster, TargetCluster: cluster}
}

type taskInfo interface {
	proto.Message
	GetNamespaceId() string
	GetWorkflowId() string
	GetRunId() string
	GetTaskType() enumsspb.TaskType
	GetVisibilityTime() *timestamppb.Timestamp
}

func decode(category lane.Category, task *commonspb.HistoryDLQTask) lane.Row {
	row := lane.Row{ID: task.GetMetadata().GetMessageId()}
	info := infoFor(category)
	blob := task.GetPayload().GetBlob()
	if info == nil || blob.GetEncodingType() != enumspb.ENCODING_TYPE_PROTO3 || proto.Unmarshal(blob.GetData(), info) != nil {
		return row
	}
	row.Type = lane.TaskType(strings.TrimPrefix(enumsspb.TaskType_name[int32(info.GetTaskType())], "TASK_TYPE_"))
	row.Run = lane.RunKey{NamespaceID: info.GetNamespaceId(), WorkflowID: info.GetWorkflowId(), RunID: info.GetRunId()}
	row.VisibilityTime = info.GetVisibilityTime().AsTime()
	row.Decodable = true
	return row
}

func infoFor(category lane.Category) taskInfo {
	switch category {
	case lane.Transfer:
		return &persistencespb.TransferTaskInfo{}
	case lane.Timer:
		return &persistencespb.TimerTaskInfo{}
	case lane.Visibility:
		return &persistencespb.VisibilityTaskInfo{}
	}
	return nil
}

func (r *Reader) GetNamespace(ctx context.Context, id string) (bool, error) {
	_, err := r.client.GetNamespace(ctx, &adminservice.GetNamespaceRequest{
		Attributes: &adminservice.GetNamespaceRequest_Id{Id: id},
	})
	if status.Code(err) == codes.NotFound {
		return false, nil
	}
	return err == nil, err
}

func (r *Reader) DeepHealthCheck(ctx context.Context) (bool, error) {
	resp, err := r.client.DeepHealthCheck(ctx, &adminservice.DeepHealthCheckRequest{})
	if err != nil {
		return false, err
	}
	return resp.GetState() == enumsspb.HEALTH_STATE_SERVING, nil
}

func (r *Reader) DescribeCluster(ctx context.Context) (Cluster, error) {
	resp, err := r.client.DescribeCluster(ctx, &adminservice.DescribeClusterRequest{})
	if err != nil {
		return Cluster{}, err
	}
	return Cluster{
		Name:            resp.GetClusterName(),
		ServerVersion:   resp.GetServerVersion(),
		MatchingMembers: members(resp, "matching"),
		WorkerMembers:   members(resp, "worker"),
	}, nil
}

func members(resp *adminservice.DescribeClusterResponse, role string) int {
	for _, ring := range resp.GetMembershipInfo().GetRings() {
		if ring.GetRole() == role {
			return int(ring.GetMemberCount())
		}
	}
	return 0
}
