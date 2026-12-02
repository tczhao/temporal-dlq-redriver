package admin_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/server/api/adminservice/v1"
	clusterspb "go.temporal.io/server/api/cluster/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	readTimeout  = 5 * time.Second
	writeTimeout = 10 * time.Second

	// The server's QueueTypeHistoryDLQ (common/persistence/queue_v2.go:10).
	historyDLQ = 2

	workflowID = "wf-checkout-1"
)

var (
	jobToken = []byte("job-token")
	run      = lane.RunKey{NamespaceID: "ns-id", WorkflowID: workflowID, RunID: "run-id"}
)

type rpc struct {
	name    string
	method  string
	timeout time.Duration
	invoke  func(context.Context, *admin.Reader, *admin.Writer) error
	want    proto.Message
}

var rpcs = []rpc{
	{
		name:    "ListQueues",
		method:  adminservice.AdminService_ListQueues_FullMethodName,
		timeout: readTimeout,
		invoke: func(ctx context.Context, r *admin.Reader, _ *admin.Writer) error {
			_, _, err := r.ListQueues(ctx, 100, []byte("page"))
			return err
		},
		want: &adminservice.ListQueuesRequest{QueueType: historyDLQ, PageSize: 100, NextPageToken: []byte("page")},
	},
	{
		name:    "GetDLQTasks",
		method:  adminservice.AdminService_GetDLQTasks_FullMethodName,
		timeout: readTimeout,
		invoke: func(ctx context.Context, r *admin.Reader, _ *admin.Writer) error {
			_, _, err := r.GetDLQTasks(ctx, lane.Timer, "active", 1, []byte("page"))
			return err
		},
		want: &adminservice.GetDLQTasksRequest{
			DlqKey:        &commonspb.HistoryDLQKey{TaskCategory: 2, SourceCluster: "active", TargetCluster: "active"},
			PageSize:      1,
			NextPageToken: []byte("page"),
		},
	},
	{
		name:    "GetNamespace",
		method:  adminservice.AdminService_GetNamespace_FullMethodName,
		timeout: readTimeout,
		invoke: func(ctx context.Context, r *admin.Reader, _ *admin.Writer) error {
			_, err := r.GetNamespace(ctx, "ns-id")
			return err
		},
		want: &adminservice.GetNamespaceRequest{Attributes: &adminservice.GetNamespaceRequest_Id{Id: "ns-id"}},
	},
	{
		name:    "DeepHealthCheck",
		method:  adminservice.AdminService_DeepHealthCheck_FullMethodName,
		timeout: readTimeout,
		invoke: func(ctx context.Context, r *admin.Reader, _ *admin.Writer) error {
			_, err := r.DeepHealthCheck(ctx)
			return err
		},
		want: &adminservice.DeepHealthCheckRequest{},
	},
	{
		name:    "DescribeCluster",
		method:  adminservice.AdminService_DescribeCluster_FullMethodName,
		timeout: readTimeout,
		invoke: func(ctx context.Context, r *admin.Reader, _ *admin.Writer) error {
			_, err := r.DescribeCluster(ctx)
			return err
		},
		want: &adminservice.DescribeClusterRequest{},
	},
	{
		name:    "MergeDLQTasks",
		method:  adminservice.AdminService_MergeDLQTasks_FullMethodName,
		timeout: writeTimeout,
		invoke: func(ctx context.Context, _ *admin.Reader, w *admin.Writer) error {
			_, err := w.MergeDLQTasks(ctx, lane.Transfer, "active", 1700)
			return err
		},
		want: &adminservice.MergeDLQTasksRequest{
			DlqKey:                   &commonspb.HistoryDLQKey{TaskCategory: 1, SourceCluster: "active", TargetCluster: "active"},
			InclusiveMaxTaskMetadata: &commonspb.HistoryDLQTaskMetadata{MessageId: 1700},
			BatchSize:                25,
		},
	},
	{
		name:    "DescribeDLQJob",
		method:  adminservice.AdminService_DescribeDLQJob_FullMethodName,
		timeout: writeTimeout,
		invoke: func(ctx context.Context, _ *admin.Reader, w *admin.Writer) error {
			_, err := w.DescribeDLQJob(ctx, jobToken)
			return err
		},
		want: &adminservice.DescribeDLQJobRequest{JobToken: jobToken},
	},
	{
		name:    "CancelDLQJob",
		method:  adminservice.AdminService_CancelDLQJob_FullMethodName,
		timeout: writeTimeout,
		invoke: func(ctx context.Context, _ *admin.Reader, w *admin.Writer) error {
			_, err := w.CancelDLQJob(ctx, jobToken, "temporal-dlq-redriver deadline")
			return err
		},
		want: &adminservice.CancelDLQJobRequest{JobToken: jobToken, Reason: "temporal-dlq-redriver deadline"},
	},
	{
		name:    "RefreshWorkflowTasks",
		method:  adminservice.AdminService_RefreshWorkflowTasks_FullMethodName,
		timeout: writeTimeout,
		invoke: func(ctx context.Context, _ *admin.Reader, w *admin.Writer) error {
			return w.RefreshWorkflowTasks(ctx, run)
		},
		want: &adminservice.RefreshWorkflowTasksRequest{
			NamespaceId: "ns-id",
			Execution:   &commonpb.WorkflowExecution{WorkflowId: workflowID, RunId: "run-id"},
		},
	},
}

func TestEachMethodSendsItsRequestWithItsDeadline(t *testing.T) {
	for _, c := range rpcs {
		t.Run(c.name, func(t *testing.T) {
			f := &fake{}
			cc := start(t, f)
			_ = c.invoke(t.Context(), admin.NewReader(cc), admin.NewWriter(cc, 25))
			calls := f.seen()
			if len(calls) != 1 {
				t.Fatalf("fake saw %d calls, want 1", len(calls))
			}
			got := calls[0]
			if got.method != c.method {
				t.Errorf("method = %s, want %s", got.method, c.method)
			}
			if !proto.Equal(got.req, c.want) {
				t.Errorf("request = %v, want %v", got.req, c.want)
			}
			if got.timeout > c.timeout || got.timeout < c.timeout-time.Second {
				t.Errorf("deadline in %v, want just under %v", got.timeout, c.timeout)
			}
		})
	}
}

func TestErrorsCarryOnlyMethodAndCode(t *testing.T) {
	for _, c := range rpcs {
		t.Run(c.name, func(t *testing.T) {
			f := &fake{err: status.Error(codes.Unavailable, "workflow "+workflowID+" in namespace ns-id is busy")}
			cc := start(t, f)
			err := c.invoke(t.Context(), admin.NewReader(cc), admin.NewWriter(cc, 25))
			var e *admin.Error
			if !errors.As(err, &e) {
				t.Fatalf("err is %T, want *admin.Error", err)
			}
			if *e != (admin.Error{Method: c.name, Code: codes.Unavailable}) {
				t.Errorf("err = %+v, want method %s and code Unavailable", *e, c.name)
			}
			if status.Code(err) != codes.Unavailable {
				t.Errorf("status.Code = %v, want Unavailable", status.Code(err))
			}
			texts := []string{fmt.Sprintf("%+v", err), status.Convert(err).Message()}
			for u := err; u != nil; u = errors.Unwrap(u) {
				texts = append(texts, u.Error())
			}
			for _, s := range texts {
				if strings.Contains(s, workflowID) || strings.Contains(s, "ns-id") {
					t.Errorf("error text %q carries an ID", s)
				}
			}
		})
	}
}

func TestAddTasksIsRejectedBeforeItLeaves(t *testing.T) {
	f := &fake{}
	cc := start(t, f)
	err := cc.Invoke(t.Context(), adminservice.AdminService_AddTasks_FullMethodName,
		&adminservice.AddTasksRequest{ShardId: 1}, &adminservice.AddTasksResponse{})
	if status.Code(err) != codes.PermissionDenied {
		t.Errorf("code = %v, want PermissionDenied", status.Code(err))
	}
	if n := len(f.seen()); n != 0 {
		t.Errorf("fake saw %d calls, want 0", n)
	}
}

func TestOnlyTheNineWrappedMethodsLeave(t *testing.T) {
	f := &fake{}
	cc := start(t, f)
	desc := adminservice.AdminService_ServiceDesc
	for _, m := range desc.Methods {
		method := "/" + desc.ServiceName + "/" + m.MethodName
		if slices.ContainsFunc(rpcs, func(c rpc) bool { return c.method == method }) {
			continue
		}
		err := cc.Invoke(t.Context(), method, &emptypb.Empty{}, &emptypb.Empty{})
		if status.Code(err) != codes.PermissionDenied {
			t.Errorf("%s: code = %v, want PermissionDenied", m.MethodName, status.Code(err))
		}
	}
	for _, s := range desc.Streams {
		method := "/" + desc.ServiceName + "/" + s.StreamName
		_, err := cc.NewStream(t.Context(), &grpc.StreamDesc{
			StreamName:    s.StreamName,
			ServerStreams: s.ServerStreams,
			ClientStreams: s.ClientStreams,
		}, method)
		if status.Code(err) != codes.PermissionDenied {
			t.Errorf("%s: code = %v, want PermissionDenied", s.StreamName, status.Code(err))
		}
	}
	if n := len(f.seen()); n != 0 {
		t.Errorf("fake saw %d calls, want 0", n)
	}
}

func TestJobTokenNamesTheQueuesLatestJob(t *testing.T) {
	tok, err := admin.JobToken("1_active_active_AbCdEfGh")
	if err != nil {
		t.Fatal(err)
	}
	var got adminservice.DLQJobToken
	if err := proto.Unmarshal(tok, &got); err != nil {
		t.Fatal(err)
	}
	if got.GetWorkflowId() != "manage-dlq-tasks-1_active_active_AbCdEfGh" {
		t.Errorf("workflow ID = %q", got.GetWorkflowId())
	}
	if got.GetRunId() != "" {
		t.Errorf("run ID = %q, want empty for the latest run", got.GetRunId())
	}
}

// execute.md Ownership: "Before every MergeDLQTasks, `DescribeDLQJob` with a token the lane builds ... That describes the queue's latest job."
func TestDescribeLatestJobDescribesTheQueuesLatestJob(t *testing.T) {
	const queue = "1_active_active_AbCdEfGh"
	started := time.Date(2026, 11, 30, 11, 58, 0, 0, time.UTC)
	f := &fake{replies: map[string]proto.Message{
		adminservice.AdminService_DescribeDLQJob_FullMethodName: &adminservice.DescribeDLQJobResponse{
			OperationState: enumsspb.DLQ_OPERATION_STATE_RUNNING,
			StartTime:      timestamppb.New(started),
		},
	}}
	job, err := admin.NewWriter(start(t, f), 25).DescribeLatestJob(t.Context(), queue)
	if err != nil {
		t.Fatal(err)
	}
	if job.State != lane.JobRunning || !job.StartTime.Equal(started) {
		t.Errorf("job = %+v, want running, started %v", job, started)
	}
	calls := f.seen()
	if len(calls) != 1 || calls[0].method != adminservice.AdminService_DescribeDLQJob_FullMethodName {
		t.Fatalf("calls = %+v, want one DescribeDLQJob", calls)
	}
	want, err := admin.JobToken(queue)
	if err != nil {
		t.Fatal(err)
	}
	if got := calls[0].req.(*adminservice.DescribeDLQJobRequest).GetJobToken(); !bytes.Equal(got, want) {
		t.Errorf("job token = %q, want the queue's JobToken", got)
	}
}

func TestListQueuesDerivesMin(t *testing.T) {
	f := &fake{replies: map[string]proto.Message{
		adminservice.AdminService_ListQueues_FullMethodName: &adminservice.ListQueuesResponse{
			Queues: []*adminservice.ListQueuesResponse_QueueInfo{
				{QueueName: "1_active_active_AbCdEfGh", MessageCount: 3, LastMessageId: 12},
				{QueueName: "2_active_active_IjKlMnOp", MessageCount: 0, LastMessageId: 5},
			},
			NextPageToken: []byte("next"),
		},
	}}
	queues, next, err := admin.NewReader(start(t, f)).ListQueues(t.Context(), 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []lane.Queue{
		{Name: "1_active_active_AbCdEfGh", Min: 10, Last: 12, Count: 3},
		{Name: "2_active_active_IjKlMnOp", Min: 6, Last: 5, Count: 0},
	}
	if !reflect.DeepEqual(queues, want) {
		t.Errorf("queues = %+v, want %+v", queues, want)
	}
	if string(next) != "next" {
		t.Errorf("next = %q, want the server's token", next)
	}
}

func TestGetNamespaceKeepsOnlyFoundOrNot(t *testing.T) {
	cases := []struct {
		name string
		f    *fake
		want bool
	}{
		{"found", &fake{replies: map[string]proto.Message{
			adminservice.AdminService_GetNamespace_FullMethodName: &adminservice.GetNamespaceResponse{},
		}}, true},
		{"deleted", &fake{err: status.Error(codes.NotFound, "namespace ns-id not found")}, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			found, err := admin.NewReader(start(t, c.f)).GetNamespace(t.Context(), "ns-id")
			if err != nil || found != c.want {
				t.Errorf("GetNamespace = %v, %v; want %v, nil", found, err, c.want)
			}
		})
	}
}

func TestDeepHealthCheckIsHealthyOnlyWhenServing(t *testing.T) {
	cases := map[enumsspb.HealthState]bool{
		enumsspb.HEALTH_STATE_SERVING:          true,
		enumsspb.HEALTH_STATE_NOT_SERVING:      false,
		enumsspb.HEALTH_STATE_DECLINED_SERVING: false,
		enumsspb.HEALTH_STATE_UNSPECIFIED:      false,
	}
	for state, want := range cases {
		t.Run(state.String(), func(t *testing.T) {
			f := &fake{replies: map[string]proto.Message{
				adminservice.AdminService_DeepHealthCheck_FullMethodName: &adminservice.DeepHealthCheckResponse{State: state},
			}}
			serving, err := admin.NewReader(start(t, f)).DeepHealthCheck(t.Context())
			if err != nil || serving != want {
				t.Errorf("DeepHealthCheck = %v, %v; want %v, nil", serving, err, want)
			}
		})
	}
}

func TestDescribeClusterCountsRingMembers(t *testing.T) {
	ring := func(role string, n int32) *clusterspb.RingInfo {
		return &clusterspb.RingInfo{Role: role, MemberCount: n}
	}
	cases := []struct {
		name  string
		rings []*clusterspb.RingInfo
		want  lane.Cluster
	}{
		{
			name:  "every ring",
			rings: []*clusterspb.RingInfo{ring("frontend", 2), ring("history", 3), ring("matching", 2), ring("worker", 1)},
			want:  lane.Cluster{Name: "active", ServerVersion: "1.30.8", MatchingMembers: 2, WorkerMembers: 1},
		},
		{
			name:  "no worker ring",
			rings: []*clusterspb.RingInfo{ring("frontend", 2), ring("history", 3), ring("matching", 2)},
			want:  lane.Cluster{Name: "active", ServerVersion: "1.30.8", MatchingMembers: 2, WorkerMembers: 0},
		},
		{
			name:  "empty matching ring",
			rings: []*clusterspb.RingInfo{ring("matching", 0), ring("worker", 1)},
			want:  lane.Cluster{Name: "active", ServerVersion: "1.30.8", MatchingMembers: 0, WorkerMembers: 1},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := &fake{replies: map[string]proto.Message{
				adminservice.AdminService_DescribeCluster_FullMethodName: &adminservice.DescribeClusterResponse{
					ClusterName:    "active",
					ServerVersion:  "1.30.8",
					MembershipInfo: &clusterspb.MembershipInfo{Rings: c.rings},
				},
			}}
			got, err := admin.NewReader(start(t, f)).DescribeCluster(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if got != c.want {
				t.Errorf("cluster = %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestDescribeDLQJobGivesStateAndStart(t *testing.T) {
	started := time.Date(2026, 11, 30, 11, 58, 0, 0, time.UTC)
	cases := map[enumsspb.DLQOperationState]lane.JobState{
		enumsspb.DLQ_OPERATION_STATE_RUNNING:   lane.JobRunning,
		enumsspb.DLQ_OPERATION_STATE_COMPLETED: lane.JobCompleted,
		enumsspb.DLQ_OPERATION_STATE_FAILED:    lane.JobFailed,
	}
	for state, want := range cases {
		t.Run(state.String(), func(t *testing.T) {
			f := &fake{replies: map[string]proto.Message{
				adminservice.AdminService_DescribeDLQJob_FullMethodName: &adminservice.DescribeDLQJobResponse{
					OperationType:  enumsspb.DLQ_OPERATION_TYPE_MERGE,
					OperationState: state,
					StartTime:      timestamppb.New(started),
					MaxMessageId:   1700,
				},
			}}
			job, err := admin.NewWriter(start(t, f), 25).DescribeDLQJob(t.Context(), jobToken)
			if err != nil {
				t.Fatal(err)
			}
			if job.State != want || !job.StartTime.Equal(started) {
				t.Errorf("job = %+v, want %s started %v", job, want, started)
			}
		})
	}
}

func TestMergeAndCancelReturnTheServersAnswer(t *testing.T) {
	f := &fake{replies: map[string]proto.Message{
		adminservice.AdminService_MergeDLQTasks_FullMethodName: &adminservice.MergeDLQTasksResponse{JobToken: jobToken},
		adminservice.AdminService_CancelDLQJob_FullMethodName:  &adminservice.CancelDLQJobResponse{Canceled: true},
	}}
	w := admin.NewWriter(start(t, f), 25)
	tok, err := w.MergeDLQTasks(t.Context(), lane.Transfer, "active", 1700)
	if err != nil || !bytes.Equal(tok, jobToken) {
		t.Errorf("MergeDLQTasks = %q, %v; want the server's token", tok, err)
	}
	canceled, err := w.CancelDLQJob(t.Context(), jobToken, "temporal-dlq-redriver deadline")
	if err != nil || !canceled {
		t.Errorf("CancelDLQJob = %v, %v; want true, nil", canceled, err)
	}
}

// operate.md:34: `--batch-size` is the "Server BatchSize per job".
func TestMergeSendsTheConfiguredBatchSize(t *testing.T) {
	f := &fake{}
	_, _ = admin.NewWriter(start(t, f), 40).MergeDLQTasks(t.Context(), lane.Transfer, "active", 1700)
	calls := f.seen()
	if len(calls) != 1 {
		t.Fatalf("fake saw %d calls, want 1", len(calls))
	}
	if got := calls[0].req.(*adminservice.MergeDLQTasksRequest).GetBatchSize(); got != 40 {
		t.Errorf("BatchSize = %d, want 40", got)
	}
}

func TestDescribeDLQJobGivesTheRowsMergedSoFar(t *testing.T) {
	f := &fake{replies: map[string]proto.Message{
		adminservice.AdminService_DescribeDLQJob_FullMethodName: &adminservice.DescribeDLQJobResponse{
			OperationType:          enumsspb.DLQ_OPERATION_TYPE_MERGE,
			OperationState:         enumsspb.DLQ_OPERATION_STATE_RUNNING,
			MaxMessageId:           1700,
			LastProcessedMessageId: 1324,
			MessagesProcessed:      125,
		},
	}}
	job, err := admin.NewWriter(start(t, f), 25).DescribeDLQJob(t.Context(), jobToken)
	if err != nil {
		t.Fatal(err)
	}
	if job.Merged != 125 {
		t.Errorf("merged = %d, want the server's 125 messages processed", job.Merged)
	}
}
