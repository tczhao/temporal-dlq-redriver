package admin_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// encode builds a task blob the way the server's serialization.ProtoEncode
// does (common/persistence/serialization/codec.go:12-14, 34-41).
func encode(t *testing.T, m proto.Message) *commonpb.DataBlob {
	t.Helper()
	data, err := proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: data}
}

func TestGetDLQTasksDecodesRows(t *testing.T) {
	visible := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	stamp := timestamppb.New(visible)
	transfer := encode(t, &persistencespb.TransferTaskInfo{
		NamespaceId: run.NamespaceID, WorkflowId: run.WorkflowID, RunId: run.RunID,
		TaskType: enumsspb.TASK_TYPE_TRANSFER_ACTIVITY_TASK, VisibilityTime: stamp, TaskId: 4242,
	})
	timer := func(tt enumsspb.TaskType) *commonpb.DataBlob {
		return encode(t, &persistencespb.TimerTaskInfo{
			NamespaceId: run.NamespaceID, WorkflowId: run.WorkflowID, RunId: run.RunID,
			TaskType: tt, VisibilityTime: stamp, TaskId: 4243,
		})
	}
	visibility := encode(t, &persistencespb.VisibilityTaskInfo{
		NamespaceId: run.NamespaceID, WorkflowId: run.WorkflowID, RunId: run.RunID,
		TaskType: enumsspb.TASK_TYPE_VISIBILITY_START_EXECUTION, VisibilityTime: stamp, TaskId: 4244,
	})
	decoded := func(tt lane.TaskType) lane.Row {
		return lane.Row{ID: 7, Type: tt, Run: run, VisibilityTime: visible, Decodable: true}
	}
	cases := []struct {
		name     string
		category lane.Category
		blob     *commonpb.DataBlob
		want     lane.Row
	}{
		{"transfer activity", lane.Transfer, transfer, decoded(lane.TransferActivityTask)},
		{"timer user timer", lane.Timer, timer(enumsspb.TASK_TYPE_USER_TIMER), decoded(lane.UserTimer)},
		{"timer retention cleanup", lane.Timer, timer(enumsspb.TASK_TYPE_DELETE_HISTORY_EVENT), decoded(lane.DeleteHistoryEvent)},
		{"timer of a type the lane does not know", lane.Timer, timer(enumsspb.TASK_TYPE_STATE_MACHINE_TIMER), decoded("STATE_MACHINE_TIMER")},
		{"visibility start", lane.Visibility, visibility, decoded(lane.VisibilityStartExecution)},
		{"garbage", lane.Transfer, &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: []byte("not a task")}, lane.Row{ID: 7}},
		{"not proto3", lane.Transfer, &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_JSON, Data: transfer.GetData()}, lane.Row{ID: 7}},
		{"no blob", lane.Transfer, nil, lane.Row{ID: 7}},
		{"category without a task proto", lane.Category(7), transfer, lane.Row{ID: 7}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			f := &fake{replies: map[string]proto.Message{
				adminservice.AdminService_GetDLQTasks_FullMethodName: &adminservice.GetDLQTasksResponse{
					DlqTasks: []*commonspb.HistoryDLQTask{{
						Metadata: &commonspb.HistoryDLQTaskMetadata{MessageId: 7},
						Payload:  &commonspb.HistoryTask{ShardId: 3, Blob: c.blob},
					}},
					NextPageToken: []byte("next"),
				},
			}}
			rows, next, err := admin.NewReader(start(t, f)).GetDLQTasks(t.Context(), c.category, "active", 100, nil)
			if err != nil {
				t.Fatal(err)
			}
			if want := []lane.Row{c.want}; !reflect.DeepEqual(rows, want) {
				t.Errorf("rows = %+v, want %+v", rows, want)
			}
			if string(next) != "next" {
				t.Errorf("next = %q, want the server's token", next)
			}
		})
	}
}
