//go:build e2e

package e2e

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/server/api/adminservice/v1"
	enumsspb "go.temporal.io/server/api/enums/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// historyDLQ is the server's QueueTypeHistoryDLQ (common/persistence/queue_v2.go).
const historyDLQ = 2

var cassandra = os.Getenv("E2E_DB") == "cassandra"

// seedTask is the real DLQ row every planted row copies: a parked transfer
// activity task, captured once. Planted rows keep its namespace and workflow
// ID unless told otherwise, so its shard ID stays right for AddTasks.
type seedTask struct {
	shard int32
	info  *persistencespb.TransferTaskInfo
}

var (
	seedOnce sync.Once
	seeded   *seedTask
)

func seed(t *testing.T) *seedTask {
	t.Helper()
	seedOnce.Do(func() {
		const id = "dlq-e2e-seed"
		park(t, id, 1)
		seeded = capture(t, id)
		empty(t)
	})
	if seeded == nil {
		t.Fatal("no seed row")
	}
	return seeded
}

func capture(t *testing.T, id string) *seedTask {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := adm.GetDLQTasks(ctx, &adminservice.GetDLQTasksRequest{DlqKey: key(lane.Transfer), PageSize: 100})
	if err != nil {
		t.Fatal(err)
	}
	for _, task := range resp.GetDlqTasks() {
		info := &persistencespb.TransferTaskInfo{}
		if proto.Unmarshal(task.GetPayload().GetBlob().GetData(), info) == nil && info.GetWorkflowId() == id {
			return &seedTask{shard: task.GetPayload().GetShardId(), info: info}
		}
	}
	t.Fatalf("no parked row of %s to copy", id)
	return nil
}

// row is one planted row. An empty namespace, run or type keeps the seed's;
// a zero due time is now. Timer rows need a type.
type row struct {
	ns, run string
	typ     enumsspb.TaskType
	due     time.Time
}

// runs gives n rows like r, each with a run of its own.
func runs(n int, r row) []row {
	rows := make([]row, n)
	for i := range rows {
		rows[i] = r
		rows[i].run = newUUID()
	}
	return rows
}

func (s *seedTask) payload(c lane.Category, r row) []byte {
	ns, run := cmp.Or(r.ns, s.info.GetNamespaceId()), cmp.Or(r.run, s.info.GetRunId())
	due := timestamppb.Now()
	if !r.due.IsZero() {
		due = timestamppb.New(r.due)
	}
	var info proto.Message
	switch c {
	case lane.Transfer:
		copied := proto.Clone(s.info).(*persistencespb.TransferTaskInfo)
		copied.NamespaceId, copied.RunId, copied.TaskType, copied.VisibilityTime = ns, run, cmp.Or(r.typ, copied.GetTaskType()), due
		info = copied
	case lane.Timer:
		info = &persistencespb.TimerTaskInfo{NamespaceId: ns, WorkflowId: s.info.GetWorkflowId(), RunId: run, TaskType: r.typ, TaskId: s.info.GetTaskId(), VisibilityTime: due}
	case lane.Visibility:
		info = &persistencespb.VisibilityTaskInfo{NamespaceId: ns, WorkflowId: s.info.GetWorkflowId(), RunId: run, TaskType: cmp.Or(r.typ, enumsspb.TASK_TYPE_VISIBILITY_UPSERT_EXECUTION), TaskId: s.info.GetTaskId(), VisibilityTime: due}
	}
	blob, _ := proto.Marshal(info)
	task, _ := proto.Marshal(&persistencespb.HistoryTask{ShardId: s.shard, Blob: &commonpb.DataBlob{EncodingType: enumspb.ENCODING_TYPE_PROTO3, Data: blob}})
	return task
}

// plant inserts rows straight into c's queue from its last ID + 1, as the
// server's own enqueue does, and gives the first row's ID.
func (s *seedTask) plant(t *testing.T, c lane.Category, rows ...row) int64 {
	t.Helper()
	name := lane.QueueName(c, cluster)
	first := int64(0)
	if q, ok := queueNamed(t, name); ok {
		first = q.Last + 1
	}
	payloads := make([][]byte, len(rows))
	for i, r := range rows {
		payloads[i] = s.payload(c, r)
		remember(r.ns, r.run)
	}
	insert(t, name, first, payloads)
	if q, _ := queueNamed(t, name); q.Last != first+int64(len(rows))-1 {
		t.Fatalf("planted %d rows from ID %d, but the queue's last ID is %d", len(rows), first, q.Last)
	}
	return first
}

// insert writes the rows with the database's own client. The queue's metadata
// row is created when the server never wrote one.
func insert(t *testing.T, queue string, first int64, payloads [][]byte) {
	t.Helper()
	meta, _ := proto.Marshal(&persistencespb.Queue{Partitions: map[int32]*persistencespb.QueuePartition{0: {}}})
	enc := enumspb.ENCODING_TYPE_PROTO3.String()
	var b strings.Builder
	client := []string{"postgres", "psql", "-U", "temporal", "-d", "temporal", "-v", "ON_ERROR_STOP=1", "-q"}
	if cassandra {
		client = []string{"cassandra", "sh", "-c", "cat > /tmp/plant.cql && cqlsh -k temporal -f /tmp/plant.cql"}
		fmt.Fprintf(&b, "INSERT INTO queues (queue_type, queue_name, metadata_payload, metadata_encoding, version) VALUES (%d, '%s', %s, '%s', 0) IF NOT EXISTS;\n", historyDLQ, queue, literal(meta), enc)
	} else {
		fmt.Fprintf(&b, "INSERT INTO queues (queue_type, queue_name, metadata_payload, metadata_encoding) VALUES (%d, '%s', %s, '%s') ON CONFLICT DO NOTHING;\n", historyDLQ, queue, literal(meta), enc)
	}
	for i, p := range payloads {
		fmt.Fprintf(&b, "INSERT INTO queue_messages (queue_type, queue_name, queue_partition, message_id, message_payload, message_encoding) VALUES (%d, '%s', 0, %d, %s, '%s');\n", historyDLQ, queue, first+int64(i), literal(p), enc)
	}
	cmd := exec.Command("docker", append([]string{"compose", "exec", "-T"}, client...)...)
	cmd.Stdin = strings.NewReader(b.String())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("plant into %s: %v\n%s", queue, err, out)
	}
}

func literal(b []byte) string {
	if cassandra {
		return fmt.Sprintf("0x%x", b)
	}
	return fmt.Sprintf(`'\x%x'`, b)
}
