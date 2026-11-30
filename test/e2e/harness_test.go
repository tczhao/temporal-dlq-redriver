//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tczhao/temporal-dlq-redriver/internal/admin"
	"github.com/tczhao/temporal-dlq-redriver/internal/lane"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	address   = "127.0.0.1:7233"
	namespace = "e2e"
	identity  = "e2e"
)

var (
	bin      string
	frontend workflowservice.WorkflowServiceClient
	adm      adminservice.AdminServiceClient
	reader   *admin.Reader
	cluster  string
	transfer string
)

func TestMain(m *testing.M) {
	code, err := setup(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, "e2e:", err)
		code = 1
	}
	os.Exit(code)
}

func setup(m *testing.M) (int, error) {
	dir, err := os.MkdirTemp("", "e2e")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(dir)
	bin = filepath.Join(dir, "temporal-dlq-redriver")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/temporal-dlq-redriver").CombinedOutput(); err != nil {
		return 0, fmt.Errorf("build: %w\n%s", err, out)
	}
	conn, err := grpc.NewClient(address, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	frontend = workflowservice.NewWorkflowServiceClient(conn)
	adm = adminservice.NewAdminServiceClient(conn)
	reader = admin.NewReader(conn)
	if err := retry(3*time.Minute, healthy); err != nil {
		return 0, err
	}
	if err := register(); err != nil {
		return 0, err
	}
	return m.Run(), nil
}

// healthy wants every ring populated and history serving, the lane's own
// guards.
func healthy() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := reader.DescribeCluster(ctx)
	if err != nil {
		return err
	}
	if c.MatchingMembers == 0 || c.WorkerMembers == 0 {
		return fmt.Errorf("rings: matching %d, worker %d", c.MatchingMembers, c.WorkerMembers)
	}
	serving, err := reader.DeepHealthCheck(ctx)
	if err != nil {
		return err
	}
	if !serving {
		return errors.New("history is not serving")
	}
	cluster, transfer = c.Name, lane.QueueName(lane.Transfer, c.Name)
	return nil
}

func register() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := frontend.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        namespace,
		WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	})
	if status.Code(err) == codes.AlreadyExists {
		return nil
	}
	return err
}

func retry(within time.Duration, check func() error) error {
	deadline := time.Now().Add(within)
	for {
		err := check()
		if err == nil || time.Now().After(deadline) {
			return err
		}
		time.Sleep(time.Second)
	}
}

func eventually(t *testing.T, within time.Duration, check func() error) {
	t.Helper()
	if err := retry(within, check); err != nil {
		t.Fatalf("after %s: %v", within, err)
	}
}

func compose(args ...string) error {
	out, err := exec.Command("docker", append([]string{"compose", "-f", "compose.yaml"}, args...)...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker compose %s: %w\n%s", strings.Join(args, " "), err, out)
	}
	return nil
}

func mustCompose(t *testing.T, args ...string) {
	t.Helper()
	if err := compose(args...); err != nil {
		t.Fatal(err)
	}
}

// park parks activity tasks for real: the test holds the workflow task while
// it stops matching, so every activity task the reply schedules fails
// history.TaskDLQUnexpectedErrorAttempts times in a row. The workflow ID is
// also its task queue.
func park(t *testing.T, id string, activities int) {
	t.Helper()
	startWorkflow(t, id)
	token := pollWorkflowTask(t, id)
	mustCompose(t, "stop", "matching")
	t.Cleanup(func() { _ = compose("start", "matching") })
	commands := make([]*commandpb.Command, activities)
	for i := range commands {
		commands[i] = scheduleActivity(id, i)
	}
	completeWorkflowTask(t, token, commands...)
	eventually(t, 3*time.Minute, func() error {
		n, err := parked(id)
		if err == nil && n < activities {
			err = fmt.Errorf("%d of %d activity tasks parked", n, activities)
		}
		return err
	})
	mustCompose(t, "start", "matching")
	eventually(t, 2*time.Minute, healthy)
}

func parked(id string) (int, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	n := 0
	var token []byte
	for {
		rows, next, err := reader.GetDLQTasks(ctx, lane.Transfer, cluster, 100, token)
		if err != nil {
			return 0, err
		}
		for _, r := range rows {
			if r.Run.WorkflowID == id && r.Type == lane.TransferActivityTask {
				n++
			}
		}
		if len(next) == 0 || len(rows) == 0 {
			return n, nil
		}
		token = next
	}
}

func transferQueue(t *testing.T) lane.Queue {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	qs, _, err := reader.ListQueues(ctx, 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range qs {
		if q.Name == transfer {
			return q
		}
	}
	return lane.Queue{}
}

func latestJob() (*adminservice.DescribeDLQJobResponse, error) {
	token, err := admin.JobToken(transfer)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return adm.DescribeDLQJob(ctx, &adminservice.DescribeDLQJobRequest{JobToken: token})
}

func mustLatestJob(t *testing.T) *adminservice.DescribeDLQJobResponse {
	t.Helper()
	job, err := latestJob()
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func taskQueue(name string) *taskqueuepb.TaskQueue {
	return &taskqueuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
}

func startWorkflow(t *testing.T, id string) {
	t.Helper()
	eventually(t, time.Minute, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := frontend.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace:           namespace,
			WorkflowId:          id,
			WorkflowType:        &commonpb.WorkflowType{Name: "e2e"},
			TaskQueue:           taskQueue(id),
			WorkflowTaskTimeout: durationpb.New(time.Minute),
			Identity:            identity,
			RequestId:           id,
		})
		return err
	})
}

func pollWorkflowTask(t *testing.T, queue string) []byte {
	t.Helper()
	var token []byte
	eventually(t, 2*time.Minute, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 70*time.Second)
		defer cancel()
		resp, err := frontend.PollWorkflowTaskQueue(ctx, &workflowservice.PollWorkflowTaskQueueRequest{
			Namespace: namespace,
			TaskQueue: taskQueue(queue),
			Identity:  identity,
		})
		if err != nil {
			return err
		}
		if token = resp.GetTaskToken(); len(token) == 0 {
			return errors.New("no workflow task yet")
		}
		return nil
	})
	return token
}

func completeWorkflowTask(t *testing.T, token []byte, commands ...*commandpb.Command) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := frontend.RespondWorkflowTaskCompleted(ctx, &workflowservice.RespondWorkflowTaskCompletedRequest{
		Namespace: namespace,
		TaskToken: token,
		Commands:  commands,
		Identity:  identity,
	})
	if err != nil {
		t.Fatal(err)
	}
}

func scheduleActivity(queue string, id int) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId:          strconv.Itoa(id),
				ActivityType:        &commonpb.ActivityType{Name: "record"},
				TaskQueue:           taskQueue(queue),
				StartToCloseTimeout: durationpb.New(time.Minute),
			},
		},
	}
}

func completeWorkflow() *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION,
		Attributes: &commandpb.Command_CompleteWorkflowExecutionCommandAttributes{
			CompleteWorkflowExecutionCommandAttributes: &commandpb.CompleteWorkflowExecutionCommandAttributes{},
		},
	}
}

// workActivities completes every activity task on queue until ctx ends, and
// sends each task's attempt.
func workActivities(ctx context.Context, queue string) <-chan int32 {
	attempts := make(chan int32, 16)
	go func() {
		defer close(attempts)
		for ctx.Err() == nil {
			task, err := pollActivity(ctx, queue)
			if err != nil {
				time.Sleep(time.Second)
				continue
			}
			if len(task.GetTaskToken()) == 0 {
				continue
			}
			attempts <- task.GetAttempt()
			_, _ = frontend.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: namespace,
				TaskToken: task.GetTaskToken(),
				Identity:  identity,
			})
		}
	}()
	return attempts
}

func pollActivity(ctx context.Context, queue string) (*workflowservice.PollActivityTaskQueueResponse, error) {
	ctx, cancel := context.WithTimeout(ctx, 70*time.Second)
	defer cancel()
	return frontend.PollActivityTaskQueue(ctx, &workflowservice.PollActivityTaskQueueRequest{
		Namespace: namespace,
		TaskQueue: taskQueue(queue),
		Identity:  identity,
	})
}

func completed(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := frontend.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: namespace,
		Execution: &commonpb.WorkflowExecution{WorkflowId: id},
	})
	if err != nil {
		return err
	}
	if s := resp.GetWorkflowExecutionInfo().GetStatus(); s != enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		return fmt.Errorf("workflow %s", s)
	}
	return nil
}

func plan(t *testing.T) []map[string]any {
	t.Helper()
	out, err := exec.Command(bin, "plan", "--address", address, "--insecure").Output()
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	return parse(out)
}

// process is a running lane: `run` with its stdout kept for the test.
type process struct {
	cmd     *exec.Cmd
	metrics string
	mu      sync.Mutex
	out     []byte
}

func startLane(t *testing.T, flags ...string) *process {
	t.Helper()
	addr := freeAddr(t)
	p := &process{metrics: "http://" + addr + "/metrics"}
	p.cmd = exec.Command(bin, append([]string{"run", "--address", address, "--insecure", "--metrics-addr", addr}, flags...)...)
	p.cmd.Stdout, p.cmd.Stderr = p, p
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.stop(t) })
	return p
}

func (p *process) Write(b []byte) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.out = append(p.out, b...)
	return len(b), nil
}

func (p *process) output() []byte {
	p.mu.Lock()
	defer p.mu.Unlock()
	return bytes.Clone(p.out)
}

func (p *process) stop(t *testing.T) {
	if p.cmd.ProcessState != nil {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	_ = p.cmd.Wait()
	t.Logf("lane output:\n%s", p.output())
}

func (p *process) waitLog(t *testing.T, within time.Duration, want map[string]string) map[string]any {
	t.Helper()
	var line map[string]any
	eventually(t, within, func() error {
		if line = find(parse(p.output()), want); line == nil {
			return fmt.Errorf("no lane log line with %v", want)
		}
		return nil
	})
	return line
}

func (p *process) metric(t *testing.T, series string) float64 {
	t.Helper()
	resp, err := http.Get(p.metrics)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(body), "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			f, err := strconv.ParseFloat(v, 64)
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
	}
	t.Fatalf("no series %s in\n%s", series, body)
	return 0
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// parse keeps numbers as json.Number, so message IDs compare as written.
func parse(out []byte) []map[string]any {
	var lines []map[string]any
	for _, l := range bytes.Split(out, []byte("\n")) {
		d := json.NewDecoder(bytes.NewReader(l))
		d.UseNumber()
		var m map[string]any
		if d.Decode(&m) == nil {
			lines = append(lines, m)
		}
	}
	return lines
}

func find(lines []map[string]any, want map[string]string) map[string]any {
	for _, l := range lines {
		if matches(l, want) {
			return l
		}
	}
	return nil
}

func matches(l map[string]any, want map[string]string) bool {
	for k, v := range want {
		if fmt.Sprint(l[k]) != v {
			return false
		}
	}
	return true
}

func number(l map[string]any, key string) int64 {
	v, _ := l[key].(json.Number)
	n, _ := v.Int64()
	return n
}
