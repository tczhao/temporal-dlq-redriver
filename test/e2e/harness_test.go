//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"crypto/rand"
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
	querypb "go.temporal.io/api/query/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	workflowpb "go.temporal.io/api/workflow/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/api/adminservice/v1"
	commonspb "go.temporal.io/server/api/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

const (
	address         = "127.0.0.1:7233"
	namespace       = "dlq-e2e-namespace"
	identity        = "e2e"
	systemNamespace = "temporal-system"
)

var (
	bin      string
	frontend workflowservice.WorkflowServiceClient
	adm      adminservice.AdminServiceClient
	reader   *admin.Reader
	cluster  string
	transfer string
	// serverVersion is what DescribeCluster reports for the server under test.
	serverVersion string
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
	if want, _, _ := strings.Cut(os.Getenv("TEMPORAL_SERVER"), "@"); want != "" && want != serverVersion {
		return 0, fmt.Errorf("the server is %s, want TEMPORAL_SERVER's %s", serverVersion, want)
	}
	if err := register(); err != nil {
		return 0, err
	}
	return m.Run(), nil
}

// healthy wants every ring populated and history serving, the lane's own
// guards; the worker polling the DLQ job's task queues; and the worker
// answering DescribeDLQJob's query, which the lane's pre-check needs.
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
	cluster, transfer, serverVersion = c.Name, lane.QueueName(lane.Transfer, c.Name), c.ServerVersion
	if err := polled(); err != nil {
		return err
	}
	if _, err := latestJob(); status.Code(err) != codes.NotFound {
		return err
	}
	return nil
}

// polled wants the worker service polling the DLQ job's task queues on the
// matching that serves them now; until it does, a job's query fails
// FailedPrecondition.
func polled() error {
	for queue, kind := range map[string]enumspb.TaskQueueType{
		"default-worker-tq":            enumspb.TASK_QUEUE_TYPE_WORKFLOW,
		"temporal-sys-dlq-activity-tq": enumspb.TASK_QUEUE_TYPE_ACTIVITY,
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		resp, err := frontend.DescribeTaskQueue(ctx, &workflowservice.DescribeTaskQueueRequest{
			Namespace:     systemNamespace,
			TaskQueue:     taskQueue(queue),
			TaskQueueType: kind,
		})
		cancel()
		if err == nil && len(resp.GetPollers()) == 0 {
			err = fmt.Errorf("no worker polls %s", queue)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

func register() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err := frontend.RegisterNamespace(ctx, &workflowservice.RegisterNamespaceRequest{
		Namespace:                        namespace,
		WorkflowExecutionRetentionPeriod: durationpb.New(24 * time.Hour),
	})
	if err != nil && status.Code(err) != codes.AlreadyExists {
		return err
	}
	resp, err := frontend.DescribeNamespace(ctx, &workflowservice.DescribeNamespaceRequest{Namespace: namespace})
	if err != nil {
		return err
	}
	remember(namespace, resp.GetNamespaceInfo().GetId())
	return nil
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

// compose runs against COMPOSE_FILE, or compose.yaml when it is unset.
func compose(args ...string) error {
	out, err := exec.Command("docker", append([]string{"compose"}, args...)...).CombinedOutput()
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

func pause(t *testing.T, service string) {
	t.Helper()
	mustCompose(t, "pause", service)
	t.Cleanup(func() { _ = compose("unpause", service) })
}

// gone waits until a ring, as DescribeCluster counts it, is empty.
func gone(t *testing.T, ring func(lane.Cluster) int) {
	t.Helper()
	eventually(t, time.Minute, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		c, err := reader.DescribeCluster(ctx)
		if err == nil && ring(c) != 0 {
			err = fmt.Errorf("%d members left", ring(c))
		}
		return err
	})
}

func toxiproxy(t *testing.T, method, path, body string) {
	t.Helper()
	req, err := http.NewRequest(method, "http://127.0.0.1:8474"+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		out, _ := io.ReadAll(resp.Body)
		t.Fatalf("toxiproxy %s %s: %s %s", method, path, resp.Status, out)
	}
}

// fresh starts a scenario on a healthy cluster with empty in-scope queues, and
// leaves it that way.
func fresh(t *testing.T) {
	t.Helper()
	reset(t)
	t.Cleanup(func() { reset(t) })
}

func reset(t *testing.T) {
	t.Helper()
	mustCompose(t, "start", "frontend", "history", "matching", "worker")
	toxiproxy(t, http.MethodPost, "/reset", "")
	eventually(t, 3*time.Minute, healthy)
	empty(t)
}

// empty purges every in-scope queue, once no job runs on it.
func empty(t *testing.T) {
	t.Helper()
	for _, c := range []lane.Category{lane.Transfer, lane.Timer, lane.Visibility} {
		name := lane.QueueName(c, cluster)
		eventually(t, 5*time.Minute, func() error {
			q, _ := queueNamed(t, name)
			if q.Count == 0 {
				return nil
			}
			if run, err := jobRun(name, ""); err == nil && run.GetStatus() == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
				return fmt.Errorf("a job runs on %s", name)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err := adm.PurgeDLQTasks(ctx, &adminservice.PurgeDLQTasksRequest{
				DlqKey:                   key(c),
				InclusiveMaxTaskMetadata: &commonspb.HistoryDLQTaskMetadata{MessageId: q.Last},
			})
			return errors.Join(fmt.Errorf("%d rows left on %s", q.Count, name), err)
		})
	}
}

func key(c lane.Category) *commonspb.HistoryDLQKey {
	return &commonspb.HistoryDLQKey{TaskCategory: int32(c), SourceCluster: cluster, TargetCluster: cluster}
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
	eventually(t, time.Minute, func() error { return reachable(id) })
}

// reachable says history's own connection to a restarted matching works
// again. Until gRPC's reconnect backoff (up to 10 s) runs out, history fails
// every call to matching at once, and at 3 attempts a task it sends parks in
// milliseconds. A query on the parked workflow goes from history to matching,
// and matching, which has never seen its queue polled, answers
// FailedPrecondition a second before the deadline.
func reachable(id string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := frontend.QueryWorkflow(ctx, &workflowservice.QueryWorkflowRequest{
		Namespace: namespace,
		Execution: &commonpb.WorkflowExecution{WorkflowId: id},
		Query:     &querypb.WorkflowQuery{QueryType: "e2e"},
	})
	if status.Code(err) == codes.FailedPrecondition {
		return nil
	}
	return fmt.Errorf("history to matching: %v", err)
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

func queueNamed(t *testing.T, name string) (lane.Queue, bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	qs, _, err := reader.ListQueues(ctx, 100, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range qs {
		if q.Name == name {
			return q, true
		}
	}
	return lane.Queue{}, false
}

func transferQueue(t *testing.T) lane.Queue {
	t.Helper()
	q, _ := queueNamed(t, transfer)
	return q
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

// jobRun describes a queue's job workflow, the latest run when runID is empty.
// Unlike DescribeDLQJob it needs no worker to answer a query.
func jobRun(queue, runID string) (*workflowpb.WorkflowExecutionInfo, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := frontend.DescribeWorkflowExecution(ctx, &workflowservice.DescribeWorkflowExecutionRequest{
		Namespace: systemNamespace,
		Execution: &commonpb.WorkflowExecution{WorkflowId: "manage-dlq-tasks-" + queue, RunId: runID},
	})
	return resp.GetWorkflowExecutionInfo(), err
}

// waitJob gives the first job run on queue that started after `after`, running
// or not.
func waitJob(t *testing.T, queue string, after time.Time) *workflowpb.WorkflowExecutionInfo {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Minute); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if run, err := jobRun(queue, ""); err == nil && run.GetStartTime().AsTime().After(after) {
			return run
		}
	}
	t.Fatalf("no job on %s after %s", queue, after)
	return nil
}

func waitClosed(t *testing.T, queue, runID string) enumspb.WorkflowExecutionStatus {
	t.Helper()
	var s enumspb.WorkflowExecutionStatus
	eventually(t, 5*time.Minute, func() error {
		run, err := jobRun(queue, runID)
		if s = run.GetStatus(); err == nil && s == enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING {
			err = errors.New("the job is still running")
		}
		return err
	})
	return s
}

func taskQueue(name string) *taskqueuepb.TaskQueue {
	return &taskqueuepb.TaskQueue{Name: name, Kind: enumspb.TASK_QUEUE_KIND_NORMAL}
}

func startWorkflow(t *testing.T, id string) {
	t.Helper()
	eventually(t, time.Minute, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		resp, err := frontend.StartWorkflowExecution(ctx, &workflowservice.StartWorkflowExecutionRequest{
			Namespace:           namespace,
			WorkflowId:          id,
			WorkflowType:        &commonpb.WorkflowType{Name: "e2e"},
			TaskQueue:           taskQueue(id),
			WorkflowTaskTimeout: durationpb.New(time.Minute),
			Identity:            identity,
			RequestId:           id,
		})
		remember(id, resp.GetRunId())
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
// then sends it. Completing first matters: a task held while the test is not
// reading would time out and run again at the next attempt.
func workActivities(ctx context.Context, queue string) <-chan *workflowservice.PollActivityTaskQueueResponse {
	tasks := make(chan *workflowservice.PollActivityTaskQueueResponse, 16)
	go func() {
		defer close(tasks)
		for ctx.Err() == nil {
			task, err := pollActivity(ctx, queue)
			if err != nil {
				time.Sleep(time.Second)
				continue
			}
			if len(task.GetTaskToken()) == 0 {
				continue
			}
			_, _ = frontend.RespondActivityTaskCompleted(ctx, &workflowservice.RespondActivityTaskCompletedRequest{
				Namespace: namespace,
				TaskToken: task.GetTaskToken(),
				Identity:  identity,
			})
			tasks <- task
		}
	}()
	return tasks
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
	noIDs(t, "plan output", out)
	return parse(out)
}

func laneFlags(extra ...string) []string {
	return append([]string{"--mode", "auto", "--tick", "1s", "--quiet", "5s", "--poll", "1s"}, extra...)
}

// process is a running command of the binary, with its output kept for the
// test.
type process struct {
	cmd     *exec.Cmd
	metrics string
	done    chan struct{}
	err     error
	once    sync.Once
	mu      sync.Mutex
	out     []byte
}

func start(t *testing.T, command string, flags ...string) *process {
	t.Helper()
	addr := freeAddr(t)
	p := &process{metrics: "http://" + addr + "/metrics", done: make(chan struct{})}
	p.cmd = exec.Command(bin, append([]string{command, "--address", address, "--insecure", "--metrics-addr", addr}, flags...)...)
	p.cmd.Stdout, p.cmd.Stderr = p, p
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() { p.stop(t) })
	return p
}

func startLane(t *testing.T, flags ...string) *process {
	t.Helper()
	return start(t, "run", flags...)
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

// stop also checks scenario 11 on everything the process exported and printed.
func (p *process) stop(t *testing.T) {
	p.once.Do(func() {
		if body, err := p.scrape(); err == nil {
			noIDs(t, "/metrics", body)
		}
		_ = p.cmd.Process.Signal(syscall.SIGTERM)
		<-p.done
		noIDs(t, "output", p.output())
		t.Logf("%s output:\n%s", p.cmd.Args[1], p.output())
	})
}

func (p *process) kill() {
	_ = p.cmd.Process.Kill()
	<-p.done
}

func (p *process) exit(t *testing.T, within time.Duration) error {
	t.Helper()
	select {
	case <-p.done:
		return p.err
	case <-time.After(within):
		t.Fatalf("%s still running after %s", p.cmd.Args[1], within)
		return nil
	}
}

func (p *process) waitLog(t *testing.T, within time.Duration, want map[string]string) map[string]any {
	t.Helper()
	return p.waitLogs(t, within, want, 1)[0]
}

func (p *process) waitLogs(t *testing.T, within time.Duration, want map[string]string, n int) []map[string]any {
	t.Helper()
	var lines []map[string]any
	eventually(t, within, func() error {
		if lines = all(parse(p.output()), want); len(lines) < n {
			return fmt.Errorf("%d of %d log lines with %v", len(lines), n, want)
		}
		return nil
	})
	return lines
}

func (p *process) scrape() ([]byte, error) {
	resp, err := http.Get(p.metrics)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	return io.ReadAll(resp.Body)
}

func (p *process) metric(t *testing.T, series string) float64 {
	t.Helper()
	body, err := p.scrape()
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

func (p *process) actions(t *testing.T, action, result string) float64 {
	t.Helper()
	return p.metric(t, fmt.Sprintf(`temporal_dlq_actions_total{action="%s",result="%s"}`, action, result))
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

var ids struct {
	sync.Mutex
	all [][]byte
}

// remember records a namespace, workflow or run ID the test used, for
// scenario 11.
func remember(id ...string) {
	ids.Lock()
	defer ids.Unlock()
	for _, s := range id {
		if s != "" {
			ids.all = append(ids.all, []byte(s))
		}
	}
}

// noIDs is scenario 11: no namespace, workflow or run ID in logs or metrics.
func noIDs(t *testing.T, where string, out []byte) {
	t.Helper()
	ids.Lock()
	defer ids.Unlock()
	for _, id := range ids.all {
		if bytes.Contains(out, id) {
			t.Errorf("%s carries the test ID %s", where, id)
		}
	}
}

func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[:4], b[4:6], b[6:8], b[8:10], b[10:])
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
	if found := all(lines, want); len(found) > 0 {
		return found[0]
	}
	return nil
}

func all(lines []map[string]any, want map[string]string) []map[string]any {
	var found []map[string]any
	for _, l := range lines {
		if matches(l, want) {
			found = append(found, l)
		}
	}
	return found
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

func at(l map[string]any) time.Time {
	ts, _ := time.Parse(time.RFC3339Nano, fmt.Sprint(l["time"]))
	return ts
}
