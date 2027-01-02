package lane

import (
	"context"
	"time"
)

type Reader interface {
	ListQueues(ctx context.Context, pageSize int, token []byte) ([]Queue, []byte, error)
	GetDLQTasks(ctx context.Context, category Category, cluster string, pageSize int, token []byte) ([]Row, []byte, error)
	GetNamespace(ctx context.Context, id string) (bool, error)
	DeepHealthCheck(ctx context.Context) (bool, error)
	DescribeCluster(ctx context.Context) (Cluster, error)
}

type Writer interface {
	DescribeLatestJob(ctx context.Context, queue string) (Job, error)
	MergeDLQTasks(ctx context.Context, category Category, cluster string, maxID int64) ([]byte, error)
	DescribeDLQJob(ctx context.Context, token []byte) (Job, error)
	CancelDLQJob(ctx context.Context, token []byte, reason string) (bool, error)
	RefreshWorkflowTasks(ctx context.Context, run RunKey) error
}

type Cluster struct {
	Name            string
	ServerVersion   string
	MatchingMembers int
	WorkerMembers   int
}

type JobState string

const (
	JobRunning   JobState = "running"
	JobCompleted JobState = "completed"
	JobFailed    JobState = "failed"
)

type Job struct {
	State     JobState
	StartTime time.Time
	Merged    int64
}

type Category int

const (
	Transfer   Category = 1
	Timer      Category = 2
	Visibility Category = 4
)

type TaskType string

const (
	TransferWorkflowTask        TaskType = "TRANSFER_WORKFLOW_TASK"
	TransferActivityTask        TaskType = "TRANSFER_ACTIVITY_TASK"
	TransferCloseExecution      TaskType = "TRANSFER_CLOSE_EXECUTION"
	TransferCancelExecution     TaskType = "TRANSFER_CANCEL_EXECUTION"
	TransferStartChildExecution TaskType = "TRANSFER_START_CHILD_EXECUTION"
	TransferSignalExecution     TaskType = "TRANSFER_SIGNAL_EXECUTION"
	TransferResetWorkflow       TaskType = "TRANSFER_RESET_WORKFLOW"
	TransferDeleteExecution     TaskType = "TRANSFER_DELETE_EXECUTION"

	WorkflowTaskTimeout      TaskType = "WORKFLOW_TASK_TIMEOUT"
	ActivityTimeout          TaskType = "ACTIVITY_TIMEOUT"
	UserTimer                TaskType = "USER_TIMER"
	WorkflowRunTimeout       TaskType = "WORKFLOW_RUN_TIMEOUT"
	WorkflowExecutionTimeout TaskType = "WORKFLOW_EXECUTION_TIMEOUT"
	DeleteHistoryEvent       TaskType = "DELETE_HISTORY_EVENT"
	ActivityRetryTimer       TaskType = "ACTIVITY_RETRY_TIMER"
	WorkflowBackoffTimer     TaskType = "WORKFLOW_BACKOFF_TIMER"

	VisibilityStartExecution  TaskType = "VISIBILITY_START_EXECUTION"
	VisibilityUpsertExecution TaskType = "VISIBILITY_UPSERT_EXECUTION"
	VisibilityCloseExecution  TaskType = "VISIBILITY_CLOSE_EXECUTION"
	VisibilityDeleteExecution TaskType = "VISIBILITY_DELETE_EXECUTION"
)

func known(c Category, t TaskType) bool {
	switch t {
	case TransferWorkflowTask, TransferActivityTask, TransferCloseExecution, TransferCancelExecution,
		TransferStartChildExecution, TransferSignalExecution, TransferResetWorkflow, TransferDeleteExecution:
		return c == Transfer
	case WorkflowTaskTimeout, ActivityTimeout, UserTimer, WorkflowRunTimeout,
		WorkflowExecutionTimeout, DeleteHistoryEvent, ActivityRetryTimer, WorkflowBackoffTimer:
		return c == Timer
	case VisibilityStartExecution, VisibilityUpsertExecution, VisibilityCloseExecution, VisibilityDeleteExecution:
		return c == Visibility
	}
	return false
}

type RunKey struct {
	NamespaceID string
	WorkflowID  string
	RunID       string
}

type Row struct {
	ID             int64
	Type           TaskType
	Run            RunKey
	VisibilityTime time.Time
	Decodable      bool
	NamespaceFound bool
}

type Queue struct {
	Name        string
	Category    Category
	InScope     bool
	Min         int64
	Last        int64
	Count       int64
	LastMovedAt time.Time
	Front       *Row
	Range       []Row
	// ReadFailures counts failed reads in a row at the current min, so a
	// nonzero count also means the last read failed.
	ReadFailures int
	Failures     int
	FailedMax    int64
	NotBefore    time.Time
	// PaceUntil is the cleanup pause. It is kept apart from NotBefore so the
	// lane's own pacing holds pace, which alert 5 leaves out, not job.
	PaceUntil time.Time
	// unfinished is set while our last merge here, one that didn't end ok, has
	// rows min hasn't passed.
	unfinished *unfinished
	// rangeFailed says the failed read to retry is the range read, not the
	// front read.
	rangeFailed bool
}

type RepeatKind string

const (
	Merged        RepeatKind = "merged"
	Refreshed     RepeatKind = "refreshed"
	RefreshFailed RepeatKind = "refresh-failed"
)

type RepeatEntry struct {
	Kind RepeatKind
	At   time.Time
	// Last is per category because message IDs are a separate sequence per queue.
	Last      map[Category]int64
	OldestDue time.Time
}

type Guard struct {
	// OK is false for a bad or an unknown reading: unknown holds like bad.
	OK      bool
	ReadAt  time.Time
	LastBad time.Time
}

type Guards struct {
	History      Guard
	Matching     Guard
	Worker       Guard
	LastSlowRead time.Time
}

type Config struct {
	Tick         time.Duration
	Cutoff       time.Duration
	Quiet        time.Duration
	JobRows      int
	CleanupRows  int
	RepeatWindow time.Duration
	SlowRead     time.Duration
	Poll         time.Duration
	JobDeadline  time.Duration
	CleanupPause time.Duration
}

type Input struct {
	Now time.Time
	// Started is when the lane started: it has no guard readings from the
	// quiet window before that, so lane actions wait one out.
	Started time.Time
	// Watched is the first of the ticks in a row that read the guards. They go
	// unread behind an escalated front, and the quiet window counts only time
	// they were read.
	Watched    time.Time
	Queues     []Queue
	Repeat     map[RunKey]RepeatEntry
	Guards     Guards
	VersionOK  bool
	LastDenied time.Time
	Drain      bool
	Through    int64
	Config     Config
}

type ActionKind string

const (
	Merge     ActionKind = "merge"
	Refresh   ActionKind = "refresh"
	Candidate ActionKind = "candidate"
)

type Action struct {
	Kind     ActionKind
	Category Category
	Min      int64
	Max      int64
	Rows     int
	Cleanup  bool
	Run      RunKey
}

type EscalationReason string

const (
	EscalateOld         EscalationReason = "old"
	EscalateRepeat      EscalationReason = "repeat"
	EscalateMergeFailed EscalationReason = "merge-failed"
	EscalateOdd         EscalationReason = "odd"
)

type Escalation struct {
	Queue  string
	Reason EscalationReason
	Rows   int64
}

type HoldReason string

const (
	HoldVersion  HoldReason = "version"
	HoldAccess   HoldReason = "access"
	HoldJob      HoldReason = "job"
	HoldPace     HoldReason = "pace"
	HoldQuiet    HoldReason = "quiet"
	HoldStartup  HoldReason = "startup"
	HoldRead     HoldReason = "read"
	HoldHistory  HoldReason = "history"
	HoldMatching HoldReason = "matching"
	HoldWorker   HoldReason = "worker"
)

type Hold struct {
	Queue  string
	Reason HoldReason
}

type Plan struct {
	Action      Action
	Escalations []Escalation
	Holds       []Hold
}
