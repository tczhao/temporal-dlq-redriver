package lane

import (
	"context"
	"time"
)

// DrainReason is why a drain ended: through, interrupted, or the hold or
// escalation that stopped it.
type DrainReason string

const (
	DrainThrough     DrainReason = "through"
	DrainInterrupted DrainReason = "interrupted"
)

type DrainOptions struct {
	Options
	Category Category
	Through  int64
	Job      func(Action, Result)
}

// OddRow names a row by its message ID, the only ID allowed in logs.
type OddRow struct {
	ID   int64
	Type TaskType
}

type DrainPlan struct {
	Category    Category
	Min         int64
	Through     int64
	Age         time.Duration
	Types       map[TaskType]int
	Odd         []OddRow
	Jobs        int
	CleanupJobs int
}

type DrainReport struct {
	Category Category
	Through  int64
	Min      int64
	Jobs     int
	Reason   DrainReason
	Odd      *OddRow
}

func PlanDrain(ctx context.Context, r Reader, o DrainOptions) (DrainPlan, error) {
	return DrainPlan{}, nil
}

func Drain(ctx context.Context, r Reader, w Writer, o DrainOptions) DrainReport {
	return DrainReport{}
}
