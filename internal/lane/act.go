package lane

import (
	"context"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	guardEvery      = 30 * time.Second
	pause           = 5 * time.Minute
	deadlineReason  = "temporal-dlq-redriver deadline"
	unhealthyReason = "temporal-dlq-redriver history unhealthy"
)

type outcome struct {
	result Result
	counts bool
	pause  bool
}

// unfinished is a merge of ours that failed or was cancelled. Its job may have
// merged some of the rows, and one we lost sight of may still be merging.
type unfinished struct {
	rows []Row
	last map[Category]int64
}

func (l *Lane) act(ctx context.Context, in Input, a Action) Result {
	if l.w == nil {
		return ""
	}
	switch a.Kind {
	case Merge:
		return l.merge(ctx, in, a)
	case Refresh:
		return l.refresh(ctx, in, a)
	}
	return ""
}

func (l *Lane) merge(ctx context.Context, in Input, a Action) Result {
	q := l.queue(a.Category)
	o := l.job(ctx, q, a)
	now := l.now()
	switch {
	case o.result == ResultOK:
		l.repeat = RecordMerge(in, a, now)
		q.Failures = 0
	case o.counts:
		q.Failures, q.FailedMax = q.Failures+1, a.Max
	}
	if o.result == ResultFailed || o.result == ResultCancelled {
		q.unfinished = &unfinished{rows: covered(in, a), last: lasts(in)}
	}
	if o.pause {
		q.NotBefore = now.Add(pause)
	}
	if a.Cleanup && o.result != "" {
		q.PaceUntil = now.Add(l.o.Config.CleanupPause)
	}
	return o.result
}

// settle remembers the runs of the rows an unfinished merge did get through:
// the server moves min past each batch once it is merged.
func (l *Lane) settle(q *Queue) {
	if q.unfinished == nil {
		return
	}
	var merged, left []Row
	for _, r := range q.unfinished.rows {
		if r.ID < q.Min {
			merged = append(merged, r)
		} else {
			left = append(left, r)
		}
	}
	l.repeat = remember(l.input(), merged, q.unfinished.last, l.now())
	if len(left) == 0 {
		q.unfinished = nil
		return
	}
	q.unfinished = &unfinished{rows: left, last: q.unfinished.last}
}

func (l *Lane) job(ctx context.Context, q *Queue, a Action) outcome {
	latest, err := l.w.DescribeLatestJob(ctx, q.Name)
	switch {
	case l.deny(err):
		return outcome{}
	case err == nil && latest.State == JobRunning:
		return outcome{pause: true}
	case err != nil && status.Code(err) != codes.NotFound:
		return outcome{pause: true}
	}
	token, err := l.w.MergeDLQTasks(ctx, q.Category, l.o.Cluster, a.Max)
	switch {
	case l.deny(err):
		return outcome{}
	case err != nil:
		return outcome{result: ResultFailed, counts: true}
	}
	return l.wait(ctx, token, q.Name, a)
}

func (l *Lane) wait(ctx context.Context, token []byte, queue string, a Action) outcome {
	defer l.progress(Progress{Category: a.Category})
	called := l.now()
	guarded := called
	var deadline time.Time
	for {
		l.o.Clock.Sleep(ctx, l.o.Config.Poll)
		if ctx.Err() != nil {
			return outcome{}
		}
		now := l.now()
		if now.Sub(guarded) >= guardEvery {
			guarded = now
			l.readGuards(ctx)
			if !l.guards.History.OK {
				return l.cancel(ctx, token, queue, a.Max, false)
			}
		}
		if !deadline.IsZero() && !now.Before(deadline) {
			return l.cancel(ctx, token, queue, a.Max, true)
		}
		job, err := l.w.DescribeDLQJob(ctx, token)
		l.deny(err)
		switch {
		case err != nil && deadline.IsZero() && now.Sub(called) >= l.o.Config.JobDeadline:
			return outcome{result: ResultFailed, counts: true, pause: true}
		case err != nil:
			continue
		case deadline.IsZero():
			deadline = later(job.StartTime, now).Add(l.o.Config.JobDeadline)
		}
		l.progress(Progress{Category: a.Category, Rows: a.Rows, Merged: job.Merged})
		if job.State != JobRunning {
			return ended(job.State)
		}
	}
}

func (l *Lane) progress(p Progress) {
	if l.o.Progress != nil {
		l.o.Progress(p)
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

func ended(s JobState) outcome {
	if s == JobCompleted {
		return outcome{result: ResultOK}
	}
	return outcome{result: ResultFailed, counts: true}
}

// cancel counts a failure unless the cancel was for a bad G1 reading: then
// history's health stopped the job, not the queue.
func (l *Lane) cancel(ctx context.Context, token []byte, queue string, maxID int64, atDeadline bool) outcome {
	reason := unhealthyReason
	if atDeadline {
		reason = deadlineReason
	}
	cancelled, err := l.w.CancelDLQJob(ctx, token, reason)
	l.deny(err)
	if cancelled {
		return outcome{result: ResultCancelled, counts: atDeadline}
	}
	job, err := l.w.DescribeDLQJob(ctx, token)
	l.deny(err)
	if err == nil {
		return ended(job.State)
	}
	if l.minPast(ctx, queue, maxID) {
		return outcome{result: ResultOK}
	}
	return outcome{result: ResultFailed, counts: true}
}

func (l *Lane) minPast(ctx context.Context, queue string, maxID int64) bool {
	qs, _ := l.list(ctx)
	i := slices.IndexFunc(qs, func(q Queue) bool { return q.Name == queue })
	return i >= 0 && qs[i].Min > maxID
}

func (l *Lane) refresh(ctx context.Context, in Input, a Action) Result {
	err := l.w.RefreshWorkflowTasks(ctx, a.Run)
	if l.deny(err) {
		return ""
	}
	kind, result := Refreshed, ResultOK
	switch {
	case status.Code(err) == codes.NotFound:
		result = ResultGone
	case err != nil:
		kind, result = RefreshFailed, ResultFailed
	}
	l.repeat[a.Run] = RepeatEntry{Kind: kind, At: l.now(), Last: lasts(in), OldestDue: l.repeat[a.Run].OldestDue}
	return result
}

func (l *Lane) deny(err error) bool {
	switch status.Code(err) {
	case codes.PermissionDenied, codes.Unauthenticated, codes.Unimplemented:
		l.denied = l.now()
		return true
	}
	return false
}
