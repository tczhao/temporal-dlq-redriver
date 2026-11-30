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
	o := l.job(ctx, q, a.Max)
	now := l.now()
	switch {
	case o.result == ResultOK:
		l.repeat = RecordMerge(in, a, now)
		q.Failures = 0
	case o.counts:
		q.Failures, q.FailedMax = q.Failures+1, a.Max
	}
	if o.pause {
		q.NotBefore = now.Add(pause)
	}
	if a.Cleanup && o.result != "" {
		q.NotBefore = later(q.NotBefore, now.Add(l.o.Config.CleanupPause))
	}
	return o.result
}

func (l *Lane) job(ctx context.Context, q *Queue, maxID int64) outcome {
	latest, err := l.w.DescribeLatestJob(ctx, q.Name)
	switch {
	case l.deny(err):
		return outcome{}
	case err == nil && latest.State == JobRunning:
		return outcome{pause: true}
	case err != nil && status.Code(err) != codes.NotFound:
		return outcome{result: ResultFailed, counts: true, pause: true}
	}
	token, err := l.w.MergeDLQTasks(ctx, q.Category, l.o.Cluster, maxID)
	switch {
	case l.deny(err):
		return outcome{}
	case err != nil:
		return outcome{result: ResultFailed, counts: true}
	}
	return l.wait(ctx, token, q.Name, maxID)
}

func (l *Lane) wait(ctx context.Context, token []byte, queue string, maxID int64) outcome {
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
				return l.cancel(ctx, token, queue, maxID, false)
			}
		}
		if !deadline.IsZero() && !now.Before(deadline) {
			return l.cancel(ctx, token, queue, maxID, true)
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
		if job.State != JobRunning {
			return ended(job.State)
		}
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
		l.denied = true
		return true
	}
	return false
}
