package lane

import (
	"context"
	"errors"
	"time"
)

const planRows = 10 * pageSize

var errPlanRead = errors.New("drain plan: a read failed")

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
	Wait     func(Category, time.Duration)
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

func newDrain(r Reader, w Writer, o DrainOptions) *Lane {
	l := New(r, w, o.Options)
	l.drain, l.through = o.Category, o.Through
	return l
}

func PlanDrain(ctx context.Context, r Reader, o DrainOptions) (DrainPlan, error) {
	l := newDrain(r, nil, o)
	listed, ok := l.list(ctx)
	if !ok {
		return DrainPlan{}, errPlanRead
	}
	l.reconcile(listed)
	p := DrainPlan{Category: o.Category, Through: o.Through}
	if len(l.queues) == 0 {
		return p, nil
	}
	q := &l.queues[0]
	l.through = min(l.through, q.Last)
	p.Min, p.Through = q.Min, l.through
	if q.Count == 0 {
		return p, nil
	}
	l.readRange(ctx, q, planRows)
	if len(q.Range) == 0 {
		return DrainPlan{}, errPlanRead
	}
	in := l.input()
	rows := readable(in, *q)
	if len(rows) > 0 {
		p.Age = age(in.Now, rows[0])
	}
	p.Types, p.Odd = tally(in, o.Category, rows)
	p.Jobs, p.CleanupJobs = jobs(in, o.Category, rows)
	return p, nil
}

func tally(in Input, c Category, rows []Row) (map[TaskType]int, []OddRow) {
	types := map[TaskType]int{}
	var odd []OddRow
	for _, r := range rows {
		types[r.Type]++
		if reason, _ := check(in, c, r); reason == EscalateOdd {
			odd = append(odd, OddRow{ID: r.ID, Type: r.Type})
		}
	}
	return types, odd
}

func jobs(in Input, c Category, rows []Row) (n, cleanup int) {
	for len(rows) > 0 {
		p := walk(in, c, rows)
		if p.n == 0 {
			return n, cleanup
		}
		n++
		if p.cleanup {
			cleanup++
		}
		if p.stop != "" {
			return n, cleanup
		}
		rows = rows[p.n:]
	}
	return n, cleanup
}

func Drain(ctx context.Context, r Reader, w Writer, o DrainOptions) DrainReport {
	l := newDrain(r, w, o)
	d := DrainReport{Category: o.Category}
	for d.Reason == "" {
		d.Reason = l.round(ctx, o, &d)
	}
	d.Through = l.through
	return d
}

// round is one tick of the drained queue. The first tick's ListQueues clamps
// through to Last; later ones leave it, since Last never falls.
func (l *Lane) round(ctx context.Context, o DrainOptions, d *DrainReport) DrainReason {
	if ctx.Err() != nil {
		return DrainInterrupted
	}
	t := l.Tick(ctx)
	if t.ProbedAt.IsZero() {
		return DrainReason(HoldRead)
	}
	if len(t.Queues) == 0 {
		return DrainThrough
	}
	q := t.Queues[0]
	l.through, d.Min = min(l.through, q.Last), q.Min
	if t.Result != "" {
		d.Jobs++
	}
	l.tell(o, t, q)
	switch {
	case q.Min > l.through:
		return DrainThrough
	case t.Plan.Action.Kind == Merge:
		return ""
	case t.Plan.Action.Kind == Candidate:
		// The range read yielded no rows: a namespace lookup failed.
		return DrainReason(HoldRead)
	case len(t.Plan.Escalations) > 0:
		return stopped(t.Plan.Escalations[0].Reason, q, d)
	case len(t.Plan.Holds) == 0:
		// No row at or below through is left, though min is: on Cassandra min
		// can sit below rows already gone.
		return DrainThrough
	}
	return l.hold(ctx, t.Plan.Holds, q)
}

func (l *Lane) tell(o DrainOptions, t Report, q Queue) {
	if t.Result != "" && o.Job != nil {
		o.Job(t.Plan.Action, t.Result)
	}
	if l.waiting(t, q) && o.Wait != nil {
		o.Wait(o.Category, q.NotBefore.Sub(l.now()))
	}
}

// waiting says the merge met a foreign job: only that ends a merge with no
// outcome and NotBefore ahead.
func (l *Lane) waiting(t Report, q Queue) bool {
	return t.Plan.Action.Kind == Merge && t.Result == "" && q.NotBefore.After(l.now())
}

func stopped(reason EscalationReason, q Queue, d *DrainReport) DrainReason {
	if reason == EscalateOdd {
		d.Odd = &OddRow{ID: q.Front.ID, Type: q.Front.Type}
	}
	return DrainReason(reason)
}

// hold stops the drain on any hold but job and pace, which it sleeps out.
func (l *Lane) hold(ctx context.Context, hs []Hold, q Queue) DrainReason {
	for _, h := range hs {
		if h.Reason != HoldJob && h.Reason != HoldPace {
			return DrainReason(h.Reason)
		}
	}
	l.o.Clock.Sleep(ctx, later(q.NotBefore, q.PaceUntil).Sub(l.now()))
	return ""
}
