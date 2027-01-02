package lane

import (
	"cmp"
	"maps"
	"slices"
	"time"
)

type turn struct {
	action Action
	rank   int
	age    time.Duration
}

type verdict struct {
	escalation *Escalation
	holds      []Hold
	turn       *turn
}

type pass struct {
	n       int
	cleanup bool
	stop    EscalationReason
	refresh bool
	run     RunKey
}

func Decide(in Input) Plan {
	var plan Plan
	var turns []turn
	for _, q := range in.Queues {
		v := review(in, q)
		if v.escalation != nil {
			plan.Escalations = append(plan.Escalations, *v.escalation)
		}
		plan.Holds = append(plan.Holds, v.holds...)
		if v.turn != nil && len(v.holds) == 0 {
			turns = append(turns, *v.turn)
		}
	}
	if len(turns) > 0 {
		plan.Action = slices.MinFunc(turns, byTurn).action
	}
	return plan
}

func byTurn(a, b turn) int {
	return cmp.Or(
		cmp.Compare(a.rank, b.rank),
		cmp.Compare(b.age, a.age),
		cmp.Compare(a.action.Category, b.action.Category),
	)
}

func review(in Input, q Queue) verdict {
	switch {
	case q.Count == 0:
		return verdict{}
	case !q.InScope, q.ReadFailures >= 3:
		return verdict{escalation: escalate(q, EscalateOdd)}
	case q.Failures >= 2 && q.Min <= q.FailedMax:
		return verdict{escalation: escalate(q, EscalateMergeFailed)}
	}
	rows := readable(in, q)
	if len(rows) == 0 {
		return verdict{holds: holds(in, q, Merge)}
	}
	p := walk(in, q.Category, rows)
	if p.stop != "" && p.n == 0 {
		return verdict{escalation: escalate(q, p.stop)}
	}
	kind := Merge
	if p.refresh {
		kind = Refresh
	}
	v := verdict{
		holds: holds(in, q, kind),
		turn:  &turn{action: action(q, rows, p), rank: rank(in, q.Category, rows[0]), age: age(in.Now, rows[0])},
	}
	if in.Drain && p.stop == EscalateOdd {
		v.escalation = escalate(q, EscalateOdd)
	}
	return v
}

func escalate(q Queue, reason EscalationReason) *Escalation {
	return &Escalation{Queue: q.Name, Reason: reason, Rows: q.Count}
}

func readable(in Input, q Queue) []Row {
	rows := q.Range
	if len(rows) == 0 && q.Front != nil {
		rows = []Row{*q.Front}
	}
	rows = slices.DeleteFunc(slices.Clone(rows), func(r Row) bool {
		return r.ID > q.Last || (in.Drain && r.ID > in.Through)
	})
	slices.SortFunc(rows, func(a, b Row) int { return cmp.Compare(a.ID, b.ID) })
	return rows
}

func walk(in Input, c Category, rows []Row) pass {
	var p pass
	cleanups := 0
	for _, r := range rows {
		if p.n == in.Config.JobRows {
			return p
		}
		reason, refresh := check(in, c, r)
		if refresh {
			return pass{refresh: true, run: r.Run}
		}
		if reason != "" {
			p.stop = reason
			return p
		}
		if r.Type == DeleteHistoryEvent {
			if cleanups == in.Config.CleanupRows {
				return p
			}
			cleanups++
			p.cleanup = true
		}
		p.n++
	}
	return p
}

func check(in Input, c Category, r Row) (EscalationReason, bool) {
	if !r.Decodable || !r.NamespaceFound || !known(c, r.Type) {
		return EscalateOdd, false
	}
	if in.Drain {
		return "", false
	}
	if reason, refresh := repeated(in, c, r); reason != "" || refresh {
		return reason, refresh
	}
	if !exempt(in, c, r) && age(in.Now, r) >= in.Config.Cutoff {
		return EscalateOld, false
	}
	return "", false
}

func repeated(in Input, c Category, r Row) (EscalationReason, bool) {
	e, ok := live(in, r.Run, in.Now)
	if !ok {
		return "", false
	}
	// spec: "The re-parked row's category decides what follows." Judged per
	// row: this row is a re-park when its ID is above the entry's Last for its
	// own queue's category.
	reparked := r.ID > e.Last[c]
	switch {
	case e.Kind == RefreshFailed, e.Kind == Refreshed && reparked:
		return EscalateRepeat, false
	case e.Kind != Merged || !reparked:
		return "", false
	case c == Visibility:
		return EscalateRepeat, false
	case in.Now.Sub(e.OldestDue) >= in.Config.Cutoff:
		return EscalateOld, false
	}
	return "", true
}

func exempt(in Input, c Category, r Row) bool {
	if c == Visibility || r.Type == DeleteHistoryEvent {
		return true
	}
	e, ok := live(in, r.Run, in.Now)
	return ok && e.Kind == Refreshed && r.ID <= e.Last[c]
}

func live(in Input, run RunKey, at time.Time) (RepeatEntry, bool) {
	e, ok := in.Repeat[run]
	return e, ok && at.Sub(e.At) < in.Config.RepeatWindow
}

func age(now time.Time, r Row) time.Duration {
	return max(0, now.Sub(r.VisibilityTime))
}

func rank(in Input, c Category, front Row) int {
	if _, refresh := check(in, c, front); refresh {
		return 0
	}
	if exempt(in, c, front) {
		return 2
	}
	return 1
}

func action(q Queue, rows []Row, p pass) Action {
	switch {
	case len(q.Range) == 0:
		return Action{Kind: Candidate, Category: q.Category}
	case p.refresh:
		return Action{Kind: Refresh, Category: q.Category, Run: p.run}
	}
	return Action{Kind: Merge, Category: q.Category, Min: q.Min, Max: rows[p.n-1].ID, Rows: p.n, Cleanup: p.cleanup}
}

func holds(in Input, q Queue, kind ActionKind) []Hold {
	laneAction := !in.Drain
	checks := []struct {
		on     bool
		reason HoldReason
	}{
		{!in.VersionOK, HoldVersion},
		{recent(in, in.LastDenied), HoldAccess},
		{in.Now.Before(q.NotBefore), HoldJob},
		{in.Now.Before(q.PaceUntil), HoldPace},
		{laneAction && (recent(in, q.LastMovedAt) || recent(in, in.Watched)), HoldQuiet},
		{laneAction && recent(in, in.Started), HoldStartup},
		{q.ReadFailures > 0 || (q.Front == nil && len(q.Range) == 0), HoldRead},
		{unsteady(in, in.Guards.History) || (laneAction && recent(in, in.Guards.LastSlowRead)), HoldHistory},
		{unsteady(in, in.Guards.Matching), HoldMatching},
		{kind == Merge && unsteady(in, in.Guards.Worker), HoldWorker},
	}
	var hs []Hold
	for _, c := range checks {
		if c.on {
			hs = append(hs, Hold{Queue: q.Name, Reason: c.reason})
		}
	}
	return hs
}

func unsteady(in Input, g Guard) bool {
	if !g.OK || in.Now.Sub(g.ReadAt) >= 2*in.Config.Tick {
		return true
	}
	return !in.Drain && recent(in, g.LastBad)
}

func recent(in Input, t time.Time) bool {
	return in.Now.Sub(t) < in.Config.Quiet
}

func RecordMerge(in Input, merge Action, now time.Time) map[RunKey]RepeatEntry {
	return remember(in, covered(in, merge), lasts(in), now)
}

// remember adds the runs of merged rows. last is each queue's last ID when the
// merge was planned: a row above it parked after.
func remember(in Input, merged []Row, last map[Category]int64, now time.Time) map[RunKey]RepeatEntry {
	out := make(map[RunKey]RepeatEntry, len(in.Repeat))
	maps.Copy(out, in.Repeat)
	for run, due := range oldestDue(merged) {
		if _, ok := live(in, run, now); !ok {
			out[run] = RepeatEntry{Kind: Merged, At: now, Last: last, OldestDue: due}
		}
	}
	return out
}

func covered(in Input, m Action) []Row {
	var rows []Row
	for _, q := range in.Queues {
		if !q.InScope || q.Category != m.Category {
			continue
		}
		for _, r := range q.Range {
			if r.ID >= m.Min && r.ID <= m.Max {
				rows = append(rows, r)
			}
		}
	}
	return rows
}

func oldestDue(rows []Row) map[RunKey]time.Time {
	due := map[RunKey]time.Time{}
	for _, r := range rows {
		if d, seen := due[r.Run]; !seen || r.VisibilityTime.Before(d) {
			due[r.Run] = r.VisibilityTime
		}
	}
	return due
}

func lasts(in Input) map[Category]int64 {
	last := map[Category]int64{}
	for _, q := range in.Queues {
		if q.InScope {
			last[q.Category] = q.Last
		}
	}
	return last
}
