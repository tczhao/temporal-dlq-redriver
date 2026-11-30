package lane

import "time"

func Decide(in Input) Plan {
	return Plan{}
}

func RecordMerge(in Input, merge Action, now time.Time) map[RunKey]RepeatEntry {
	return nil
}
