// Package lincheck decides whether a recorded history of operations on one
// key is linearizable: whether it could have come from a single, ordinary
// variable that handled one operation at a time.
package lincheck

import "time"

type Kind int

const (
	Get Kind = iota
	Put
	Append
)

// Op is one completed operation. Value is what was written or, for Get, what
// was returned.
type Op struct {
	Kind       Kind
	Value      string
	Start, End time.Time
}

// MaxOps is the longest history Check accepts.
const MaxOps = 64

// Check tries to place every operation at some instant between its start and
// end so that each Get sees the latest value. The key starts out empty.
func Check(ops []Op) bool {
	if len(ops) > MaxOps {
		panic("lincheck: history too long")
	}
	type state struct {
		done  uint64 // bit i set: ops[i] is already placed
		value string
	}
	deadEnds := map[state]bool{}
	var search func(state) bool
	search = func(s state) bool {
		if deadEnds[s] {
			return false
		}
		// The next op must have started before every unplaced op ended.
		var earliestEnd time.Time
		left := false
		for i, op := range ops {
			if s.done&(1<<i) == 0 && (!left || op.End.Before(earliestEnd)) {
				earliestEnd, left = op.End, true
			}
		}
		if !left {
			return true
		}
		for i, op := range ops {
			if s.done&(1<<i) != 0 || op.Start.After(earliestEnd) {
				continue
			}
			next := state{s.done | 1<<i, s.value}
			switch op.Kind {
			case Get:
				if op.Value != s.value {
					continue
				}
			case Put:
				next.value = op.Value
			case Append:
				next.value += op.Value
			}
			if search(next) {
				return true
			}
		}
		deadEnds[s] = true
		return false
	}
	return search(state{})
}
