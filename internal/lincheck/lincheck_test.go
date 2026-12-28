package lincheck

import (
	"testing"
	"time"
)

func op(k Kind, v string, start, end int64) Op {
	return Op{k, v, time.Unix(start, 0), time.Unix(end, 0)}
}

// The chaos test is only as good as this checker, so make sure it says no.
func TestCheck(t *testing.T) {
	tests := []struct {
		name string
		ops  []Op
		want bool
	}{
		{"simple", []Op{op(Put, "a", 1, 2), op(Get, "a", 3, 4)}, true},
		{"stale read", []Op{op(Put, "a", 1, 2), op(Put, "b", 3, 4), op(Get, "a", 5, 6)}, false},
		{"read during write may see old", []Op{op(Put, "a", 1, 2), op(Put, "b", 3, 6), op(Get, "a", 4, 5)}, true},
		{"read during write may see new", []Op{op(Put, "a", 1, 2), op(Put, "b", 3, 6), op(Get, "b", 4, 5)}, true},
		{"going back in time", []Op{op(Put, "a", 1, 9), op(Get, "a", 2, 3), op(Get, "", 4, 5)}, false},
		{"append applied twice", []Op{op(Append, "x", 1, 2), op(Get, "xx", 3, 4)}, false},
		{"lost write", []Op{op(Append, "x", 1, 2), op(Append, "y", 3, 4), op(Get, "y", 5, 6)}, false},
	}
	for _, tt := range tests {
		if got := Check(tt.ops); got != tt.want {
			t.Errorf("%s: got %v, want %v", tt.name, got, tt.want)
		}
	}
}
