package raft

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"
)

// silent is a network on which nobody ever answers.
type silent struct{}

func (silent) RequestVote(context.Context, int, *VoteArgs) (*VoteReply, error) {
	return nil, errors.New("silence")
}
func (silent) AppendEntries(context.Context, int, *AppendArgs) (*AppendReply, error) {
	return nil, errors.New("silence")
}
func (silent) InstallSnapshot(context.Context, int, *SnapshotArgs) (*SnapshotReply, error) {
	return nil, errors.New("silence")
}

// node starts node 1 of 3 with a long timeout, so only the test drives it.
func node(t *testing.T, st Storage) *Raft {
	t.Helper()
	r, err := New(Config{ID: 1, Nodes: []int{1, 2, 3}, Transport: silent{}, Storage: st, ElectionTimeout: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		for range r.Apply() {
		}
	}()
	t.Cleanup(r.Stop)
	return r
}

// entries builds a log, starting at index 1, from a list of terms.
func entries(terms ...uint64) []Entry {
	var es []Entry
	for i, term := range terms {
		es = append(es, Entry{Index: uint64(i + 1), Term: term, Command: []byte{byte(term)}})
	}
	return es
}

func terms(r *Raft) []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var ts []uint64
	for _, e := range r.log[1:] {
		ts = append(ts, e.Term)
	}
	return ts
}

func TestOneVotePerTermEvenAfterRestart(t *testing.T) {
	st, err := NewFileStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	r := node(t, st)
	vote := func(r *Raft, who int) bool {
		reply, err := r.HandleRequestVote(&VoteArgs{Term: 5, CandidateID: who})
		if err != nil {
			t.Fatal(err)
		}
		return reply.Granted
	}
	if !vote(r, 2) {
		t.Fatal("first request refused")
	}
	if vote(r, 3) {
		t.Fatal("voted for two candidates in one term")
	}
	r.Stop()
	r = node(t, st)
	if vote(r, 3) {
		t.Fatal("forgot its vote after a restart")
	}
	if !vote(r, 2) {
		t.Fatal("refused to repeat its vote")
	}
}

func TestNoVoteForOutdatedLog(t *testing.T) {
	st := &MemoryStorage{}
	st.SaveState(HardState{Term: 3, Entries: entries(1, 3, 3)})
	r := node(t, st)
	for i, tt := range []struct {
		lastTerm, lastIndex uint64
		want                bool
	}{
		{1, 9, false}, // longer, but from an older term
		{3, 2, false}, // same term, shorter
		{3, 3, true},
		{4, 1, true},
	} {
		reply, _ := r.HandleRequestVote(&VoteArgs{Term: uint64(10 + i), CandidateID: 2, LastLogIndex: tt.lastIndex, LastLogTerm: tt.lastTerm})
		if reply.Granted != tt.want {
			t.Errorf("last entry term %d index %d: granted %v, want %v", tt.lastTerm, tt.lastIndex, reply.Granted, tt.want)
		}
	}
}

func TestAppendEntries(t *testing.T) {
	st := &MemoryStorage{}
	st.SaveState(HardState{Term: 3, Entries: entries(1, 2, 2, 2)})
	r := node(t, st)
	send := func(a AppendArgs) *AppendReply {
		t.Helper()
		reply, err := r.HandleAppendEntries(&a)
		if err != nil {
			t.Fatal(err)
		}
		return reply
	}

	if send(AppendArgs{Term: 2}).Success {
		t.Error("accepted a leader from an old term")
	}
	if got := send(AppendArgs{Term: 4, PrevLogIndex: 9, PrevLogTerm: 4}); got.Success || got.ConflictTerm != 0 || got.ConflictIndex != 5 {
		t.Errorf("gap: %+v", got)
	}
	if got := send(AppendArgs{Term: 4, PrevLogIndex: 4, PrevLogTerm: 3}); got.Success || got.ConflictTerm != 2 || got.ConflictIndex != 2 {
		t.Errorf("mismatch: %+v", got)
	}
	// A delayed message with old entries must not cut the log.
	if !send(AppendArgs{Term: 4, PrevLogIndex: 1, PrevLogTerm: 1, Entries: entries(1, 2)[1:]}).Success {
		t.Error("refused matching entries")
	}
	if got := terms(r); !reflect.DeepEqual(got, []uint64{1, 2, 2, 2}) {
		t.Errorf("old message changed the log to %v", got)
	}
	// Conflicting entries replace ours. The leader has committed more than
	// this message proves we share, so only the proven part may commit.
	if !send(AppendArgs{Term: 4, PrevLogIndex: 2, PrevLogTerm: 2, Entries: entries(1, 2, 4)[2:], LeaderCommit: 50}).Success {
		t.Error("refused new entries")
	}
	if got := terms(r); !reflect.DeepEqual(got, []uint64{1, 2, 4}) {
		t.Errorf("log is %v, want [1 2 4]", got)
	}
	if got := r.Status().CommitIndex; got != 3 {
		t.Errorf("commit index %d, want 3", got)
	}
}

func TestLogAfterSnapshot(t *testing.T) {
	snap := Snapshot{Index: 2, Term: 2}
	for _, tt := range []struct {
		name string
		in   []Entry
		want int // entries kept
	}{
		{"saved log overlaps the snapshot", entries(1, 2, 3, 3), 2},
		{"already trimmed", entries(1, 2, 3, 3)[2:], 2},
		{"log ends before the snapshot", entries(1), 0},
		{"log disagrees with the snapshot", entries(1, 1, 1), 0},
	} {
		if got := logAfterSnapshot(tt.in, snap); len(got)-1 != tt.want || got[0].Index != 2 {
			t.Errorf("%s: %v", tt.name, got)
		}
	}
}

// Raft paper, figure 8: an entry from an older term is not safe just because
// a majority stores it.
func TestOldTermEntriesAreNotCommittedByCounting(t *testing.T) {
	st := &MemoryStorage{}
	st.SaveState(HardState{Term: 2, Entries: entries(1, 2)})
	r := node(t, st)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.term = 4
	r.becomeLeader() // appends its own entry at index 3
	p := r.peers[2]
	r.stored(p, 2)
	if r.commitIndex != 0 {
		t.Fatalf("committed index %d by counting copies of an old entry", r.commitIndex)
	}
	r.stored(p, 3)
	if r.commitIndex != 3 {
		t.Fatalf("commit index %d, want 3", r.commitIndex)
	}
}
