package kv

import (
	"context"
	"testing"
	"time"

	"raftkv/raft"
)

// Knowing an entry is committed is not enough to answer a read: this node must
// also have applied it to its own copy of the data.
func TestReadWaitsUntilDataIsApplied(t *testing.T) {
	type noNetwork struct{ raft.Transport } // a one-node cluster never uses it
	s, err := NewServer(raft.Config{ID: 1, Nodes: []int{1}, Transport: noNetwork{}, Storage: &raft.MemoryStorage{}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	ctx := context.Background()
	write := func(seq uint64) Response {
		return s.Execute(ctx, Request{Op: Put, Key: "k", Value: "v", ClientID: "c", Seq: seq})
	}
	for deadline := time.Now().Add(10 * time.Second); write(1).Status != OK; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no leader")
		}
	}

	s.mu.Lock()
	s.applied-- // pretend the last entry has not been applied yet
	s.mu.Unlock()
	short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	if r := s.Execute(short, Request{Op: Get, Key: "k"}); r.Status != Unavailable {
		t.Fatalf("read from data that is behind: %+v", r)
	}
	write(2) // applying another entry brings it up to date
	if r := s.Execute(ctx, Request{Op: Get, Key: "k"}); r.Status != OK || r.Value != "v" {
		t.Fatalf("read after catching up: %+v", r)
	}
}
