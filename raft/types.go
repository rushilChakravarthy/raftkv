// Package raft implements the Raft consensus algorithm: a way for a group of
// computers to agree on one ordered list of commands (the "log"), even while
// some of them crash or the network between them misbehaves.
//
// The package knows nothing about keys and values. It only promises that every
// node receives the same commands in the same order.
//
// Where to look:
//
//	raft.go         the Raft struct, start-up, shutdown, shared helpers
//	election.go     choosing a leader
//	replication.go  copying the log from the leader to everyone else
//	snapshot.go     throwing away old log entries safely
//	read.go         ReadIndex: reads that are never stale
//	storage.go      what has to survive a crash
package raft

import (
	"context"
	"errors"
)

// None means "no node". Real node IDs start at 1.
const None = 0

var (
	ErrNotLeader = errors.New("raft: this node is not the leader")
	ErrStopped   = errors.New("raft: node is stopped")
)

// Entry is one line in the shared log.
type Entry struct {
	Index   uint64 // position in the log, starting at 1
	Term    uint64 // the term of the leader that created it
	Command []byte // opaque to Raft; empty for the no-op a new leader writes
}

// Snapshot is the state machine's contents after applying everything up to and
// including Index. It replaces all of those log entries.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// ApplyMsg is handed to the state machine. Exactly one field is set.
type ApplyMsg struct {
	Entry    *Entry
	Snapshot *Snapshot
}

type VoteArgs struct {
	Term         uint64
	CandidateID  int
	LastLogIndex uint64
	LastLogTerm  uint64
}

type VoteReply struct {
	Term    uint64
	Granted bool
}

type AppendArgs struct {
	Term         uint64
	LeaderID     int
	PrevLogIndex uint64 // the entry just before Entries...
	PrevLogTerm  uint64 // ...must match on the follower, or it refuses
	Entries      []Entry
	LeaderCommit uint64
}

type AppendReply struct {
	Term    uint64
	Success bool
	// On a mismatch these let the leader skip back a whole term at a time
	// rather than one entry per round trip.
	ConflictTerm  uint64 // 0 if the follower's log is simply too short
	ConflictIndex uint64
}

type SnapshotArgs struct {
	Term     uint64
	LeaderID int
	Snapshot Snapshot
}

type SnapshotReply struct {
	Term uint64
}

// Transport carries messages to other nodes. An error means "no answer"; the
// message may or may not have been processed. Raft copes with either.
type Transport interface {
	RequestVote(ctx context.Context, to int, args *VoteArgs) (*VoteReply, error)
	AppendEntries(ctx context.Context, to int, args *AppendArgs) (*AppendReply, error)
	InstallSnapshot(ctx context.Context, to int, args *SnapshotArgs) (*SnapshotReply, error)
}
