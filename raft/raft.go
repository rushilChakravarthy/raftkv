package raft

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"time"
)

type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	return [...]string{"follower", "candidate", "leader"}[r]
}

type Config struct {
	ID        int   // this node, 1 or higher
	Nodes     []int // every node in the cluster, including this one
	Transport Transport
	Storage   Storage

	// How often a leader says "I'm still here". Default 75ms.
	Heartbeat time.Duration
	// A follower that hears nothing for a random time between ElectionTimeout
	// and twice that starts an election. Default 300ms. It must be several
	// heartbeats long, or a single lost message triggers an election.
	ElectionTimeout time.Duration

	// Logf, if set, receives role changes and other notable events.
	Logf func(format string, args ...any)
}

const (
	maxBatch        = 512             // most entries in one AppendEntries
	snapshotTimeout = 5 * time.Second // snapshots are big, so allow longer
)

// Raft is one node. A single mutex guards all of its state, and it is never
// held while waiting for the network or the state machine.
type Raft struct {
	cfg     Config
	applyCh chan ApplyMsg
	ctx     context.Context // cancelled by Stop
	cancel  context.CancelFunc
	wg      sync.WaitGroup

	mu      sync.Mutex
	changed *sync.Cond // commit index, role, acks or pending snapshot changed
	stopped bool

	// Saved to disk before any message that depends on them is sent.
	term     uint64
	votedFor int
	// log[0] is a placeholder holding the snapshot's index and term, so the
	// entry with index i lives at log[i-log[0].Index].
	log      []Entry
	snapshot Snapshot

	role        Role
	leaderID    int
	deadline    time.Time // when a follower gives up on the leader
	commitIndex uint64    // everything up to here is agreed and permanent
	lastApplied uint64    // everything up to here was given to the state machine
	pendingSnap *Snapshot // to be given to the state machine next

	// Used only while leader; rebuilt on every election win.
	peers     map[int]*peerState
	readRound uint64 // see read.go
}

// peerState is what a leader knows about one follower.
type peerState struct {
	next       uint64        // next log index to send
	match      uint64        // highest index known to be stored there
	lastAck    time.Time     // send time of the latest message it answered
	ackedRound uint64        // see read.go
	kick       chan struct{} // wakes the replication loop early
}

// New starts a node, resuming from whatever is in cfg.Storage.
func New(cfg Config) (*Raft, error) {
	if cfg.ID <= None || !slices.Contains(cfg.Nodes, cfg.ID) {
		return nil, fmt.Errorf("raft: node ID %d must be positive and listed in the cluster %v", cfg.ID, cfg.Nodes)
	}
	if cfg.Transport == nil || cfg.Storage == nil {
		return nil, errors.New("raft: Transport and Storage are required")
	}
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = 75 * time.Millisecond
	}
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = 300 * time.Millisecond
	}
	if cfg.Logf == nil {
		cfg.Logf = func(string, ...any) {}
	}
	hs, snap, err := cfg.Storage.Load()
	if err != nil {
		return nil, fmt.Errorf("raft: loading saved state: %w", err)
	}

	r := &Raft{
		cfg:         cfg,
		applyCh:     make(chan ApplyMsg),
		term:        hs.Term,
		votedFor:    hs.VotedFor,
		snapshot:    snap,
		commitIndex: snap.Index,
		lastApplied: snap.Index,
		log:         logAfterSnapshot(hs.Entries, snap),
	}
	r.changed = sync.NewCond(&r.mu)
	r.ctx, r.cancel = context.WithCancel(context.Background())
	if snap.Index > 0 {
		r.pendingSnap = &snap
	}
	r.resetDeadline()
	r.wg.Go(r.timerLoop)
	r.wg.Go(r.applyLoop)
	return r, nil
}

// logAfterSnapshot returns a log that starts right after snap, keeping the
// entries that continue it. The snapshot is saved before the trimmed log, so
// after a badly timed crash the saved entries may still overlap it.
func logAfterSnapshot(entries []Entry, snap Snapshot) []Entry {
	log := []Entry{{Index: snap.Index, Term: snap.Term}}
	for i, e := range entries {
		switch {
		case e.Index == snap.Index && e.Term != snap.Term:
			return log // entries belong to an abandoned history
		case e.Index == snap.Index+1:
			return append(log, entries[i:]...)
		}
	}
	return log
}

// Apply returns the channel of committed entries and snapshots, in order. It
// is closed after Stop.
func (r *Raft) Apply() <-chan ApplyMsg { return r.applyCh }

// Stop shuts the node down and waits for its background work to finish.
func (r *Raft) Stop() {
	r.mu.Lock()
	r.stopped = true
	r.cancel()
	r.changed.Broadcast()
	r.mu.Unlock()
	r.wg.Wait()
}

type Status struct {
	ID            int
	Role          Role
	Term          uint64
	Leader        int // None if unknown
	CommitIndex   uint64
	LastIndex     uint64
	SnapshotIndex uint64
}

func (r *Raft) Status() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	return Status{
		ID: r.cfg.ID, Role: r.role, Term: r.term, Leader: r.leaderID,
		CommitIndex: r.commitIndex, LastIndex: r.last().Index, SnapshotIndex: r.log[0].Index,
	}
}

// ---- helpers; all require r.mu ----

func (r *Raft) last() Entry { return r.log[len(r.log)-1] }

// at returns the entry with the given index, which must be in the log or be
// the snapshot placeholder.
func (r *Raft) at(index uint64) Entry { return r.log[index-r.log[0].Index] }

func (r *Raft) majority() int { return len(r.cfg.Nodes)/2 + 1 }

// saveState panics on failure: a node that cannot remember its promises must
// not go on making them.
func (r *Raft) saveState() {
	err := r.cfg.Storage.SaveState(HardState{Term: r.term, VotedFor: r.votedFor, Entries: r.log[1:]})
	if err != nil {
		panic(fmt.Sprintf("raft: cannot save state: %v", err))
	}
}

// saveSnapshot saves the snapshot before the shortened log. In the other order
// a crash in between would lose the entries for good.
func (r *Raft) saveSnapshot() {
	if err := r.cfg.Storage.SaveSnapshot(r.snapshot); err != nil {
		panic(fmt.Sprintf("raft: cannot save snapshot: %v", err))
	}
	r.saveState()
}

func (r *Raft) resetDeadline() {
	t := r.cfg.ElectionTimeout
	r.deadline = time.Now().Add(t + rand.N(t))
}

// becomeFollower adopts term, if newer, and gives up any other role.
func (r *Raft) becomeFollower(term uint64, leader int) {
	if r.role == Leader {
		r.cfg.Logf("node %d: stepping down as leader of term %d", r.cfg.ID, r.term)
		r.resetDeadline()
	}
	r.role = Follower
	r.leaderID = leader
	if term > r.term {
		r.term = term
		r.votedFor = None
		r.saveState()
	}
	r.changed.Broadcast()
}

// timerLoop starts elections, and makes a leader that lost touch step down.
func (r *Raft) timerLoop() {
	tick := time.NewTicker(r.cfg.ElectionTimeout / 20)
	defer tick.Stop()
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-tick.C:
		}
		r.mu.Lock()
		switch {
		case r.stopped:
		case r.role == Leader:
			r.checkQuorum()
		case time.Now().After(r.deadline):
			r.startElection()
		}
		r.mu.Unlock()
	}
}

// applyLoop feeds committed entries to the state machine. Being the only
// sender, it guarantees the order.
func (r *Raft) applyLoop() {
	defer close(r.applyCh)
	for {
		r.mu.Lock()
		for !r.stopped && r.pendingSnap == nil && r.lastApplied >= r.commitIndex {
			r.changed.Wait()
		}
		if r.stopped {
			r.mu.Unlock()
			return
		}
		var msgs []ApplyMsg
		var upTo uint64
		if snap := r.pendingSnap; snap != nil {
			r.pendingSnap = nil
			msgs = []ApplyMsg{{Snapshot: snap}}
			upTo = snap.Index
		} else {
			for i := r.lastApplied + 1; i <= r.commitIndex; i++ {
				e := r.at(i)
				msgs = append(msgs, ApplyMsg{Entry: &e})
			}
			upTo = r.commitIndex
		}
		r.mu.Unlock()

		for _, m := range msgs {
			select {
			case r.applyCh <- m:
			case <-r.ctx.Done():
				return
			}
		}
		r.mu.Lock()
		r.lastApplied = upTo
		r.mu.Unlock()
	}
}
