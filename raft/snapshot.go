package raft

// Compact tells Raft that data captures the state machine after applying
// everything up to index, so those log entries can be thrown away.
func (r *Raft) Compact(index uint64, data []byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped || index <= r.log[0].Index || index > r.commitIndex {
		return
	}
	r.snapshot = Snapshot{Index: index, Term: r.at(index).Term, Data: data}
	r.log = logAfterSnapshot(r.log[1:], r.snapshot)
	r.saveSnapshot()
	r.cfg.Logf("node %d: compacted log up to entry %d", r.cfg.ID, index)
}

// HandleInstallSnapshot replaces this node's state with the leader's snapshot.
// It is used when the leader no longer has the entries this node is missing.
func (r *Raft) HandleInstallSnapshot(args *SnapshotArgs) (*SnapshotReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, ErrStopped
	}
	if args.Term < r.term {
		return &SnapshotReply{Term: r.term}, nil
	}
	r.becomeFollower(args.Term, args.LeaderID)
	r.resetDeadline()

	// If we already know everything in it is committed, it would only move us
	// backwards.
	if snap := args.Snapshot; snap.Index > r.commitIndex {
		r.snapshot = snap
		r.log = logAfterSnapshot(r.log[1:], snap)
		r.saveSnapshot()
		r.commitIndex = snap.Index
		r.pendingSnap = &snap
		r.changed.Broadcast()
	}
	return &SnapshotReply{Term: r.term}, nil
}
