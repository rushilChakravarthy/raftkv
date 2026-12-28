package raft

import (
	"context"
	"slices"
	"time"
)

// Propose adds a command to the log if this node is the leader. It returns
// where the command was placed, not that it is committed. The command is
// committed only if an entry with this same index AND term comes out of
// Apply; a different term there means it was lost to a leadership change.
func (r *Raft) Propose(command []byte) (index, term uint64, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return 0, 0, ErrStopped
	}
	if r.role != Leader {
		return 0, 0, ErrNotLeader
	}
	e := r.appendLocal(command)
	return e.Index, e.Term, nil
}

// appendLocal requires r.mu and leadership.
func (r *Raft) appendLocal(command []byte) Entry {
	e := Entry{Index: r.last().Index + 1, Term: r.term, Command: command}
	r.log = append(r.log, e)
	r.saveState()
	r.advanceCommit() // enough on its own in a one-node cluster
	r.kickAll()
	return e
}

func (r *Raft) kickAll() {
	for _, p := range r.peers {
		p.wake()
	}
}

func (p *peerState) wake() {
	select {
	case p.kick <- struct{}{}:
	default: // already due to wake
	}
}

// replicate keeps one follower up to date for as long as this node leads the
// given term. With nothing new to send, its messages act as heartbeats.
func (r *Raft) replicate(peer int, p *peerState, term uint64) {
	tick := time.NewTicker(r.cfg.Heartbeat)
	defer tick.Stop()
	for r.sendOnce(peer, p, term) {
		select {
		case <-r.ctx.Done():
			return
		case <-tick.C:
		case <-p.kick:
		}
	}
}

// sendOnce sends one message and handles the answer. It returns false once
// this node no longer leads the term.
func (r *Raft) sendOnce(peer int, p *peerState, term uint64) bool {
	r.mu.Lock()
	if r.stopped || r.role != Leader || r.term != term {
		r.mu.Unlock()
		return false
	}
	sentAt, round := time.Now(), r.readRound

	if p.next <= r.log[0].Index {
		// The entries this follower needs were compacted away.
		args := &SnapshotArgs{Term: term, LeaderID: r.cfg.ID, Snapshot: r.snapshot}
		r.mu.Unlock()
		r.cfg.Logf("node %d: node %d is far behind, sending snapshot up to entry %d", r.cfg.ID, peer, args.Snapshot.Index)
		ctx, cancel := context.WithTimeout(r.ctx, snapshotTimeout)
		defer cancel()
		reply, err := r.cfg.Transport.InstallSnapshot(ctx, peer, args)

		r.mu.Lock()
		defer r.mu.Unlock()
		if err != nil {
			return true
		}
		if !r.acknowledged(p, term, reply.Term, sentAt, round) {
			return false
		}
		r.stored(p, args.Snapshot.Index)
		return true
	}

	prev := r.at(p.next - 1)
	from := p.next - r.log[0].Index
	to := min(from+maxBatch, uint64(len(r.log)))
	args := &AppendArgs{
		Term: term, LeaderID: r.cfg.ID,
		PrevLogIndex: prev.Index, PrevLogTerm: prev.Term,
		Entries:      slices.Clone(r.log[from:to]),
		LeaderCommit: r.commitIndex,
	}
	r.mu.Unlock()
	ctx, cancel := context.WithTimeout(r.ctx, r.cfg.ElectionTimeout)
	defer cancel()
	reply, err := r.cfg.Transport.AppendEntries(ctx, peer, args)

	r.mu.Lock()
	defer r.mu.Unlock()
	if err != nil {
		return true // retry at the next heartbeat
	}
	if !r.acknowledged(p, term, reply.Term, sentAt, round) {
		return false
	}
	if reply.Success {
		r.stored(p, prev.Index+uint64(len(args.Entries)))
		return true
	}
	p.next = max(r.nextAfterConflict(reply), p.match+1)
	p.wake()
	return true
}

// acknowledged processes the part common to every answer: the follower either
// still accepts this leader, or knows of a newer term. Requires r.mu.
func (r *Raft) acknowledged(p *peerState, term, replyTerm uint64, sentAt time.Time, round uint64) bool {
	if r.stopped {
		return false
	}
	if replyTerm > r.term {
		r.becomeFollower(replyTerm, None)
		return false
	}
	if r.role != Leader || r.term != term {
		return false
	}
	p.lastAck = sentAt
	p.ackedRound = round
	r.changed.Broadcast()
	return true
}

// stored records that a follower has everything up to index. Requires r.mu.
func (r *Raft) stored(p *peerState, index uint64) {
	p.match = max(p.match, index)
	p.next = p.match + 1
	r.advanceCommit()
	if p.next <= r.last().Index {
		p.wake()
	}
}

// nextAfterConflict picks where to resume after a refusal. Requires r.mu.
func (r *Raft) nextAfterConflict(reply *AppendReply) uint64 {
	if reply.ConflictTerm != 0 {
		for i := len(r.log) - 1; i > 0 && r.log[i].Term >= reply.ConflictTerm; i-- {
			if r.log[i].Term == reply.ConflictTerm {
				return r.log[i].Index + 1
			}
		}
	}
	return reply.ConflictIndex
}

// advanceCommit marks entries stored on a majority as committed. Requires r.mu.
func (r *Raft) advanceCommit() {
	stored := []uint64{r.last().Index}
	for _, p := range r.peers {
		stored = append(stored, p.match)
	}
	slices.Sort(stored)
	// The highest index that a majority has reached.
	n := stored[len(stored)-r.majority()]
	// An older term's entry can be on a majority and still be overwritten by
	// a later leader (Raft paper, figure 8). Only entries from this term are
	// counted; committing one commits everything before it too.
	if n > r.commitIndex && r.at(n).Term == r.term {
		r.commitIndex = n
		r.changed.Broadcast()
	}
}

// HandleAppendEntries processes new entries or a heartbeat from a leader.
func (r *Raft) HandleAppendEntries(args *AppendArgs) (*AppendReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, ErrStopped
	}
	if args.Term < r.term {
		return &AppendReply{Term: r.term}, nil // a stale leader: tell it so
	}
	r.becomeFollower(args.Term, args.LeaderID)
	r.resetDeadline()
	reply := &AppendReply{Term: r.term}

	// Anything our snapshot covers is committed, so it already matches.
	prevIndex, prevTerm, entries := args.PrevLogIndex, args.PrevLogTerm, args.Entries
	if base := r.log[0]; prevIndex < base.Index {
		covered := min(base.Index-prevIndex, uint64(len(entries)))
		entries = entries[covered:]
		prevIndex, prevTerm = base.Index, base.Term
	}

	// Refuse unless our logs agree just before the new entries. By induction,
	// agreeing there means agreeing on everything earlier.
	if prevIndex > r.last().Index {
		reply.ConflictIndex = r.last().Index + 1
		return reply, nil
	}
	if have := r.at(prevIndex); have.Term != prevTerm {
		first := have.Index
		for first > r.log[0].Index+1 && r.at(first-1).Term == have.Term {
			first--
		}
		reply.ConflictTerm, reply.ConflictIndex = have.Term, first
		return reply, nil
	}

	// Cut the log only at a real disagreement. A delayed old message must not
	// erase newer entries we have already acknowledged.
	for i, e := range entries {
		if e.Index <= r.last().Index && r.at(e.Index).Term == e.Term {
			continue
		}
		keep := e.Index - r.log[0].Index
		r.log = append(slices.Clone(r.log[:keep]), entries[i:]...)
		r.saveState() // before replying: the leader will count this copy
		break
	}

	// Only entries checked by this message are known to match the leader's.
	if c := min(args.LeaderCommit, prevIndex+uint64(len(entries))); c > r.commitIndex {
		r.commitIndex = c
		r.changed.Broadcast()
	}
	reply.Success = true
	return reply, nil
}
