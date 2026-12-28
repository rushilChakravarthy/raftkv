package raft

import (
	"context"
	"time"
)

// startElection asks every other node for its vote. Requires r.mu.
//
// Two rules make a second leader in the same term impossible: each node votes
// at most once per term, and winning takes a majority. Any two majorities
// share at least one node, and that node voted only once.
func (r *Raft) startElection() {
	r.role = Candidate
	r.leaderID = None
	r.term++
	r.votedFor = r.cfg.ID
	r.saveState()
	r.resetDeadline() // random, so tied candidates rarely tie again
	r.cfg.Logf("node %d: heard no leader, asking for votes in term %d", r.cfg.ID, r.term)

	votes := 1 // its own
	if votes >= r.majority() {
		r.becomeLeader()
		return
	}
	args := &VoteArgs{
		Term: r.term, CandidateID: r.cfg.ID,
		LastLogIndex: r.last().Index, LastLogTerm: r.last().Term,
	}
	for _, peer := range r.cfg.Nodes {
		if peer == r.cfg.ID {
			continue
		}
		r.wg.Go(func() {
			ctx, cancel := context.WithTimeout(r.ctx, r.cfg.ElectionTimeout)
			defer cancel()
			reply, err := r.cfg.Transport.RequestVote(ctx, peer, args)
			if err != nil {
				return
			}
			r.mu.Lock()
			defer r.mu.Unlock()
			if r.stopped {
				return
			}
			if reply.Term > r.term {
				r.becomeFollower(reply.Term, None)
				return
			}
			// Ignore votes that arrive after this election is over.
			if r.role != Candidate || r.term != args.Term || !reply.Granted {
				return
			}
			votes++
			if votes >= r.majority() {
				r.becomeLeader()
			}
		})
	}
}

// HandleRequestVote answers another node's request for a vote.
func (r *Raft) HandleRequestVote(args *VoteArgs) (*VoteReply, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.stopped {
		return nil, ErrStopped
	}
	if args.Term > r.term {
		r.becomeFollower(args.Term, None)
	}
	// Refuse candidates whose log is behind ours. A committed entry is on a
	// majority, so a candidate missing one cannot collect a majority of votes.
	last := r.last()
	upToDate := args.LastLogTerm > last.Term ||
		args.LastLogTerm == last.Term && args.LastLogIndex >= last.Index
	granted := args.Term == r.term && upToDate &&
		(r.votedFor == None || r.votedFor == args.CandidateID)
	if granted {
		r.votedFor = args.CandidateID
		r.saveState() // before replying: a promise must survive a crash
		r.resetDeadline()
	}
	return &VoteReply{Term: r.term, Granted: granted}, nil
}

// becomeLeader requires r.mu.
func (r *Raft) becomeLeader() {
	r.cfg.Logf("node %d: elected leader for term %d", r.cfg.ID, r.term)
	r.role = Leader
	r.leaderID = r.cfg.ID
	r.peers = make(map[int]*peerState)
	for _, id := range r.cfg.Nodes {
		if id != r.cfg.ID {
			r.peers[id] = &peerState{
				next:    r.last().Index + 1,
				lastAck: time.Now(), // grace period for checkQuorum
				kick:    make(chan struct{}, 1),
			}
		}
	}
	// A leader may only count replicas for entries of its own term (see
	// advanceCommit). Writing an empty entry right away lets it learn what
	// is committed without waiting for a client.
	r.appendLocal(nil)
	for id, p := range r.peers {
		term := r.term
		r.wg.Go(func() { r.replicate(id, p, term) })
	}
	r.changed.Broadcast()
}

// checkQuorum makes a leader that cannot reach a majority step down, so its
// clients are told to look elsewhere instead of being left waiting. This is
// for responsiveness only; safety never depends on clocks. Requires r.mu.
func (r *Raft) checkQuorum() {
	reachable := 1
	for _, p := range r.peers {
		if time.Since(p.lastAck) < 2*r.cfg.ElectionTimeout {
			reachable++
		}
	}
	if reachable < r.majority() {
		r.cfg.Logf("node %d: cannot reach a majority", r.cfg.ID)
		r.becomeFollower(r.term, None)
	}
}
