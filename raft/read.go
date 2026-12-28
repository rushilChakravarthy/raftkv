package raft

import "context"

// ReadIndex makes reads safe without writing them to the log.
//
// The danger: a leader cut off from the others may not know it was replaced,
// and would happily answer with old data. So before each read the leader:
//
//  1. makes sure it knows what is committed (its no-op entry has committed),
//  2. notes the current commit index,
//  3. asks a majority "am I still your leader?" with a message sent after
//     the read arrived,
//  4. returns the noted index.
//
// The caller then waits until its state machine has applied that index, and
// reads. Reads that arrive together share the same confirmation messages.
func (r *Raft) ReadIndex(ctx context.Context) (uint64, error) {
	stop := context.AfterFunc(ctx, func() {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.changed.Broadcast()
	})
	defer stop()

	r.mu.Lock()
	defer r.mu.Unlock()
	term := r.term
	// waitFor blocks until ok() is true or this node can no longer answer.
	waitFor := func(ok func() bool) error {
		for {
			switch {
			case r.stopped:
				return ErrStopped
			case r.role != Leader || r.term != term:
				return ErrNotLeader
			case ok():
				return nil
			case ctx.Err() != nil:
				return ctx.Err()
			}
			r.changed.Wait()
		}
	}

	if err := waitFor(func() bool { return r.at(r.commitIndex).Term == term }); err != nil {
		return 0, err
	}
	index := r.commitIndex

	// sendOnce notes the round number current when each message is sent. So a
	// follower that answered this round or a later one was asked after this
	// read arrived.
	r.readRound++
	round := r.readRound
	r.kickAll()
	err := waitFor(func() bool {
		confirmed := 1
		for _, p := range r.peers {
			if p.ackedRound >= round {
				confirmed++
			}
		}
		return confirmed >= r.majority()
	})
	return index, err
}
