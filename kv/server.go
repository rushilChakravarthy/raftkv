package kv

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"raftkv/raft"
)

// requestTimeout bounds how long the server works on one request.
const requestTimeout = 3 * time.Second

type Server struct {
	raft          *raft.Raft
	snapshotEvery uint64
	done          chan struct{}

	mu      sync.Mutex // may be held while calling raft, never the reverse
	advance *sync.Cond // applied increased, or the server stopped
	store   *store
	applied uint64
	waiting map[uint64]waiter // log index -> client request waiting for it
	stopped bool
}

type waiter struct {
	term uint64
	ch   chan Response // buffered, so applying never blocks
}

// NewServer starts a node. It takes a snapshot after every snapshotEvery log
// entries; 0 means the default of 1000.
func NewServer(cfg raft.Config, snapshotEvery uint64) (*Server, error) {
	r, err := raft.New(cfg)
	if err != nil {
		return nil, err
	}
	if snapshotEvery == 0 {
		snapshotEvery = 1000
	}
	s := &Server{
		raft:          r,
		snapshotEvery: snapshotEvery,
		done:          make(chan struct{}),
		store:         newStore(),
		waiting:       map[uint64]waiter{},
	}
	s.advance = sync.NewCond(&s.mu)
	go s.applyLoop()
	return s, nil
}

func (s *Server) Raft() *raft.Raft { return s.raft }

func (s *Server) Stop() {
	s.raft.Stop() // closes the Apply channel, which ends applyLoop
	<-s.done
}

// Dump returns this node's own copy of the data, which may be behind. It is
// for comparing nodes in tests and the demo; clients should use Get.
func (s *Server) Dump() map[string]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.store.copyData()
}

// Execute carries out one client request.
func (s *Server) Execute(ctx context.Context, req Request) Response {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	switch req.Op {
	case Get:
		return s.read(ctx, req.Key)
	case Put, Append, Delete, CompareAndSwap:
		if req.ClientID == "" || req.Seq == 0 {
			return Response{Status: BadRequest}
		}
		return s.write(ctx, req)
	default:
		return Response{Status: BadRequest}
	}
}

func (s *Server) read(ctx context.Context, key string) Response {
	index, err := s.raft.ReadIndex(ctx)
	if err != nil {
		return s.failure(err)
	}
	stop := context.AfterFunc(ctx, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.advance.Broadcast()
	})
	defer stop()

	s.mu.Lock()
	defer s.mu.Unlock()
	for s.applied < index {
		if s.stopped || ctx.Err() != nil {
			return Response{Status: Unavailable}
		}
		s.advance.Wait()
	}
	v, ok := s.store.Data[key]
	return Response{Value: v, Found: ok}
}

func (s *Server) write(ctx context.Context, req Request) Response {
	// Holding mu here means applyLoop cannot reach the entry before the
	// waiter is registered.
	s.mu.Lock()
	index, term, err := s.raft.Propose(encode(req))
	if err != nil {
		s.mu.Unlock()
		return s.failure(err)
	}
	w := waiter{term: term, ch: make(chan Response, 1)}
	s.waiting[index] = w
	s.mu.Unlock()

	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.waiting[index] == w {
			delete(s.waiting, index)
		}
	}()

	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case resp := <-w.ch:
			return resp
		case <-ctx.Done():
			return Response{Status: Unavailable}
		case <-s.done:
			return Response{Status: Unavailable}
		case <-tick.C:
			// If leadership was lost the entry may never commit. Let the
			// client retry; its sequence number makes that harmless.
			if st := s.raft.Status(); st.Role != raft.Leader || st.Term != term {
				return s.failure(raft.ErrNotLeader)
			}
		}
	}
}

func (s *Server) failure(err error) Response {
	if errors.Is(err, raft.ErrNotLeader) {
		return Response{Status: NotLeader, Leader: s.raft.Status().Leader}
	}
	return Response{Status: Unavailable}
}

func (s *Server) applyLoop() {
	defer close(s.done)
	var lastSnapshot uint64
	for msg := range s.raft.Apply() {
		s.mu.Lock()
		if snap := msg.Snapshot; snap != nil {
			restored, err := restoreStore(snap.Data)
			if err != nil {
				panic(fmt.Sprintf("kv: unreadable snapshot: %v", err))
			}
			s.store = restored
			s.applied, lastSnapshot = snap.Index, snap.Index
		} else {
			s.applyEntry(msg.Entry)
		}
		s.advance.Broadcast()
		if s.applied-lastSnapshot >= s.snapshotEvery {
			s.raft.Compact(s.applied, s.store.snapshot())
			lastSnapshot = s.applied
		}
		s.mu.Unlock()
	}
	s.mu.Lock()
	s.stopped = true
	s.advance.Broadcast()
	s.mu.Unlock()
}

// applyEntry requires s.mu.
func (s *Server) applyEntry(e *raft.Entry) {
	var resp Response
	if len(e.Command) > 0 { // a new leader's first entry is empty
		var req Request
		if err := decode(e.Command, &req); err != nil {
			panic(fmt.Sprintf("kv: unreadable log entry %d: %v", e.Index, err))
		}
		resp = s.store.apply(req)
	}
	s.applied = e.Index
	if w, ok := s.waiting[e.Index]; ok {
		delete(s.waiting, e.Index)
		if w.term != e.Term {
			// Another leader's entry took this position; ours was discarded.
			resp = s.failure(raft.ErrNotLeader)
		}
		w.ch <- resp
	}
}
