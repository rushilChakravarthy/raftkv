// Package kv is a key-value store built on package raft.
//
//	store.go   the data itself: a map, plus memory of past requests
//	server.go  turns client requests into log entries and safe reads
//	client.go  finds the leader and retries
package kv

import (
	"bytes"
	"encoding/gob"
	"maps"
)

type OpKind int

const (
	Get OpKind = iota
	Put
	Append
	Delete
	CompareAndSwap
)

type Request struct {
	Op       OpKind
	Key      string
	Value    string
	Expected string // CompareAndSwap only: write Value if the key holds this

	// ClientID and Seq identify a write, so that a retry is recognised as the
	// same request and not carried out twice.
	ClientID string
	Seq      uint64
}

type Status int

const (
	OK Status = iota
	NotLeader
	Unavailable // no answer in time; a write may or may not have happened
	StaleRequest
	BadRequest
)

func (s Status) String() string {
	return [...]string{"ok", "not the leader", "unavailable", "stale request", "bad request"}[s]
}

type Response struct {
	Status  Status
	Value   string // Get
	Found   bool   // Get
	Swapped bool   // CompareAndSwap
	Leader  int    // with NotLeader: who to try, or 0 if unknown
}

// store is the replicated state machine. Every node applies the same requests
// in the same order, so apply must depend on nothing else: no clocks, no
// random numbers.
type store struct {
	Data     map[string]string
	Sessions map[string]session // by client ID
}

// session remembers a client's latest write and its answer. One is enough
// because a client sends its next write only after finishing the last. It is
// part of the replicated data, so it survives leader changes and snapshots.
type session struct {
	Seq      uint64
	Response Response
}

func newStore() *store {
	return &store{Data: map[string]string{}, Sessions: map[string]session{}}
}

func (s *store) apply(r Request) Response {
	last := s.Sessions[r.ClientID]
	if r.Seq == last.Seq {
		return last.Response // a retry: repeat the answer, not the write
	}
	if r.Seq < last.Seq {
		return Response{Status: StaleRequest} // late copy of a finished write
	}
	var resp Response
	switch r.Op {
	case Put:
		s.Data[r.Key] = r.Value
	case Append:
		s.Data[r.Key] += r.Value
	case Delete:
		delete(s.Data, r.Key)
	case CompareAndSwap:
		if v, ok := s.Data[r.Key]; ok && v == r.Expected {
			s.Data[r.Key] = r.Value
			resp.Swapped = true
		}
	}
	s.Sessions[r.ClientID] = session{Seq: r.Seq, Response: resp}
	return resp
}

func (s *store) snapshot() []byte { return encode(s) }

func restoreStore(data []byte) (*store, error) {
	s := newStore()
	err := decode(data, s)
	return s, err
}

func encode(v any) []byte {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(v); err != nil {
		panic(err) // only possible for types gob cannot represent
	}
	return b.Bytes()
}

func decode(data []byte, into any) error {
	return gob.NewDecoder(bytes.NewReader(data)).Decode(into)
}

func (s *store) copyData() map[string]string { return maps.Clone(s.Data) }
