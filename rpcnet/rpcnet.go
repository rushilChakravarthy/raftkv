// Package rpcnet carries Raft and client messages over TCP using Go's
// standard net/rpc. There is no encryption or authentication.
package rpcnet

import (
	"context"
	"fmt"
	"net"
	"net/rpc"
	"strconv"
	"strings"
	"sync"
	"time"

	"raftkv/kv"
	"raftkv/raft"
)

// ParseCluster reads "1=host:port,2=host:port" into addresses by node ID, and
// the IDs in the order given.
func ParseCluster(s string) (addrs map[int]string, ids []int, err error) {
	addrs = map[int]string{}
	for part := range strings.SplitSeq(s, ",") {
		idText, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		id, convErr := strconv.Atoi(idText)
		if !ok || convErr != nil || id < 1 || addr == "" {
			return nil, nil, fmt.Errorf("bad cluster entry %q: want ID=host:port with ID 1 or higher", part)
		}
		if _, dup := addrs[id]; dup {
			return nil, nil, fmt.Errorf("node %d is listed twice", id)
		}
		addrs[id] = addr
		ids = append(ids, id)
	}
	return addrs, ids, nil
}

// Peers sends messages to nodes. It implements raft.Transport and kv.Dialer.
type Peers struct {
	addrs map[int]string
	mu    sync.Mutex
	conns map[int]*rpc.Client
}

func NewPeers(addrs map[int]string) *Peers {
	return &Peers{addrs: addrs, conns: map[int]*rpc.Client{}}
}

func (p *Peers) RequestVote(ctx context.Context, to int, a *raft.VoteArgs) (*raft.VoteReply, error) {
	return call[raft.VoteReply](ctx, p, to, "Node.RequestVote", a)
}

func (p *Peers) AppendEntries(ctx context.Context, to int, a *raft.AppendArgs) (*raft.AppendReply, error) {
	return call[raft.AppendReply](ctx, p, to, "Node.AppendEntries", a)
}

func (p *Peers) InstallSnapshot(ctx context.Context, to int, a *raft.SnapshotArgs) (*raft.SnapshotReply, error) {
	return call[raft.SnapshotReply](ctx, p, to, "Node.InstallSnapshot", a)
}

func (p *Peers) Execute(ctx context.Context, node int, req kv.Request) (kv.Response, error) {
	r, err := call[kv.Response](ctx, p, node, "Node.Execute", &req)
	if err != nil {
		return kv.Response{}, err
	}
	return *r, nil
}

func (p *Peers) Status(ctx context.Context, node int) (raft.Status, error) {
	r, err := call[raft.Status](ctx, p, node, "Node.Status", &struct{ Unused bool }{})
	if err != nil {
		return raft.Status{}, err
	}
	return *r, nil
}

// Close drops all connections.
func (p *Peers) Close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for id, c := range p.conns {
		c.Close()
		delete(p.conns, id)
	}
}

func call[R any](ctx context.Context, p *Peers, to int, method string, args any) (*R, error) {
	c, err := p.conn(ctx, to)
	if err != nil {
		return nil, err
	}
	// reply is not touched after a timeout: net/rpc may still write to it.
	reply := new(R)
	pending := c.Go(method, args, reply, make(chan *rpc.Call, 1))
	select {
	case <-pending.Done:
		if pending.Error != nil {
			if _, remote := pending.Error.(rpc.ServerError); !remote {
				p.drop(to, c)
			}
			return nil, pending.Error
		}
		return reply, nil
	case <-ctx.Done():
		p.drop(to, c) // the connection may be dead; dial again next time
		return nil, ctx.Err()
	}
}

func (p *Peers) conn(ctx context.Context, to int) (*rpc.Client, error) {
	p.mu.Lock()
	c := p.conns[to]
	p.mu.Unlock()
	if c != nil {
		return c, nil
	}
	addr, ok := p.addrs[to]
	if !ok {
		return nil, fmt.Errorf("no address for node %d", to)
	}
	d := net.Dialer{Timeout: time.Second}
	nc, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if existing := p.conns[to]; existing != nil { // someone else dialled too
		nc.Close()
		return existing, nil
	}
	c = rpc.NewClient(nc)
	p.conns[to] = c
	return c, nil
}

func (p *Peers) drop(to int, c *rpc.Client) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.conns[to] == c {
		delete(p.conns, to)
	}
	c.Close()
}

// Listener serves one node's incoming messages.
type Listener struct {
	l     net.Listener
	mu    sync.Mutex
	conns map[net.Conn]bool // nil once closed
}

// Serve starts answering messages for s in the background.
func Serve(l net.Listener, s *kv.Server) (*Listener, error) {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Node", &service{s}); err != nil {
		return nil, err
	}
	ln := &Listener{l: l, conns: map[net.Conn]bool{}}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			if !ln.track(c) {
				c.Close()
				return
			}
			go func() {
				srv.ServeConn(c)
				ln.untrack(c)
			}()
		}
	}()
	return ln, nil
}

func (ln *Listener) track(c net.Conn) bool {
	ln.mu.Lock()
	defer ln.mu.Unlock()
	if ln.conns == nil {
		return false
	}
	ln.conns[c] = true
	return true
}

func (ln *Listener) untrack(c net.Conn) {
	ln.mu.Lock()
	defer ln.mu.Unlock()
	delete(ln.conns, c)
}

func (ln *Listener) Close() {
	ln.l.Close()
	ln.mu.Lock()
	defer ln.mu.Unlock()
	for c := range ln.conns {
		c.Close()
	}
	ln.conns = nil
}

// service exposes a node's methods in the shape net/rpc requires.
type service struct{ s *kv.Server }

func (v *service) RequestVote(a *raft.VoteArgs, out *raft.VoteReply) error {
	return set(out)(v.s.Raft().HandleRequestVote(a))
}

func (v *service) AppendEntries(a *raft.AppendArgs, out *raft.AppendReply) error {
	return set(out)(v.s.Raft().HandleAppendEntries(a))
}

func (v *service) InstallSnapshot(a *raft.SnapshotArgs, out *raft.SnapshotReply) error {
	return set(out)(v.s.Raft().HandleInstallSnapshot(a))
}

func (v *service) Execute(req *kv.Request, out *kv.Response) error {
	*out = v.s.Execute(context.Background(), *req)
	return nil
}

func (v *service) Status(_ *struct{ Unused bool }, out *raft.Status) error {
	*out = v.s.Raft().Status()
	return nil
}

func set[T any](out *T) func(*T, error) error {
	return func(v *T, err error) error {
		if err == nil {
			*out = *v
		}
		return err
	}
}
