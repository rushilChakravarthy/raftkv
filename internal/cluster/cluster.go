// Package cluster runs several nodes inside one process, joined by a pretend
// network that can lose, delay and duplicate messages or be cut in two. The
// tests and the demo use it to cause trouble on purpose.
package cluster

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"time"

	"raftkv/kv"
	"raftkv/raft"
)

// clientID is the "from" address of clients. Partitions do not affect them:
// a client can reach every node that is running, on either side of a split.
const clientID = 0

type Options struct {
	Nodes         int
	SnapshotEvery uint64
	Logf          func(format string, args ...any)
}

type Cluster struct {
	IDs  []int
	opts Options

	mu         sync.Mutex
	nodes      map[int]*kv.Server          // running nodes only
	disks      map[int]*raft.MemoryStorage // survive crashes
	group      map[int]int                 // nodes talk only within their group
	unreliable bool
}

func New(opts Options) (*Cluster, error) {
	c := &Cluster{
		opts:  opts,
		nodes: map[int]*kv.Server{},
		disks: map[int]*raft.MemoryStorage{},
		group: map[int]int{},
	}
	for id := 1; id <= opts.Nodes; id++ {
		c.IDs = append(c.IDs, id)
		c.disks[id] = &raft.MemoryStorage{}
	}
	for _, id := range c.IDs {
		if err := c.Start(id); err != nil {
			c.Stop()
			return nil, err
		}
	}
	return c, nil
}

// Start boots a node from its disk. It does nothing if the node is running.
func (c *Cluster) Start(id int) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.nodes[id] != nil {
		return nil
	}
	s, err := kv.NewServer(raft.Config{
		ID: id, Nodes: c.IDs, Storage: c.disks[id], Logf: c.opts.Logf,
		Transport: link{c, id},
	}, c.opts.SnapshotEvery)
	if err != nil {
		return err
	}
	c.nodes[id] = s
	return nil
}

// Crash stops a node. Everything it had only in memory is gone.
func (c *Cluster) Crash(id int) {
	c.mu.Lock()
	s := c.nodes[id]
	delete(c.nodes, id)
	c.mu.Unlock()
	if s != nil {
		s.Stop()
	}
}

func (c *Cluster) Stop() {
	for _, id := range c.IDs {
		c.Crash(id)
	}
}

// Partition cuts the network so nodes hear only others in their own group.
// Nodes not mentioned form one more group together.
func (c *Cluster) Partition(groups ...[]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.group)
	for i, g := range groups {
		for _, id := range g {
			c.group[id] = i + 1
		}
	}
}

func (c *Cluster) Heal() { c.Partition() }

// SetUnreliable makes the network lose, delay and repeat messages.
func (c *Cluster) SetUnreliable(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.unreliable = on
}

// Node returns a running node, or nil.
func (c *Cluster) Node(id int) *kv.Server {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nodes[id]
}

// Leader returns the leader with the highest term among the given nodes (all
// nodes if none are given), or 0.
func (c *Cluster) Leader(among ...int) int {
	if len(among) == 0 {
		among = c.IDs
	}
	best, bestTerm := 0, uint64(0)
	for _, id := range among {
		if n := c.Node(id); n != nil {
			if s := n.Raft().Status(); s.Role == raft.Leader && s.Term > bestTerm {
				best, bestTerm = id, s.Term
			}
		}
	}
	return best
}

// WaitLeader is Leader, but waits up to ten seconds for there to be one.
func (c *Cluster) WaitLeader(among ...int) int {
	for range 1000 {
		if id := c.Leader(among...); id != 0 {
			return id
		}
		time.Sleep(10 * time.Millisecond)
	}
	return 0
}

func (c *Cluster) Client() *kv.Client { return kv.NewClient(link{c, clientID}, c.IDs) }

// link is one machine's connection to the pretend network.
type link struct {
	c    *Cluster
	from int
}

func (l link) RequestVote(ctx context.Context, to int, a *raft.VoteArgs) (*raft.VoteReply, error) {
	return send(ctx, l, to, func(s *kv.Server) (*raft.VoteReply, error) { return s.Raft().HandleRequestVote(a) })
}

func (l link) AppendEntries(ctx context.Context, to int, a *raft.AppendArgs) (*raft.AppendReply, error) {
	return send(ctx, l, to, func(s *kv.Server) (*raft.AppendReply, error) { return s.Raft().HandleAppendEntries(a) })
}

func (l link) InstallSnapshot(ctx context.Context, to int, a *raft.SnapshotArgs) (*raft.SnapshotReply, error) {
	return send(ctx, l, to, func(s *kv.Server) (*raft.SnapshotReply, error) { return s.Raft().HandleInstallSnapshot(a) })
}

func (l link) Execute(ctx context.Context, to int, req kv.Request) (kv.Response, error) {
	return send(ctx, l, to, func(s *kv.Server) (kv.Response, error) { return s.Execute(ctx, req), nil })
}

func send[R any](ctx context.Context, l link, to int, deliver func(*kv.Server) (R, error)) (R, error) {
	var none R
	// A lost message looks like silence: the sender finds out by timing out.
	lost := func() (R, error) {
		<-ctx.Done()
		return none, ctx.Err()
	}
	node, ok := l.travel(to)
	if !ok {
		return lost()
	}
	if node == nil {
		return none, errors.New("connection refused")
	}
	if l.c.isUnreliable() && rand.IntN(20) == 0 {
		go func() { // a second copy turns up later
			time.Sleep(rand.N(time.Second))
			deliver(node)
		}()
	}
	reply, err := deliver(node)
	// The answer can get lost too, after the work has been done.
	if _, ok := l.travel(to); !ok {
		return lost()
	}
	return reply, err
}

// travel takes one trip across the network. It reports false if the message
// was lost, and otherwise the node at the far end, or nil if that is down.
func (l link) travel(to int) (*kv.Server, bool) {
	delay := time.Millisecond + rand.N(2*time.Millisecond)
	bad := l.c.isUnreliable()
	if bad {
		delay += rand.N(25 * time.Millisecond)
	}
	time.Sleep(delay)
	l.c.mu.Lock()
	defer l.c.mu.Unlock()
	if l.from != clientID && l.c.group[l.from] != l.c.group[to] || bad && rand.IntN(10) == 0 {
		return nil, false
	}
	return l.c.nodes[to], true
}

func (c *Cluster) isUnreliable() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.unreliable
}
