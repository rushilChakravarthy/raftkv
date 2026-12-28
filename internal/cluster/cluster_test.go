package cluster

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"raftkv/internal/lincheck"
	"raftkv/kv"
	"raftkv/raft"
)

// run executes a test on a fake clock (testing/synctest): sleeps and timeouts
// cost no real time, so minutes of cluster life take a moment.
func run(t *testing.T, opts Options, test func(t *testing.T, c *Cluster)) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		c, err := New(opts)
		if err != nil {
			t.Fatal(err)
		}
		defer time.Sleep(10 * time.Second) // let messages in flight expire
		defer c.Stop()
		test(t, c)
	})
}

func within(d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), d)
	context.AfterFunc(ctx, cancel)
	return ctx
}

func leader(t *testing.T, c *Cluster, among ...int) int {
	t.Helper()
	id := c.WaitLeader(among...)
	if id == 0 {
		t.Fatal("no leader was elected")
	}
	return id
}

func put(t *testing.T, cl *kv.Client, key, value string) {
	t.Helper()
	if err := cl.Put(within(20*time.Second), key, value); err != nil {
		t.Fatalf("put %s=%s: %v", key, value, err)
	}
}

func wantGet(t *testing.T, cl *kv.Client, key, want string) {
	t.Helper()
	got, _, err := cl.Get(within(20*time.Second), key)
	if err != nil {
		t.Fatalf("get %s: %v", key, err)
	}
	if got != want {
		t.Fatalf("get %s = %q, want %q", key, got, want)
	}
}

// wantConverged checks that all nodes end up holding identical data.
func wantConverged(t *testing.T, c *Cluster) {
	t.Helper()
	time.Sleep(5 * time.Second)
	want := c.Node(c.IDs[0]).Dump()
	for _, id := range c.IDs[1:] {
		if got := c.Node(id).Dump(); !maps.Equal(got, want) {
			t.Fatalf("node %d holds %v\nnode %d holds %v", c.IDs[0], want, id, got)
		}
	}
}

func others(c *Cluster, not int) []int {
	var ids []int
	for _, id := range c.IDs {
		if id != not {
			ids = append(ids, id)
		}
	}
	return ids
}

func TestBasicOperations(t *testing.T) {
	for _, n := range []int{1, 3, 5} {
		t.Run(fmt.Sprint(n, "nodes"), func(t *testing.T) {
			run(t, Options{Nodes: n}, func(t *testing.T, c *Cluster) {
				cl, ctx := c.Client(), within(time.Minute)
				put(t, cl, "k", "a")
				if err := cl.Append(ctx, "k", "b"); err != nil {
					t.Fatal(err)
				}
				wantGet(t, cl, "k", "ab")
				if ok, err := cl.CompareAndSwap(ctx, "k", "wrong", "x"); ok || err != nil {
					t.Fatalf("cas with wrong value: %v %v", ok, err)
				}
				if ok, err := cl.CompareAndSwap(ctx, "k", "ab", "c"); !ok || err != nil {
					t.Fatalf("cas with right value: %v %v", ok, err)
				}
				wantGet(t, cl, "k", "c")
				if err := cl.Delete(ctx, "k"); err != nil {
					t.Fatal(err)
				}
				if _, found, err := cl.Get(ctx, "k"); found || err != nil {
					t.Fatalf("after delete: found=%v err=%v", found, err)
				}
				wantConverged(t, c)
			})
		})
	}
}

func TestQuietClusterKeepsItsLeader(t *testing.T) {
	run(t, Options{Nodes: 5}, func(t *testing.T, c *Cluster) {
		id := leader(t, c)
		term := c.Node(id).Raft().Status().Term
		time.Sleep(5 * time.Minute)
		if s := c.Node(id).Raft().Status(); s.Role != raft.Leader || s.Term != term {
			t.Fatalf("leadership moved with no failures: %+v", s)
		}
	})
}

func TestLeaderCrash(t *testing.T) {
	run(t, Options{Nodes: 3}, func(t *testing.T, c *Cluster) {
		cl := c.Client()
		put(t, cl, "k", "before")
		old := leader(t, c)
		c.Crash(old)
		wantGet(t, cl, "k", "before")
		put(t, cl, "k", "after")
		if err := c.Start(old); err != nil {
			t.Fatal(err)
		}
		wantGet(t, cl, "k", "after")
		wantConverged(t, c)
	})
}

func TestWholeClusterRestart(t *testing.T) {
	run(t, Options{Nodes: 3, SnapshotEvery: 10}, func(t *testing.T, c *Cluster) {
		cl := c.Client()
		for i := range 25 { // some in the snapshot, some only in the log
			put(t, cl, fmt.Sprint("k", i), fmt.Sprint(i))
		}
		c.Stop()
		for _, id := range c.IDs {
			if err := c.Start(id); err != nil {
				t.Fatal(err)
			}
		}
		for i := range 25 {
			wantGet(t, cl, fmt.Sprint("k", i), fmt.Sprint(i))
		}
	})
}

func TestNoMajorityNoProgress(t *testing.T) {
	run(t, Options{Nodes: 3}, func(t *testing.T, c *Cluster) {
		cl := c.Client()
		put(t, cl, "k", "v")
		c.Crash(1)
		c.Crash(2)
		if err := cl.Put(within(5*time.Second), "k", "x"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("write with one node of three: %v", err)
		}
		if _, _, err := cl.Get(within(5*time.Second), "k"); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("read with one node of three: %v", err)
		}
		c.Start(1)
		put(t, cl, "k", "y")
		wantGet(t, cl, "k", "y")
	})
}

// The leader is cut off along with a minority. It still believes it leads.
func TestSplitBrain(t *testing.T) {
	run(t, Options{Nodes: 5}, func(t *testing.T, c *Cluster) {
		cl := c.Client()
		put(t, cl, "k", "old")
		stale := leader(t, c)
		rest := others(c, stale)
		minority, majority := []int{stale, rest[0]}, rest[1:]
		c.Partition(minority, majority)

		// Ask it while it has not noticed yet: it must neither accept the
		// write nor answer the read.
		if c.Node(stale).Raft().Status().Role != raft.Leader {
			t.Fatal("test needs the old leader to still think it leads")
		}
		var wg sync.WaitGroup
		wg.Go(func() {
			r := c.Node(stale).Execute(within(3*time.Second), kv.Request{Op: kv.Put, Key: "k", Value: "lost", ClientID: "x", Seq: 1})
			if r.Status == kv.OK {
				t.Error("stale leader confirmed a write")
			}
		})
		wg.Go(func() {
			r := c.Node(stale).Execute(within(3*time.Second), kv.Request{Op: kv.Get, Key: "k"})
			if r.Status == kv.OK {
				t.Error("stale leader answered a read")
			}
		})
		leader(t, c, majority...)
		put(t, cl, "k", "new")
		wantGet(t, cl, "k", "new")
		wg.Wait()
		if s := c.Node(stale).Raft().Status(); s.Role == raft.Leader {
			t.Error("cut-off leader never stepped down")
		}

		c.Heal()
		wantConverged(t, c)
		wantGet(t, cl, "k", "new") // and "lost" is gone everywhere
	})
}

func TestRetryIsNotAppliedTwice(t *testing.T) {
	run(t, Options{Nodes: 3, SnapshotEvery: 5}, func(t *testing.T, c *Cluster) {
		req := kv.Request{Op: kv.Append, Key: "k", Value: "x", ClientID: "alice", Seq: 1}
		send := func() {
			t.Helper()
			if r := c.Node(leader(t, c)).Execute(within(3*time.Second), req); r.Status != kv.OK {
				t.Fatalf("append: %v", r.Status)
			}
		}
		send()
		send()
		// The memory of past requests must survive a new leader...
		old := leader(t, c)
		c.Crash(old)
		send()
		c.Start(old)
		// ...and a restart from a snapshot.
		cl := c.Client()
		for i := range 12 {
			put(t, cl, "filler", fmt.Sprint(i))
		}
		c.Stop()
		for _, id := range c.IDs {
			c.Start(id)
		}
		send()
		wantGet(t, cl, "k", "x")
	})
}

func TestSnapshotCatchesUpStraggler(t *testing.T) {
	run(t, Options{Nodes: 3, SnapshotEvery: 20}, func(t *testing.T, c *Cluster) {
		cl := c.Client()
		put(t, cl, "k", "v")
		slow := others(c, leader(t, c))[0]
		c.Crash(slow)
		for i := range 200 {
			put(t, cl, fmt.Sprint("k", i%7), fmt.Sprint(i))
		}
		c.Start(slow)
		wantConverged(t, c)
		for _, id := range c.IDs {
			s := c.Node(id).Raft().Status()
			if s.SnapshotIndex == 0 || s.LastIndex-s.SnapshotIndex > 25 {
				t.Errorf("node %d log was not kept short: %+v", id, s)
			}
		}
	})
}

// Clients hammer the store while nodes crash, the network splits, and
// messages are lost, late and repeated. Afterwards the full history must be
// linearizable, and all nodes must agree.
func TestChaos(t *testing.T) {
	const (
		rounds  = 30 // each on fresh keys, to keep histories checkable
		clients = 5
		opsEach = 8
		keys    = 2
	)
	for _, n := range []int{3, 5} {
		t.Run(fmt.Sprint(n, "nodes"), func(t *testing.T) {
			run(t, Options{Nodes: n, SnapshotEvery: 25}, func(t *testing.T, c *Cluster) {
				c.SetUnreliable(true)
				stop := make(chan struct{})
				var trouble sync.WaitGroup
				trouble.Go(func() { causeTrouble(c, stop) })

				var mu sync.Mutex
				history := map[string][]lincheck.Op{}
				var work sync.WaitGroup
				for id := range clients {
					work.Go(func() {
						cl := c.Client()
						for i := range rounds * opsEach {
							key := fmt.Sprintf("r%d-k%d", i/opsEach, rand.IntN(keys))
							op := lincheck.Op{Kind: lincheck.Kind(rand.IntN(3)), Value: fmt.Sprintf("%d.%d ", id, i), Start: time.Now()}
							var err error
							ctx := within(5 * time.Minute)
							switch op.Kind {
							case lincheck.Get:
								op.Value, _, err = cl.Get(ctx, key)
							case lincheck.Put:
								err = cl.Put(ctx, key, op.Value)
							case lincheck.Append:
								err = cl.Append(ctx, key, op.Value)
							}
							op.End = time.Now()
							if err != nil {
								t.Errorf("client %d: %v", id, err)
								return
							}
							mu.Lock()
							history[key] = append(history[key], op)
							mu.Unlock()
						}
					})
				}
				work.Wait()
				close(stop)
				trouble.Wait()
				c.Heal()
				c.SetUnreliable(false)
				for _, id := range c.IDs {
					c.Start(id)
				}
				wantConverged(t, c)
				for key, ops := range history {
					if !lincheck.Check(ops) {
						t.Errorf("history of %s is not linearizable: %+v", key, ops)
					}
				}
			})
		})
	}
}

func causeTrouble(c *Cluster, stop <-chan struct{}) {
	for {
		switch rand.IntN(4) {
		case 0: // crash a random node
			c.Crash(c.IDs[rand.IntN(len(c.IDs))])
		case 1: // crash the leader
			if id := c.Leader(); id != 0 {
				c.Crash(id)
			}
		case 2: // split at random
			var a []int
			for _, id := range c.IDs {
				if rand.IntN(2) == 0 {
					a = append(a, id)
				}
			}
			c.Partition(a)
		case 3: // cut off the leader alone
			if id := c.Leader(); id != 0 {
				c.Partition([]int{id})
			}
		}
		select {
		case <-stop:
			return
		case <-time.After(rand.N(3 * time.Second)):
		}
		if rand.IntN(2) == 0 {
			c.Heal()
			for _, id := range c.IDs {
				c.Start(id)
			}
			select {
			case <-stop:
				return
			case <-time.After(rand.N(2 * time.Second)):
			}
		}
	}
}
