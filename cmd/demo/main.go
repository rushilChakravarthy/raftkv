// Command demo tells the story of the project by running a five-node cluster
// inside one process and breaking it on purpose. Run it with -v to see what
// the nodes themselves are saying.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"raftkv/internal/cluster"
	"raftkv/kv"
)

func main() {
	verbose := flag.Bool("v", false, "show the nodes' own log messages")
	flag.Parse()
	opts := cluster.Options{Nodes: 5, SnapshotEvery: 50}
	if *verbose {
		opts.Logf = func(f string, a ...any) { fmt.Printf("      | "+f+"\n", a...) }
	}
	c, err := cluster.New(opts)
	check(err)
	defer c.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cl := c.Client()

	title("1. Choosing a leader")
	say("Five computers start up. None is in charge, so they hold a vote.")
	first := waitLeader(c)
	say("Node %d won and is now the leader.", first)

	title("2. Saving something")
	check(cl.Put(ctx, "balance", "100"))
	say("Saved balance = 100. At least 3 of the 5 nodes wrote it down before we were told \"ok\".")

	title("3. The leader crashes")
	c.Crash(first)
	say("Node %d is switched off. The others notice the silence and vote again.", first)
	second := waitLeader(c)
	say("Node %d takes over. Is our data still there? balance = %s", second, get(ctx, cl, "balance"))
	check(c.Start(first))
	say("Node %d is switched back on, and catches up by itself.", first)

	title("4. Split brain: the network is cut in two")
	time.Sleep(500 * time.Millisecond)
	second = waitLeader(c)
	var rest []int
	for _, id := range c.IDs {
		if id != second {
			rest = append(rest, id)
		}
	}
	small, big := []int{second, rest[0]}, rest[1:]
	c.Partition(small, big)
	say("Nodes %v can no longer hear nodes %v. Node %d still thinks it is the leader.", small, big, second)
	say("We ask node %d directly to set balance = 999...", second)
	r := c.Node(second).Execute(ctx, kv.Request{Op: kv.Put, Key: "balance", Value: "999", ClientID: "demo", Seq: 1})
	say("   it refuses (%v): it cannot get 3 of 5 nodes to agree.", r.Status)
	third := waitLeader(c, big...)
	check(cl.Put(ctx, "balance", "150"))
	say("The bigger side elected node %d, which accepted balance = 150.", third)
	c.Heal()
	time.Sleep(time.Second)
	say("The network is repaired. Node %d's own copy now says balance = %s. The 999 is gone.", second, c.Node(second).Dump()["balance"])

	title("5. The same request arrives twice")
	req := kv.Request{Op: kv.Append, Key: "receipt", Value: "[paid $10]", ClientID: "alice", Seq: 1}
	for range 2 {
		for c.Node(waitLeader(c)).Execute(ctx, req).Status != kv.OK {
			time.Sleep(50 * time.Millisecond)
		}
	}
	say("Alice's app never saw the first \"ok\", so it sent her payment again.")
	say("The receipt shows: %s. She was charged once.", get(ctx, cl, "receipt"))

	title("6. Keeping the diary short")
	for i := range 200 {
		check(cl.Put(ctx, "counter", fmt.Sprint(i+1)))
	}
	s := c.Node(waitLeader(c)).Raft().Status()
	say("After 200 more writes the log has reached entry %d, but only %d entries are kept.", s.LastIndex, s.LastIndex-s.SnapshotIndex)
	say("Everything older was replaced by a snapshot: a photo of the current data.")
	fmt.Println()
}

func waitLeader(c *cluster.Cluster, among ...int) int {
	id := c.WaitLeader(among...)
	if id == 0 {
		log.Fatal("no leader was elected")
	}
	return id
}

func get(ctx context.Context, cl *kv.Client, key string) string {
	v, _, err := cl.Get(ctx, key)
	check(err)
	return v
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func title(s string)         { fmt.Printf("\n%s\n", s) }
func say(f string, a ...any) { fmt.Printf("   "+f+"\n", a...) }
