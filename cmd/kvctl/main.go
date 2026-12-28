// Command kvctl reads and writes keys in a running cluster.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"raftkv/kv"
	"raftkv/rpcnet"
)

const usage = `usage: kvctl [flags] <command>

  put KEY VALUE         store a value
  get KEY               read a value
  append KEY VALUE      add to the end of a value
  delete KEY            remove a key
  cas KEY OLD NEW       store NEW only if the key currently holds OLD
  status                show what each node thinks is going on

flags:
`

func main() {
	cluster := flag.String("cluster", "1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003", "every node, as ID=host:port, comma separated")
	timeout := flag.Duration("timeout", 5*time.Second, "how long to keep trying")
	flag.Usage = func() {
		fmt.Fprint(os.Stderr, usage)
		flag.PrintDefaults()
	}
	flag.Parse()

	addrs, ids, err := rpcnet.ParseCluster(*cluster)
	if err != nil {
		fail(err)
	}
	peers := rpcnet.NewPeers(addrs)
	defer peers.Close()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	c := kv.NewClient(peers, ids)

	args := flag.Args()
	is := func(name string, params int) bool {
		return len(args) == params+1 && args[0] == name
	}
	switch {
	case is("put", 2):
		err = c.Put(ctx, args[1], args[2])
	case is("append", 2):
		err = c.Append(ctx, args[1], args[2])
	case is("delete", 1):
		err = c.Delete(ctx, args[1])
	case is("get", 1):
		var v string
		var found bool
		if v, found, err = c.Get(ctx, args[1]); err == nil {
			if !found {
				fail(fmt.Errorf("no such key: %s", args[1]))
			}
			fmt.Println(v)
			return
		}
	case is("cas", 3):
		var swapped bool
		if swapped, err = c.CompareAndSwap(ctx, args[1], args[2], args[3]); err == nil && !swapped {
			fail(fmt.Errorf("not changed: %s does not hold %q", args[1], args[2]))
		}
	case is("status", 0):
		for _, id := range ids {
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			s, err := peers.Status(ctx, id)
			cancel()
			if err != nil {
				fmt.Printf("node %d  unreachable\n", id)
				continue
			}
			fmt.Printf("node %d  %-9s  term %d  committed %d  last entry %d  snapshot up to %d\n",
				id, s.Role, s.Term, s.CommitIndex, s.LastIndex, s.SnapshotIndex)
		}
		return
	default:
		flag.Usage()
		os.Exit(2)
	}
	if err != nil {
		fail(err)
	}
	fmt.Println("ok")
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "kvctl:", err)
	os.Exit(1)
}
