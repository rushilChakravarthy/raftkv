// Command kvserver runs one node of the cluster.
package main

import (
	"flag"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"

	"raftkv/kv"
	"raftkv/raft"
	"raftkv/rpcnet"
)

func main() {
	id := flag.Int("id", 0, "this node's ID; must appear in -cluster")
	cluster := flag.String("cluster", "1=127.0.0.1:9001,2=127.0.0.1:9002,3=127.0.0.1:9003", "every node, as ID=host:port, comma separated")
	data := flag.String("data", "data", "directory for saved state; each node uses its own subdirectory")
	every := flag.Uint64("snapshot-every", 1000, "take a snapshot after this many log entries")
	flag.Parse()
	log.SetFlags(log.Ltime | log.Lmicroseconds)

	addrs, ids, err := rpcnet.ParseCluster(*cluster)
	if err != nil {
		log.Fatal(err)
	}
	addr, ok := addrs[*id]
	if !ok {
		log.Fatalf("-id %d is not in -cluster; choose one of %v", *id, ids)
	}
	// Listen first: if another copy of this node is running we stop here,
	// before touching its files.
	l, err := net.Listen("tcp", addr)
	if err != nil {
		log.Fatal(err)
	}
	storage, err := raft.NewFileStorage(filepath.Join(*data, "node"+strconv.Itoa(*id)))
	if err != nil {
		log.Fatal(err)
	}
	peers := rpcnet.NewPeers(addrs)
	srv, err := kv.NewServer(raft.Config{
		ID: *id, Nodes: ids, Transport: peers, Storage: storage, Logf: log.Printf,
	}, *every)
	if err != nil {
		log.Fatal(err)
	}
	ln, err := rpcnet.Serve(l, srv)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("node %d: listening on %s", *id, addr)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)
	<-stop
	log.Printf("node %d: shutting down", *id)
	ln.Close()
	srv.Stop()
	peers.Close()
}
