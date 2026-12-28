package rpcnet

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"raftkv/kv"
	"raftkv/raft"
)

// A real cluster: TCP between nodes, files on disk, a real clock.
func TestOverTCPWithFiles(t *testing.T) {
	dir := t.TempDir()
	addrs := map[int]string{}
	listeners := map[int]net.Listener{}
	ids := []int{1, 2, 3}
	for _, id := range ids {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id], addrs[id] = l, l.Addr().String()
	}
	stops := map[int]func(){}
	start := func(id int) {
		t.Helper()
		l := listeners[id]
		if l == nil {
			var err error
			if l, err = net.Listen("tcp", addrs[id]); err != nil {
				t.Fatal(err)
			}
		}
		st, err := raft.NewFileStorage(fmt.Sprintf("%s/%d", dir, id))
		if err != nil {
			t.Fatal(err)
		}
		peers := NewPeers(addrs)
		s, err := kv.NewServer(raft.Config{ID: id, Nodes: ids, Transport: peers, Storage: st}, 10)
		if err != nil {
			t.Fatal(err)
		}
		ln, err := Serve(l, s)
		if err != nil {
			t.Fatal(err)
		}
		stops[id] = func() { ln.Close(); s.Stop(); peers.Close(); listeners[id] = nil; delete(stops, id) }
	}
	for _, id := range ids {
		start(id)
	}
	defer func() {
		for _, stop := range stops {
			stop()
		}
	}()

	peers := NewPeers(addrs)
	defer peers.Close()
	cl := kv.NewClient(peers, ids)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	// Restart each node in turn while writing.
	want := ""
	for _, id := range ids {
		stops[id]()
		for i := range 8 {
			v := fmt.Sprint(id, i, ";")
			if err := cl.Append(ctx, "k", v); err != nil {
				t.Fatal(err)
			}
			want += v
		}
		start(id)
	}
	if got, _, err := cl.Get(ctx, "k"); err != nil || got != want {
		t.Fatalf("got %q, %v\nwant %q", got, err, want)
	}
}

func TestParseCluster(t *testing.T) {
	addrs, ids, err := ParseCluster("2=b:2, 1=a:1")
	if err != nil || len(ids) != 2 || ids[0] != 2 || addrs[1] != "a:1" {
		t.Errorf("got %v %v %v", addrs, ids, err)
	}
	for _, bad := range []string{"", "1", "x=a:1", "0=a:1", "1=", "1=a:1,1=b:2"} {
		if _, _, err := ParseCluster(bad); err == nil {
			t.Errorf("accepted %s", strings.TrimSpace(bad))
		}
	}
}
