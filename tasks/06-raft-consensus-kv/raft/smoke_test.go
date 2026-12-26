package raft

import (
	"fmt"
	"testing"
	"time"
)

func TestSmokeBasicLeaderAndKV(t *testing.T) {
	net := MakeNetwork()
	defer net.Cleanup()

	const n = 3
	servers := make([]*KVServer, n)
	for i := 0; i < n; i++ {
		ends := make([]*ClientEnd, n)
		for j := 0; j < n; j++ {
			endname := fmt.Sprintf("kv-%d-%d", i, j)
			ends[j] = net.MakeEnd(endname)
			net.Connect(endname, j)
			net.Enable(endname, true)
		}
		kv := StartKVServer(ends, i, MakePersister(), -1)
		servers[i] = kv
		srv := MakeServer()
		srv.AddService(MakeService(kv.Raft()))
		srv.AddService(MakeService(kv))
		net.AddServer(i, srv)
	}
	defer func() {
		for _, s := range servers {
			s.Kill()
		}
	}()

	// Wait briefly for a leader
	deadline := time.Now().Add(3 * time.Second)
	leaderFound := false
	for time.Now().Before(deadline) {
		for _, s := range servers {
			if _, isLeader := s.Raft().GetState(); isLeader {
				leaderFound = true
				break
			}
		}
		if leaderFound {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if !leaderFound {
		t.Fatalf("no leader elected")
	}

	ckEnds := make([]*ClientEnd, n)
	for i := 0; i < n; i++ {
		en := fmt.Sprintf("ck-%d", i)
		ckEnds[i] = net.MakeEnd(en)
		net.Connect(en, i)
		net.Enable(en, true)
	}
	ck := MakeClerk(ckEnds)
	ck.Put("hello", "world")
	ck.Append("hello", "!")
	if got := ck.Get("hello"); got != "world!" {
		t.Fatalf("Get(hello) = %q, want %q", got, "world!")
	}
}
