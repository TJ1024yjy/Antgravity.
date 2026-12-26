package raft

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type testCluster struct {
	net        *Network
	n          int
	servers    []*KVServer
	persisters []*Persister
	connected  []bool
	endNames   [][]string
}

func newTestCluster(t *testing.T, n int, maxraftstate int) *testCluster {
	t.Helper()
	tc := &testCluster{
		net:        MakeNetwork(),
		n:          n,
		servers:    make([]*KVServer, n),
		persisters: make([]*Persister, n),
		connected:  make([]bool, n),
		endNames:   make([][]string, n),
	}
	for i := 0; i < n; i++ {
		tc.persisters[i] = MakePersister()
		tc.endNames[i] = make([]string, n)
		tc.startServer(i, maxraftstate)
		tc.connected[i] = true
	}
	return tc
}

func (tc *testCluster) startServer(i int, maxraftstate int) {
	ends := make([]*ClientEnd, tc.n)
	for j := 0; j < tc.n; j++ {
		en := fmt.Sprintf("kv-%d-%d-%d", i, j, time.Now().UnixNano())
		tc.endNames[i][j] = en
		ends[j] = tc.net.MakeEnd(en)
		tc.net.Connect(en, j)
		tc.net.Enable(en, true)
	}
	kv := StartKVServer(ends, i, tc.persisters[i], maxraftstate)
	tc.servers[i] = kv
	srv := MakeServer()
	srv.AddService(MakeService(kv.Raft()))
	srv.AddService(MakeService(kv))
	tc.net.AddServer(i, srv)
}

func (tc *testCluster) disconnect(i int) {
	tc.connected[i] = false
	for j := 0; j < tc.n; j++ {
		if tc.endNames[i][j] != "" {
			tc.net.Enable(tc.endNames[i][j], false)
		}
		if tc.endNames[j][i] != "" {
			tc.net.Enable(tc.endNames[j][i], false)
		}
	}
}

func (tc *testCluster) connect(i int) {
	tc.connected[i] = true
	for j := 0; j < tc.n; j++ {
		if tc.connected[j] {
			tc.net.Enable(tc.endNames[i][j], true)
			tc.net.Enable(tc.endNames[j][i], true)
		}
	}
}

func (tc *testCluster) crashRestart(i int, maxraftstate int) {
	tc.disconnect(i)
	tc.net.DeleteServer(i)
	tc.servers[i].Kill()
	tc.persisters[i] = tc.persisters[i].Copy()
	tc.startServer(i, maxraftstate)
	tc.connect(i)
}

func (tc *testCluster) makeClerk() *Clerk {
	ends := make([]*ClientEnd, tc.n)
	for i := 0; i < tc.n; i++ {
		en := fmt.Sprintf("ck-%d-%d", i, time.Now().UnixNano())
		ends[i] = tc.net.MakeEnd(en)
		tc.net.Connect(en, i)
		tc.net.Enable(en, true)
	}
	return MakeClerk(ends)
}

func (tc *testCluster) findLeader(t *testing.T) int {
	t.Helper()
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		termLeaders := make(map[int][]int)
		for i := 0; i < tc.n; i++ {
			if !tc.connected[i] {
				continue
			}
			term, isLeader := tc.servers[i].Raft().GetState()
			if isLeader {
				termLeaders[term] = append(termLeaders[term], i)
			}
		}
		for term, ls := range termLeaders {
			if len(ls) > 1 {
				t.Fatalf("multiple leaders in term %d: %v", term, ls)
			}
			return ls[0]
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("no leader elected")
	return -1
}

func (tc *testCluster) cleanup() {
	for i := 0; i < tc.n; i++ {
		if tc.servers[i] != nil {
			tc.servers[i].Kill()
		}
	}
	tc.net.Cleanup()
}

func TestRaftElectionPartitionAndRestart(t *testing.T) {
	tc := newTestCluster(t, 5, -1)
	defer tc.cleanup()

	l1 := tc.findLeader(t)
	ck := tc.makeClerk()
	ck.Put("k", "init")
	if got := ck.Get("k"); got != "init" {
		t.Fatalf("Get(k) = %q, want init", got)
	}

	// Disconnect old leader + 1 follower (minority = 2, majority = 3)
	other := (l1 + 1) % 5
	tc.disconnect(l1)
	tc.disconnect(other)

	// New leader must be elected among majority
	l2 := tc.findLeader(t)
	if l2 == l1 || l2 == other {
		t.Fatalf("unexpected leader in minority: %d", l2)
	}

	// Old leader in minority must NOT serve stale linearizable Get
	staleDone := make(chan bool, 1)
	go func() {
		var rep KVGetReply
		tc.servers[l1].Get(&KVGetArgs{Key: "k", ClientId: 999, SeqNum: 1}, &rep)
		staleDone <- rep.WrongLeader
	}()
	// Majority write succeeds
	ck.Put("k", "majority-val")

	// Crash and restart old leader + reconnect
	tc.crashRestart(l1, -1)
	tc.connect(other)

	select {
	case wrong := <-staleDone:
		if !wrong {
			t.Fatalf("partitioned old leader served stale read!")
		}
	case <-time.After(3 * time.Second):
		// OK if timed out / still waiting
	}

	if got := ck.Get("k"); got != "majority-val" {
		t.Fatalf("Get(k) after heal = %q, want majority-val", got)
	}
}

func TestRaftUnreliableChaosAndDedup(t *testing.T) {
	tc := newTestCluster(t, 5, 500)
	defer tc.cleanup()
	tc.net.Reliable(false)
	tc.net.LongReordering(true)
	tc.net.LongDelays(false)

	var wg sync.WaitGroup
	const numClients = 4
	const opsPerClient = 10
	for c := 0; c < numClients; c++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ck := tc.makeClerk()
			key := fmt.Sprintf("c%d", id)
			var want strings.Builder
			for i := 0; i < opsPerClient; i++ {
				tok := fmt.Sprintf("(%d:%d)", id, i)
				ck.Append(key, tok)
				want.WriteString(tok)
			}
			got := ck.Get(key)
			if got != want.String() {
				t.Errorf("client %d: got %q, want %q", id, got, want.String())
			}
		}(c)
	}
	wg.Wait()

	// Verify snapshots kept raft state size bounded
	for i := 0; i < tc.n; i++ {
		sz := tc.persisters[i].RaftStateSize()
		if sz > 5000 {
			t.Errorf("server %d RaftStateSize too large: %d", i, sz)
		}
	}
}

func TestRaftSnapshotInstallCatchup(t *testing.T) {
	tc := newTestCluster(t, 3, 200)
	defer tc.cleanup()

	l := tc.findLeader(t)
	lag := (l + 1) % 3
	tc.disconnect(lag)

	ck := tc.makeClerk()
	for i := 0; i < 40; i++ {
		ck.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("val-%d", i))
	}
	// Ensure snapshots happened on connected servers
	time.Sleep(150 * time.Millisecond)

	// Reconnect lagging follower; it must catch up via InstallSnapshot
	tc.connect(lag)
	time.Sleep(400 * time.Millisecond)

	// Crash the other two briefly and verify lag has full state after election
	for i := 0; i < 3; i++ {
		if i != lag {
			tc.crashRestart(i, 200)
		}
	}
	time.Sleep(300 * time.Millisecond)
	if got := ck.Get("k39"); got != "val-39" {
		t.Fatalf("after snapshot catchup + restarts Get(k39) = %q, want val-39", got)
	}
}
