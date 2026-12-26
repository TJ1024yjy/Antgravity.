package raft

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type kvCluster struct {
	t          *testing.T
	net        *Network
	n          int
	persisters []*Persister
	servers    []*KVServer
	endNames   [][]string
	mu         sync.Mutex
}

func newKVCluster(t *testing.T, n int, maxraftstate int) *kvCluster {
	c := &kvCluster{
		t:          t,
		net:        MakeNetwork(),
		n:          n,
		persisters: make([]*Persister, n),
		servers:    make([]*KVServer, n),
		endNames:   make([][]string, n),
	}
	for i := 0; i < n; i++ {
		c.persisters[i] = MakePersister()
		c.startNode(i, maxraftstate)
	}
	return c
}

func (c *kvCluster) startNode(i int, maxraftstate int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	ends := make([]*ClientEnd, c.n)
	names := make([]string, c.n)
	for j := 0; j < c.n; j++ {
		en := fmt.Sprintf("srv-%d-to-%d-%d", i, j, time.Now().UnixNano())
		names[j] = en
		ends[j] = c.net.MakeEnd(en)
		c.net.Connect(en, j)
		c.net.Enable(en, true)
	}
	c.endNames[i] = names
	kv := StartKVServer(ends, i, c.persisters[i], maxraftstate)
	c.servers[i] = kv

	srv := MakeServer()
	srv.AddService(MakeService(kv.Raft()))
	srv.AddService(MakeService(kv))
	c.net.AddServer(i, srv)
}

func (c *kvCluster) crashNode(i int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.net.DeleteServer(i)
	for _, en := range c.endNames[i] {
		c.net.Enable(en, false)
	}
	if c.servers[i] != nil {
		c.servers[i].Kill()
		c.servers[i] = nil
	}
}

func (c *kvCluster) setConnected(node int, connected bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := 0; i < c.n; i++ {
		if len(c.endNames[node]) > i {
			c.net.Enable(c.endNames[node][i], connected)
		}
		if len(c.endNames[i]) > node {
			c.net.Enable(c.endNames[i][node], connected)
		}
	}
}

func (c *kvCluster) setPartition(groupA []int, groupB []int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	inA := make(map[int]bool)
	for _, a := range groupA {
		inA[a] = true
	}
	inB := make(map[int]bool)
	for _, b := range groupB {
		inB[b] = true
	}
	for i := 0; i < c.n; i++ {
		for j := 0; j < c.n; j++ {
			allow := (inA[i] && inA[j]) || (inB[i] && inB[j])
			c.net.Enable(c.endNames[i][j], allow)
		}
	}
}

func (c *kvCluster) healAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := 0; i < c.n; i++ {
		if c.servers[i] == nil {
			continue
		}
		for j := 0; j < c.n; j++ {
			if c.servers[j] != nil {
				c.net.Enable(c.endNames[i][j], true)
			}
		}
	}
}

func (c *kvCluster) makeClerk(tag string) *Clerk {
	ends := make([]*ClientEnd, c.n)
	for i := 0; i < c.n; i++ {
		en := fmt.Sprintf("clerk-%s-%d-%d", tag, i, time.Now().UnixNano())
		ends[i] = c.net.MakeEnd(en)
		c.net.Connect(en, i)
		c.net.Enable(en, true)
	}
	return MakeClerk(ends)
}

func (c *kvCluster) waitOneLeader() int {
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		leadersByTerm := make(map[int][]int)
		c.mu.Lock()
		for i, s := range c.servers {
			if s == nil {
				continue
			}
			term, isL := s.Raft().GetState()
			if isL {
				leadersByTerm[term] = append(leadersByTerm[term], i)
			}
		}
		c.mu.Unlock()

		bestTerm := -1
		for term, ls := range leadersByTerm {
			if len(ls) > 1 {
				c.t.Fatalf("multiple leaders in same term %d: %v", term, ls)
			}
			if term > bestTerm {
				bestTerm = term
			}
		}
		if bestTerm != -1 {
			return leadersByTerm[bestTerm][0]
		}
		time.Sleep(35 * time.Millisecond)
	}
	c.t.Fatalf("timed out waiting for single leader")
	return -1
}

func (c *kvCluster) shutdown() {
	c.mu.Lock()
	for _, s := range c.servers {
		if s != nil {
			s.Kill()
		}
	}
	c.mu.Unlock()
	c.net.Cleanup()
}

func TestElectionPartitionsAndStaleLeaderLinearizability(t *testing.T) {
	c := newKVCluster(t, 5, -1)
	defer c.shutdown()

	l1 := c.waitOneLeader()
	ck := c.makeClerk("p1")
	ck.Put("k", "v1")
	if got := ck.Get("k"); got != "v1" {
		t.Fatalf("got %q, want v1", got)
	}

	// Isolate old leader l1 + one peer (minority of 2) vs majority of 3
	other := (l1 + 1) % 5
	minority := []int{l1, other}
	var majority []int
	for i := 0; i < 5; i++ {
		if i != l1 && i != other {
			majority = append(majority, i)
		}
	}
	c.setPartition(minority, majority)

	// Majority must elect new leader and serve linearizable writes & reads
	ck.Put("k", "v2")
	ck.Append("k", "+v3")
	if got := ck.Get("k"); got != "v2+v3" {
		t.Fatalf("majority Get = %q, want v2+v3", got)
	}

	// Old deposed leader l1 MUST NOT serve stale local reads when contacted directly!
	staleEndName := "direct-stale-check"
	staleEnd := c.net.MakeEnd(staleEndName)
	c.net.Connect(staleEndName, l1)
	c.net.Enable(staleEndName, true)
	var staleReply KVGetReply
	ok := staleEnd.Call("KVServer.Get", &KVGetArgs{Key: "k", ClientId: 99999, Seq: 1}, &staleReply)
	if ok && !staleReply.WrongLeader {
		t.Fatalf("isolated minority old leader returned non-linearizable stale read: %q", staleReply.Value)
	}

	// Heal partition and verify convergence
	c.healAll()
	_ = c.waitOneLeader()
	if got := ck.Get("k"); got != "v2+v3" {
		t.Fatalf("after heal Get = %q, want v2+v3", got)
	}
}

func TestUnreliableReorderingDedupCrashesAndSnapshots(t *testing.T) {
	const maxState = 900
	c := newKVCluster(t, 5, maxState)
	defer c.shutdown()

	c.net.Reliable(false)
	c.net.LongReordering(true)

	_ = c.waitOneLeader()

	// Isolate follower 4 so it falls far behind snapshot boundary, then must recover via InstallSnapshot!
	c.setConnected(4, false)

	const numClients = 4
	const opsPerClient = 25
	var wg sync.WaitGroup
	for cid := 0; cid < numClients; cid++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ck := c.makeClerk(fmt.Sprintf("c%d", id))
			key := fmt.Sprintf("key-%d", id)
			ck.Put(key, "")
			for step := 0; step < opsPerClient; step++ {
				token := fmt.Sprintf("[%d]", step)
				ck.Append(key, token)
			}
		}(cid)
	}

	// Mid-workload crash & restart node 0 to verify Persister + Snapshot recovery
	time.Sleep(350 * time.Millisecond)
	c.crashNode(0)
	time.Sleep(200 * time.Millisecond)
	c.startNode(0, maxState)

	wg.Wait()

	// Reconnect lagging node 4 -> leader sends InstallSnapshot + remaining entries
	c.net.Reliable(true)
	c.net.LongReordering(false)
	c.healAll()

	verifyCk := c.makeClerk("verifier")
	for cid := 0; cid < numClients; cid++ {
		key := fmt.Sprintf("key-%d", cid)
		var want strings.Builder
		for step := 0; step < opsPerClient; step++ {
			want.WriteString(fmt.Sprintf("[%d]", step))
		}
		got := verifyCk.Get(key)
		if got != want.String() {
			t.Fatalf("client %d at-most-once / linearizability violated:\ngot:  %s\nwant: %s", cid, got, want.String())
		}
	}

	// Verify RaftStateSize was compacted well under uncontrolled growth and node 4 caught up
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		s4 := c.servers[4]
		c.mu.Unlock()
		if s4 != nil && c.persisters[4].SnapshotSize() > 0 {
			break
		}
		time.Sleep(40 * time.Millisecond)
	}
	if c.persisters[4].SnapshotSize() == 0 {
		t.Fatalf("expected lagging follower 4 to receive InstallSnapshot")
	}
	for i := 0; i < 5; i++ {
		if sz := c.persisters[i].RaftStateSize(); sz > maxState*4 {
			t.Fatalf("node %d RaftStateSize=%d was not compacted properly (maxraftstate=%d)", i, sz, maxState)
		}
	}
}
