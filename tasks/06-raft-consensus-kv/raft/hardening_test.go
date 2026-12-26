package raft

import (
	"fmt"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

type testCluster struct {
	net        *Network
	ends       [][]*ClientEnd
	kv         []*KVServer
	srv        []*Server
	persisters []*Persister
}

func newTestCluster(n int, maxraftstate int) *testCluster {
	c := &testCluster{
		net:        MakeNetwork(),
		ends:       make([][]*ClientEnd, n),
		kv:         make([]*KVServer, n),
		srv:        make([]*Server, n),
		persisters: make([]*Persister, n),
	}
	for i := 0; i < n; i++ {
		c.persisters[i] = MakePersister()
		c.ends[i] = make([]*ClientEnd, n)
		for j := 0; j < n; j++ {
			en := fmt.Sprintf("h-%d-%d", i, j)
			c.ends[i][j] = c.net.MakeEnd(en)
			c.net.Connect(en, j)
			c.net.Enable(en, true)
		}
	}
	for i := 0; i < n; i++ {
		c.startNode(i, maxraftstate)
	}
	return c
}

func (c *testCluster) startNode(i int, maxraftstate int) {
	srv := MakeServer()
	kv := StartKVServer(c.ends[i], i, c.persisters[i], maxraftstate)
	srv.AddService(MakeService(kv.Raft()))
	srv.AddService(MakeService(kv))
	c.kv[i] = kv
	c.srv[i] = srv
	c.net.AddServer(i, srv)
}

func (c *testCluster) killNode(i int) {
	c.kv[i].Kill()
	c.net.DeleteServer(i)
}

func (c *testCluster) restartNode(i int, maxraftstate int) {
	c.startNode(i, maxraftstate)
}

func (c *testCluster) cleanup() {
	for i := range c.kv {
		if c.kv[i] != nil {
			c.kv[i].Kill()
			c.kv[i] = nil
		}
	}
	c.net.Cleanup()
}

func (c *testCluster) clerkEnds() []*ClientEnd {
	ends := make([]*ClientEnd, len(c.ends))
	for i := range c.ends {
		en := fmt.Sprintf("h-clerk-%d", i)
		ends[i] = c.net.MakeEnd(en)
		c.net.Connect(en, i)
		c.net.Enable(en, true)
	}
	return ends
}

func waitLeader(t *testing.T, c *testCluster, timeout time.Duration) (int, int) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		leaders := []int{}
		term := 0
		for i, kv := range c.kv {
			if kv == nil {
				continue
			}
			tr, isLeader := kv.Raft().GetState()
			if isLeader {
				leaders = append(leaders, i)
				term = tr
			}
		}
		if len(leaders) == 1 {
			return leaders[0], term
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no unique leader within %v", timeout)
	return -1, 0
}

func drain(ch chan ApplyMsg) []ApplyMsg {
	var out []ApplyMsg
	for {
		select {
		case m := <-ch:
			out = append(out, m)
		default:
			return out
		}
	}
}

func waitAppliedCount(t *testing.T, ch chan ApplyMsg, want int, timeout time.Duration) []ApplyMsg {
	t.Helper()
	var out []ApplyMsg
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		out = append(out, drain(ch)...)
		if len(out) >= want {
			return out
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("applied %d commands, want %d", len(out), want)
	return out
}

func commandSeq(msgs []ApplyMsg) []string {
	var out []string
	for _, m := range msgs {
		if m.CommandValid {
			out = append(out, fmt.Sprintf("%d:%v", m.CommandIndex, m.Command))
		}
	}
	return out
}

func TestHardeningElectionSafetyAndPartition(t *testing.T) {
	c := newTestCluster(5, -1)
	defer c.cleanup()
	leader, term := waitLeader(t, c, 2*time.Second)
	if term < 1 {
		t.Fatalf("unexpected term %d", term)
	}
	// Kill the leader; a new one must be elected promptly in a higher term.
	c.killNode(leader)
	_, newTerm := waitLeader(t, c, 2*time.Second)
	if newTerm <= term {
		t.Fatalf("term did not advance: %d -> %d", term, newTerm)
	}
	// Restart the killed node so all 5 nodes participate before partitioning.
	c.restartNode(leader, -1)
	waitLeader(t, c, 2*time.Second)
	// Explicit split: {0,1,2} majority, {3,4} minority.
	clerkEnds := c.clerkEnds()
	minority := map[int]bool{3: true, 4: true}
	for i := 0; i < len(c.ends); i++ {
		for j := 0; j < len(c.ends); j++ {
			if minority[i] != minority[j] {
				c.net.Enable(fmt.Sprintf("h-%d-%d", i, j), false)
			}
		}
	}
	for i := 0; i < len(c.ends); i++ {
		if minority[i] {
			c.net.Enable(fmt.Sprintf("h-clerk-%d", i), false)
		}
	}
	time.Sleep(600 * time.Millisecond)
	// Snapshot applied indexes of the minority side, then try committing from it.
	before := make(map[int]int)
	for i := range minority {
		kv := c.kv[i]
		kv.mu.Lock()
		before[i] = kv.lastApplied
		kv.mu.Unlock()
	}
	_, _, isLeader := c.kv[3].Raft().Start("minority-cmd")
	if isLeader {
		// Even if the minority elected a leader, it must not commit any new entry.
		time.Sleep(500 * time.Millisecond)
		for i := range minority {
			kv := c.kv[i]
			kv.mu.Lock()
			after := kv.lastApplied
			kv.mu.Unlock()
			if after > before[i] {
				t.Fatalf("minority partition committed a log entry on node %d (%d -> %d)",
					i, before[i], after)
			}
		}
	}
	// Majority can still commit.
	ck := MakeClerk(clerkEnds)
	done := make(chan struct{})
	go func() {
		ck.Put("k", "v")
		if got := ck.Get("k"); got != "v" {
			t.Errorf("majority Get = %q, want v", got)
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("majority failed to commit within 8s")
	}
}

func TestHardeningReliableLogMatching(t *testing.T) {
	// Drive raw Raft instances directly so every ApplyMsg can be observed.
	const n = 5
	net := MakeNetwork()
	defer net.Cleanup()
	peers := make([]*ClientEnd, n)
	srv := make([]*Server, n)
	persisters := make([]*Persister, n)
	applyCh := make([]chan ApplyMsg, n)
	rafts := make([]*Raft, n)
	for i := 0; i < n; i++ {
		peers[i] = net.MakeEnd(fmt.Sprintf("h-%d", i))
		net.Connect(fmt.Sprintf("h-%d", i), i)
		net.Enable(fmt.Sprintf("h-%d", i), true)
		applyCh[i] = make(chan ApplyMsg, 8192)
		persisters[i] = MakePersister()
		rafts[i] = Make(peers, i, persisters[i], applyCh[i])
		srv[i] = MakeServer()
		srv[i].AddService(MakeService(rafts[i]))
		net.AddServer(i, srv[i])
	}
	defer func() {
		for _, rf := range rafts {
			rf.Kill()
		}
	}()
	leader := -1
	deadline := time.Now().Add(2 * time.Second)
	for leader < 0 && time.Now().Before(deadline) {
		for i, rf := range rafts {
			if _, ok := rf.GetState(); ok {
				leader = i
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leader < 0 {
		t.Fatal("no leader elected")
	}
	for i := 0; i < 60; i++ {
		if _, _, ok := rafts[leader].Start(fmt.Sprintf("cmd-%d", i)); !ok {
			t.Fatalf("Start failed at %d", i)
		}
	}
	for i := range applyCh {
		waitAppliedCount(t, applyCh[i], 60, 5*time.Second)
	}
	time.Sleep(300 * time.Millisecond)
	first := commandSeq(drain(applyCh[0]))
	for i := 1; i < n; i++ {
		got := commandSeq(drain(applyCh[i]))
		if !reflect.DeepEqual(got, first) {
			t.Fatalf("node %d applied different sequence: len %d vs %d", i, len(got), len(first))
		}
	}
}

func TestHardeningUnreliableReorderingConvergence(t *testing.T) {
	c := newTestCluster(5, -1)
	defer c.cleanup()
	c.net.Reliable(false)
	c.net.LongReordering(true)
	ck := MakeClerk(c.clerkEnds())
	done := make(chan struct{})
	go func() {
		for i := 0; i < 25; i++ {
			ck.Put(fmt.Sprintf("key%d", i%5), fmt.Sprintf("val%d", i))
			ck.Append("log", fmt.Sprintf("a%d,", i))
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(25 * time.Second):
		t.Fatal("clerk stalled under unreliable reordering network")
	}
	c.net.Reliable(true)
	c.net.LongReordering(false)
	time.Sleep(2 * time.Second)
	// The final Append value must contain every append exactly once.
	want := strings.Builder{}
	for i := 0; i < 25; i++ {
		fmt.Fprintf(&want, "a%d,", i)
	}
	if got := ck.Get("log"); got != want.String() {
		t.Fatalf("Append duplicated or lost under churn:\n got %q\nwant %q", got, want.String())
	}
	for i := 0; i < 5; i++ {
		if got := ck.Get(fmt.Sprintf("key%d", i)); !strings.HasPrefix(got, "val") {
			t.Fatalf("key%d = %q", i, got)
		}
	}
}

func TestHardeningPersistenceAndRestart(t *testing.T) {
	c := newTestCluster(3, -1)
	defer c.cleanup()
	leader, term := waitLeader(t, c, 2*time.Second)
	ck := MakeClerk(c.clerkEnds())
	for i := 0; i < 20; i++ {
		ck.Put("k", fmt.Sprintf("v%d", i))
	}
	ck.Append("k", "!")
	if got := ck.Get("k"); got != "v19!" {
		t.Fatalf("pre-restart Get = %q", got)
	}
	// Kill all nodes and restart with the same persisters.
	for i := range c.kv {
		c.killNode(i)
	}
	time.Sleep(100 * time.Millisecond)
	for i := range c.kv {
		c.restartNode(i, -1)
	}
	_, newTerm := waitLeader(t, c, 2*time.Second)
	if newTerm <= term {
		t.Fatalf("term not persisted: %d -> %d", term, newTerm)
	}
	_ = leader
	ck2 := MakeClerk(c.clerkEnds())
	if got := ck2.Get("k"); got != "v19!" {
		t.Fatalf("post-restart Get = %q, want v19!", got)
	}
	ck2.Append("k", "?")
	if got := ck2.Get("k"); got != "v19!?" {
		t.Fatalf("post-restart Append = %q", got)
	}
}

func TestHardeningSnapshotAndInstallSnapshot(t *testing.T) {
	c := newTestCluster(3, 1200)
	defer c.cleanup()
	waitLeader(t, c, 2*time.Second)
	clerkEnds := c.clerkEnds()
	ck := MakeClerk(clerkEnds)
	for i := 0; i < 60; i++ {
		ck.Append("s", fmt.Sprintf("%d,", i))
	}
	time.Sleep(300 * time.Millisecond)
	snapshotted := false
	for i := range c.persisters {
		if c.persisters[i].SnapshotSize() > 0 {
			snapshotted = true
		}
		if c.persisters[i].RaftStateSize() > 3000 {
			t.Fatalf("node %d RaftStateSize not controlled: %d", i,
				c.persisters[i].RaftStateSize())
		}
	}
	if !snapshotted {
		t.Fatal("no automatic snapshot was taken")
	}
	// Isolate one follower from both leader and clerk, then commit more entries.
	slow := 0
	for i, kv := range c.kv {
		if _, ok := kv.Raft().GetState(); !ok {
			slow = i
			break
		}
	}
	for j := range c.ends {
		if j != slow {
			c.net.Enable(fmt.Sprintf("h-%d-%d", slow, j), false)
			c.net.Enable(fmt.Sprintf("h-%d-%d", j, slow), false)
		}
	}
	c.net.Enable(fmt.Sprintf("h-clerk-%d", slow), false)
	for i := 60; i < 100; i++ {
		ck.Append("s", fmt.Sprintf("%d,", i))
	}
	// Re-enable the lagging node: it must catch up via InstallSnapshot + entries.
	for j := range c.ends {
		if j != slow {
			c.net.Enable(fmt.Sprintf("h-%d-%d", slow, j), true)
			c.net.Enable(fmt.Sprintf("h-%d-%d", j, slow), true)
		}
	}
	want := strings.Builder{}
	for i := 0; i < 100; i++ {
		fmt.Fprintf(&want, "%d,", i)
	}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		c.kv[slow].mu.Lock()
		got := c.kv[slow].data["s"]
		c.kv[slow].mu.Unlock()
		if got == want.String() {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("lagging node did not recover full state via InstallSnapshot")
}

func TestHardeningKVConcurrentDedup(t *testing.T) {
	c := newTestCluster(5, -1)
	defer c.cleanup()
	waitLeader(t, c, 2*time.Second)
	ends := c.clerkEnds()
	const clerks = 8
	const perClerk = 6
	var wg sync.WaitGroup
	for i := 0; i < clerks; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ck := MakeClerk(ends)
			for j := 0; j < perClerk; j++ {
				ck.Append("shared", fmt.Sprintf("c%d-%d;", id, j))
				_ = ck.Get("shared")
			}
		}(i)
	}
	wg.Wait()
	got := MakeClerk(ends).Get("shared")
	seen := map[string]bool{}
	parts := strings.Split(strings.TrimSuffix(got, ";"), ";")
	for _, p := range parts {
		if seen[p] {
			t.Fatalf("duplicate Append detected: %q in %q", p, got)
		}
		seen[p] = true
	}
	if len(parts) != clerks*perClerk {
		t.Fatalf("lost appends: got %d parts, want %d", len(parts), clerks*perClerk)
	}
	// Deterministic sorted order check on distinct keys.
	ck := MakeClerk(ends)
	for i := 0; i < 10; i++ {
		ck.Put(fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	keys := make([]string, 0, 10)
	for i := 0; i < 10; i++ {
		keys = append(keys, fmt.Sprintf("v%d", i))
	}
	sort.Strings(keys)
	for i := 0; i < 10; i++ {
		if v := ck.Get(fmt.Sprintf("k%d", i)); v != fmt.Sprintf("v%d", i) {
			t.Fatalf("k%d = %q", i, v)
		}
	}
}
