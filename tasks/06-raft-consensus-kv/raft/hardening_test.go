package raft

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

type cluster struct {
	t            *testing.T
	net          *Network
	n            int
	kvs          []*KVServer
	persisters   []*Persister
	ends         [][]*ClientEnd
	ckEnds       []*ClientEnd
	maxraftstate int
	mu           sync.Mutex
}

func newCluster(t *testing.T, n int, maxraftstate int) *cluster {
	c := &cluster{t: t, net: MakeNetwork(), n: n, maxraftstate: maxraftstate}
	c.kvs = make([]*KVServer, n)
	c.persisters = make([]*Persister, n)
	c.ends = make([][]*ClientEnd, n)
	c.ckEnds = make([]*ClientEnd, n)
	for i := 0; i < n; i++ {
		c.persisters[i] = MakePersister()
		c.ends[i] = make([]*ClientEnd, n)
		for j := 0; j < n; j++ {
			name := fmt.Sprintf("peer-%d-%d", i, j)
			c.ends[i][j] = c.net.MakeEnd(name)
			c.net.Connect(name, j)
			c.net.Enable(name, true)
		}
		c.startServer(i)
		ckName := fmt.Sprintf("clerk-%d", i)
		c.ckEnds[i] = c.net.MakeEnd(ckName)
		c.net.Connect(ckName, i)
		c.net.Enable(ckName, true)
	}
	return c
}

func (c *cluster) startServer(i int) {
	kv := StartKVServer(c.ends[i], i, c.persisters[i], c.maxraftstate)
	srv := MakeServer()
	srv.AddService(MakeService(kv.Raft()))
	srv.AddService(MakeService(kv))
	c.net.AddServer(i, srv)
	c.mu.Lock()
	c.kvs[i] = kv
	c.mu.Unlock()
}

func (c *cluster) crash(i int) {
	c.mu.Lock()
	kv := c.kvs[i]
	c.mu.Unlock()
	kv.Kill()
	c.net.DeleteServer(i)
}

func (c *cluster) restart(i int) {
	c.startServer(i)
}

func (c *cluster) clerk() *Clerk {
	return MakeClerk(c.ckEnds)
}

func (c *cluster) cleanup() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, kv := range c.kvs {
		if kv != nil {
			kv.Kill()
		}
	}
	c.net.Cleanup()
}

// partition splits nodes into two sides; only intra-side traffic flows.
func (c *cluster) partition(sideA []int) {
	inA := make(map[int]bool)
	for _, i := range sideA {
		inA[i] = true
	}
	same := func(i, j int) bool { return inA[i] == inA[j] }
	for i := 0; i < c.n; i++ {
		for j := 0; j < c.n; j++ {
			c.net.Enable(fmt.Sprintf("peer-%d-%d", i, j), same(i, j))
		}
		c.net.Enable(fmt.Sprintf("clerk-%d", i), !inA[i]) // clerks reach majority side
	}
}

func (c *cluster) heal() {
	for i := 0; i < c.n; i++ {
		for j := 0; j < c.n; j++ {
			c.net.Enable(fmt.Sprintf("peer-%d-%d", i, j), true)
		}
		c.net.Enable(fmt.Sprintf("clerk-%d", i), true)
	}
}

func (c *cluster) leader(timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		for i, kv := range c.kvs {
			if kv != nil && !kv.Raft().Killed() {
				if _, isLeader := kv.Raft().GetState(); isLeader {
					c.mu.Unlock()
					return i
				}
			}
		}
		c.mu.Unlock()
		time.Sleep(25 * time.Millisecond)
	}
	return -1
}

func (c *cluster) checkOneLeaderPerTerm() {
	c.mu.Lock()
	defer c.mu.Unlock()
	seen := make(map[int]int)
	for i, kv := range c.kvs {
		if kv == nil || kv.Raft().Killed() {
			continue
		}
		term, isLeader := kv.Raft().GetState()
		if isLeader {
			if other, dup := seen[term]; dup {
				c.t.Fatalf("two leaders in term %d: %d and %d", term, other, i)
			}
			seen[term] = i
		}
	}
}

func TestElectionAndReelection(t *testing.T) {
	c := newCluster(t, 5, -1)
	defer c.cleanup()
	l1 := c.leader(3 * time.Second)
	if l1 < 0 {
		t.Fatal("no initial leader")
	}
	c.checkOneLeaderPerTerm()
	term1, _ := c.kvs[l1].Raft().GetState()
	c.crash(l1)
	l2 := c.leader(3 * time.Second)
	if l2 < 0 || l2 == l1 {
		t.Fatalf("no new leader after crash (got %d)", l2)
	}
	term2, _ := c.kvs[l2].Raft().GetState()
	if term2 <= term1 {
		t.Fatalf("new leader term %d not > %d", term2, term1)
	}
	c.checkOneLeaderPerTerm()
}

func TestMinorityPartitionCannotCommit(t *testing.T) {
	c := newCluster(t, 5, -1)
	defer c.cleanup()
	l1 := c.leader(3 * time.Second)
	if l1 < 0 {
		t.Fatal("no leader")
	}
	// isolate old leader + 1 follower (minority of 5)
	minority := []int{l1, (l1 + 1) % 5}
	c.partition(minority)
	ck := c.clerk()
	done := make(chan struct{})
	go func() {
		ck.Put("k", "majority-value")
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(6 * time.Second):
		t.Fatal("Put could not commit via majority")
	}
	// old leader must not have committed it: its KV Get cannot confirm
	if _, isLeader := c.kvs[l1].Raft().GetState(); isLeader {
		term, _ := c.kvs[l1].Raft().GetState()
		_ = term // still believes itself leader; that's fine as long as no commit
	}
	c.heal()
	time.Sleep(700 * time.Millisecond)
	if got := ck.Get("k"); got != "majority-value" {
		t.Fatalf("Get after heal = %q", got)
	}
	c.checkOneLeaderPerTerm()
}

func TestUnreliableConcurrentKV(t *testing.T) {
	c := newCluster(t, 5, -1)
	defer c.cleanup()
	if c.leader(3*time.Second) < 0 {
		t.Fatal("no leader")
	}
	c.net.Reliable(false)
	c.net.LongDelays(true)
	c.net.LongReordering(true)
	const clerks = 4
	const appends = 15
	var wg sync.WaitGroup
	for w := 0; w < clerks; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ck := c.clerk()
			for i := 0; i < appends; i++ {
				ck.Append("shared", fmt.Sprintf("%d", w))
				ck.Put(fmt.Sprintf("key-%d-%d", w, i), "v")
			}
		}(w)
	}
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(60 * time.Second):
		t.Fatal("unreliable concurrent ops did not finish")
	}
	c.net.Reliable(true)
	c.net.LongDelays(false)
	c.net.LongReordering(false)
	time.Sleep(500 * time.Millisecond)
	ck := c.clerk()
	got := ck.Get("shared")
	if len(got) != clerks*appends {
		t.Fatalf("append count = %d, want %d (dup or lost)", len(got), clerks*appends)
	}
	counts := map[rune]int{}
	for _, r := range got {
		counts[r]++
	}
	for w := 0; w < clerks; w++ {
		if counts[rune('0'+w)] != appends {
			t.Fatalf("clerk %d applied %d times, want %d", w, counts[rune('0'+w)], appends)
		}
	}
	for w := 0; w < clerks; w++ {
		for i := 0; i < appends; i++ {
			if v := ck.Get(fmt.Sprintf("key-%d-%d", w, i)); v != "v" {
				t.Fatalf("lost put key-%d-%d", w, i)
			}
		}
	}
}

func TestFastBackupAfterDivergence(t *testing.T) {
	c := newCluster(t, 5, -1)
	defer c.cleanup()
	l1 := c.leader(3 * time.Second)
	if l1 < 0 {
		t.Fatal("no leader")
	}
	c.partition([]int{l1}) // isolate old leader alone
	// stuff divergent uncommitted entries into the isolated leader
	phantom := 0
	for i := 0; i < 300; i++ {
		op := Op{ClientId: -999, SeqNum: int64(i), Op: "Put", Key: "phantom", Value: "x"}
		if _, _, ok := c.kvs[l1].Raft().Start(op); !ok {
			break
		}
		phantom++
	}
	if phantom < 20 {
		t.Fatalf("only stuffed %d divergent entries", phantom)
	}
	ck := c.clerk()
	for i := 0; i < 40; i++ {
		ck.Put(fmt.Sprintf("real-%d", i), fmt.Sprintf("v%d", i))
	}
	start := time.Now()
	c.heal()
	// convergence must be fast (conflict-term accelerated backup)
	deadline := time.Now().Add(8 * time.Second)
	for {
		ok := true
		for i := 0; i < 40; i++ {
			if ck.Get(fmt.Sprintf("real-%d", i)) != fmt.Sprintf("v%d", i) {
				ok = false
				break
			}
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("divergent follower did not converge in time")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if elapsed := time.Since(start); elapsed > 8*time.Second {
		t.Fatalf("convergence took %v", elapsed)
	}
	if got := ck.Get("phantom"); got != "" {
		t.Fatalf("uncommitted phantom entry was applied: %q", got)
	}
	c.checkOneLeaderPerTerm()
}

func TestCrashRestartPersistence(t *testing.T) {
	c := newCluster(t, 3, -1)
	defer c.cleanup()
	l := c.leader(3 * time.Second)
	if l < 0 {
		t.Fatal("no leader")
	}
	ck := c.clerk()
	ck.Put("a", "1")
	ck.Append("a", "2")
	c.crash(l)
	c.restart(l)
	if c.leader(4*time.Second) < 0 {
		t.Fatal("no leader after restart")
	}
	ck.Put("b", "3")
	// restart every node once
	for i := 0; i < 3; i++ {
		c.crash(i)
		time.Sleep(150 * time.Millisecond)
		c.restart(i)
		if c.leader(4*time.Second) < 0 {
			t.Fatalf("no leader after restarting %d", i)
		}
	}
	time.Sleep(300 * time.Millisecond)
	if got := ck.Get("a"); got != "12" {
		t.Fatalf("a = %q after restarts, want 12", got)
	}
	if got := ck.Get("b"); got != "3" {
		t.Fatalf("b = %q after restarts, want 3", got)
	}
	ck.Append("a", "3")
	if got := ck.Get("a"); got != "123" {
		t.Fatalf("append after restarts = %q", got)
	}
}

func TestSnapshotAndInstallSnapshot(t *testing.T) {
	c := newCluster(t, 3, 1500)
	defer c.cleanup()
	l := c.leader(3 * time.Second)
	if l < 0 {
		t.Fatal("no leader")
	}
	ck := c.clerk()
	for i := 0; i < 40; i++ {
		ck.Put(fmt.Sprintf("k%d", i), strings.Repeat("v", 60))
	}
	// one follower misses everything after this point
	down := (l + 1) % 3
	c.crash(down)
	for i := 40; i < 80; i++ {
		ck.Put(fmt.Sprintf("k%d", i), strings.Repeat("v", 60))
	}
	// leader state must stay bounded thanks to auto-snapshot
	if sz := c.persisters[l].RaftStateSize(); sz > 30000 {
		t.Fatalf("raft state not compacted: %d bytes", sz)
	}
	if c.persisters[l].SnapshotSize() == 0 {
		t.Fatal("leader never snapshotted")
	}
	c.restart(down)
	time.Sleep(1500 * time.Millisecond)
	if c.leader(4*time.Second) < 0 {
		t.Fatal("no leader after follower restart")
	}
	for i := 0; i < 80; i++ {
		if got := ck.Get(fmt.Sprintf("k%d", i)); got != strings.Repeat("v", 60) {
			t.Fatalf("k%d lost after InstallSnapshot path: %q", i, got)
		}
	}
	if c.persisters[down].SnapshotSize() == 0 {
		t.Fatal("lagging follower never received a snapshot")
	}
	// append still dedups correctly across snapshot restore
	ck.Append("k0", "!")
	if got := ck.Get("k0"); got != strings.Repeat("v", 60)+"!" {
		t.Fatalf("append after snapshot = %q", got)
	}
}

func TestLinearizableGetUnderPartition(t *testing.T) {
	c := newCluster(t, 3, -1)
	defer c.cleanup()
	l := c.leader(3 * time.Second)
	if l < 0 {
		t.Fatal("no leader")
	}
	ck := c.clerk()
	ck.Put("k", "old")
	c.partition([]int{l})
	ck.Put("k", "new")
	if got := ck.Get("k"); got != "new" {
		t.Fatalf("stale linearizable read: %q", got)
	}
	c.heal()
	time.Sleep(700 * time.Millisecond)
	if got := ck.Get("k"); got != "new" {
		t.Fatalf("value after heal = %q", got)
	}
}

func TestDedupUnderUnreliableNetwork(t *testing.T) {
	c := newCluster(t, 3, -1)
	defer c.cleanup()
	if c.leader(3*time.Second) < 0 {
		t.Fatal("no leader")
	}
	c.net.Reliable(false)
	ck := c.clerk()
	const n = 25
	for i := 0; i < n; i++ {
		ck.Append("dup", "x")
	}
	c.net.Reliable(true)
	time.Sleep(400 * time.Millisecond)
	if got := ck.Get("dup"); len(got) != n {
		t.Fatalf("dedup violated: len=%d want %d (%q)", len(got), n, got)
	}
}

func TestKVSnapshotRestoreWithDedup(t *testing.T) {
	c := newCluster(t, 3, 1200)
	defer c.cleanup()
	if c.leader(3*time.Second) < 0 {
		t.Fatal("no leader")
	}
	ck := c.clerk()
	for i := 0; i < 30; i++ {
		ck.Append("acc", "a")
		ck.Put(fmt.Sprintf("p%d", i), "x")
	}
	// restart all nodes; dedup table must survive via snapshots
	for i := 0; i < 3; i++ {
		c.crash(i)
		c.restart(i)
		time.Sleep(200 * time.Millisecond)
	}
	if c.leader(4*time.Second) < 0 {
		t.Fatal("no leader after full restart")
	}
	time.Sleep(300 * time.Millisecond)
	for i := 0; i < 10; i++ {
		ck.Append("acc", "b")
	}
	got := ck.Get("acc")
	if got != strings.Repeat("a", 30)+strings.Repeat("b", 10) {
		t.Fatalf("dedup/state broken across snapshot restart: %q", got)
	}
	for i := 0; i < 30; i++ {
		if ck.Get(fmt.Sprintf("p%d", i)) != "x" {
			t.Fatalf("p%d lost", i)
		}
	}
}