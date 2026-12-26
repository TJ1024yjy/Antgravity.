package raft

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// ---------------- helpers ----------------

type kvCluster struct {
	t            *testing.T
	net          *Network
	n            int
	maxraftstate int
	ends         [][]*ClientEnd
	endNames     [][]string
	persisters   []*Persister
	nodes        []*KVServer
	ckSeq        int
}

func newKVCluster(t *testing.T, n, maxraftstate int) *kvCluster {
	c := &kvCluster{
		t:            t,
		net:          MakeNetwork(),
		n:            n,
		maxraftstate: maxraftstate,
		ends:         make([][]*ClientEnd, n),
		endNames:     make([][]string, n),
		persisters:   make([]*Persister, n),
		nodes:        make([]*KVServer, n),
	}
	for i := 0; i < n; i++ {
		c.ends[i] = make([]*ClientEnd, n)
		c.endNames[i] = make([]string, n)
		for j := 0; j < n; j++ {
			name := fmt.Sprintf("srv-%d-%d", i, j)
			c.endNames[i][j] = name
			c.ends[i][j] = c.net.MakeEnd(name)
			c.net.Connect(name, j)
			c.net.Enable(name, true)
		}
	}
	for i := 0; i < n; i++ {
		c.persisters[i] = MakePersister()
		c.nodes[i] = StartKVServer(c.ends[i], i, c.persisters[i], maxraftstate)
		srv := MakeServer()
		srv.AddService(MakeService(c.nodes[i].Raft()))
		srv.AddService(MakeService(c.nodes[i]))
		c.net.AddServer(i, srv)
	}
	t.Cleanup(func() {
		for _, kv := range c.nodes {
			if kv != nil {
				kv.Kill()
			}
		}
		c.net.Cleanup()
	})
	return c
}

func (c *kvCluster) makeClerk() *Clerk {
	ends := make([]*ClientEnd, c.n)
	for i := 0; i < c.n; i++ {
		c.ckSeq++
		name := fmt.Sprintf("client-%d-%d", c.ckSeq, i)
		ends[i] = c.net.MakeEnd(name)
		c.net.Connect(name, i)
		c.net.Enable(name, true)
	}
	return MakeClerk(ends)
}

func (c *kvCluster) waitLeader(deadline time.Duration) int {
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		for i, kv := range c.nodes {
			if kv == nil || kv.Killed() {
				continue
			}
			if _, isLeader := kv.Raft().GetState(); isLeader {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i, kv := range c.nodes {
		if kv == nil {
			c.t.Logf("debug node %d nil", i)
			continue
		}
		rv := kv.Raft()
		rv.mu.Lock()
		c.t.Logf("debug node %d state=%v term=%d votedFor=%d lastIdx=%d commit=%d applied=%d killed=%v deadline=%v",
			i, rv.state, rv.currentTerm, rv.votedFor, rv.lastLogIndexLocked(), rv.commitIndex, rv.lastApplied, rv.Killed(), time.Until(rv.electionDeadline))
		rv.mu.Unlock()
	}
	c.t.Fatalf("no leader elected within %v", deadline)
	return -1
}

func (c *kvCluster) setIsolation(isolated map[int]bool) {
	for i := 0; i < c.n; i++ {
		for j := 0; j < c.n; j++ {
			if i == j {
				continue
			}
			sameSide := isolated[i] == isolated[j]
			c.net.Enable(c.endNames[i][j], sameSide)
		}
	}
}

func (c *kvCluster) heal() {
	for i := 0; i < c.n; i++ {
		for j := 0; j < c.n; j++ {
			if i == j {
				continue
			}
			c.net.Enable(c.endNames[i][j], true)
		}
	}
}

func (c *kvCluster) killNode(i int) {
	if c.nodes[i] != nil {
		c.nodes[i].Kill()
		c.nodes[i] = nil
	}
	c.net.DeleteServer(i)
}

func (c *kvCluster) restartNode(i int) {
	c.net.DeleteServer(i)
	c.nodes[i] = StartKVServer(c.ends[i], i, c.persisters[i], c.maxraftstate)
	srv := MakeServer()
	srv.AddService(MakeService(c.nodes[i].Raft()))
	srv.AddService(MakeService(c.nodes[i]))
	c.net.AddServer(i, srv)
}

func (c *kvCluster) nodeValue(i int, key string) string {
	kv := c.nodes[i]
	if kv == nil {
		return ""
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	return kv.data[key]
}

func (c *kvCluster) waitAllValue(key, want string, deadline time.Duration) {
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		ok := true
		for i := 0; i < c.n; i++ {
			if c.nodes[i] == nil {
				continue
			}
			if c.nodeValue(i, key) != want {
				ok = false
				break
			}
		}
		if ok {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i := 0; i < c.n; i++ {
		if c.nodes[i] != nil {
			c.t.Logf("node %d key %s = %q", i, key, c.nodeValue(i, key))
		}
	}
	c.t.Fatalf("nodes did not converge to %q for key %q", want, key)
}

// ---------------- Raft-only helper ----------------

type raftNode struct {
	rf        *Raft
	persister *Persister
	applyCh   chan ApplyMsg
	stop      chan struct{}
	mu        sync.Mutex
	applied   map[int]any
	maxIndex  int
	snapIndex int
	snapTerm  int
	snapData  []byte
}

func newRaftNode(persister *Persister, peers []*ClientEnd, me int) *raftNode {
	n := &raftNode{
		persister: persister,
		applyCh:   make(chan ApplyMsg, 256),
		stop:      make(chan struct{}),
		applied:   make(map[int]any),
	}
	n.rf = Make(peers, me, persister, n.applyCh)
	go func() {
		for {
			select {
			case msg := <-n.applyCh:
				n.mu.Lock()
				if msg.CommandValid {
					n.applied[msg.CommandIndex] = msg.Command
					if msg.CommandIndex > n.maxIndex {
						n.maxIndex = msg.CommandIndex
					}
				}
				if msg.SnapshotValid {
					n.snapIndex = msg.SnapshotIndex
					n.snapTerm = msg.SnapshotTerm
					n.snapData = append([]byte(nil), msg.Snapshot...)
				}
				n.mu.Unlock()
			case <-n.stop:
				return
			}
		}
	}()
	return n
}

func (n *raftNode) kill() {
	if n.rf != nil {
		n.rf.Kill()
	}
	select {
	case <-n.stop:
	default:
		close(n.stop)
	}
}

func (n *raftNode) appliedCount() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.maxIndex
}

func (n *raftNode) valueAt(idx int) (any, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	v, ok := n.applied[idx]
	return v, ok
}

type raftCluster struct {
	t          *testing.T
	net        *Network
	n          int
	ends       [][]*ClientEnd
	endNames   [][]string
	persisters []*Persister
	nodes      []*raftNode
}

func newRaftCluster(t *testing.T, n int) *raftCluster {
	c := &raftCluster{
		t:          t,
		net:        MakeNetwork(),
		n:          n,
		ends:       make([][]*ClientEnd, n),
		endNames:   make([][]string, n),
		persisters: make([]*Persister, n),
		nodes:      make([]*raftNode, n),
	}
	for i := 0; i < n; i++ {
		c.ends[i] = make([]*ClientEnd, n)
		c.endNames[i] = make([]string, n)
		for j := 0; j < n; j++ {
			name := fmt.Sprintf("raft-%d-%d", i, j)
			c.endNames[i][j] = name
			c.ends[i][j] = c.net.MakeEnd(name)
			c.net.Connect(name, j)
			c.net.Enable(name, true)
		}
	}
	for i := 0; i < n; i++ {
		c.persisters[i] = MakePersister()
		c.nodes[i] = newRaftNode(c.persisters[i], c.ends[i], i)
		srv := MakeServer()
		srv.AddService(MakeService(c.nodes[i].rf))
		c.net.AddServer(i, srv)
	}
	t.Cleanup(func() {
		for _, nd := range c.nodes {
			if nd != nil {
				nd.kill()
			}
		}
		c.net.Cleanup()
	})
	return c
}

func (c *raftCluster) waitLeader(deadline time.Duration) int {
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		for i, nd := range c.nodes {
			if nd == nil {
				continue
			}
			if _, isLeader := nd.rf.GetState(); isLeader {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatalf("raft: no leader within %v", deadline)
	return -1
}

func (c *raftCluster) setIsolation(isolated map[int]bool) {
	for i := 0; i < c.n; i++ {
		for j := 0; j < c.n; j++ {
			if i == j {
				continue
			}
			c.net.Enable(c.endNames[i][j], isolated[i] == isolated[j])
		}
	}
}

func (c *raftCluster) heal() {
	for i := 0; i < c.n; i++ {
		for j := 0; j < c.n; j++ {
			if i == j {
				continue
			}
			c.net.Enable(c.endNames[i][j], true)
		}
	}
}

func (c *raftCluster) waitApplied(idx int, deadline time.Duration) {
	end := time.Now().Add(deadline)
	for time.Now().Before(end) {
		all := true
		for _, nd := range c.nodes {
			if nd != nil && nd.appliedCount() < idx {
				all = false
				break
			}
		}
		if all {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	c.t.Fatalf("raft: nodes did not apply index %d", idx)
}

// ---------------- tests ----------------

func TestHardeningKVPartitionRestart(t *testing.T) {
	c := newKVCluster(t, 3, -1)
	leader := c.waitLeader(3 * time.Second)
	ck := c.makeClerk()
	ck.Put("a", "1")
	ck.Append("a", "2")
	if got := ck.Get("a"); got != "12" {
		t.Fatalf("got %q want 12", got)
	}

	// Kill the leader and make sure a new leader takes over.
	c.killNode(leader)
	newLeader := c.waitLeader(2 * time.Second)
	if newLeader == leader {
		t.Fatalf("expected a different leader")
	}
	ck.Append("a", "3")
	if got := ck.Get("a"); got != "123" {
		t.Fatalf("after failover got %q want 123", got)
	}

	// Restart the old node with its persisted state; it must catch up.
	c.restartNode(leader)
	c.waitAllValue("a", "123", 3*time.Second)

	// The restarted node should be able to participate in leadership after
	// another leader failure.
	c.killNode(newLeader)
	c.waitLeader(2 * time.Second)
	ck.Put("b", "ok")
	if got := ck.Get("b"); got != "ok" {
		t.Fatalf("got %q want ok", got)
	}
}

func TestHardeningKVMinorityPartition(t *testing.T) {
	c := newKVCluster(t, 5, -1)
	leader := c.waitLeader(3 * time.Second)
	ck := c.makeClerk()
	ck.Put("k", "v0")

	// Isolate two followers from the leader+2 majority.
	minoritySet := make(map[int]bool)
	minority := []int{}
	for i := 0; i < c.n && len(minority) < 2; i++ {
		if i != leader {
			minority = append(minority, i)
			minoritySet[i] = true
		}
	}
	c.setIsolation(minoritySet)
	time.Sleep(500 * time.Millisecond)
	for _, i := range minority {
		if _, isLeader := c.nodes[i].Raft().GetState(); isLeader {
			// A minority node must never have become leader.
			t.Fatalf("minority node %d became leader", i)
		}
	}
	ck.Put("k", "v1")
	if got := ck.Get("k"); got != "v1" {
		t.Fatalf("majority put failed: got %q", got)
	}
	// Heal and make sure everyone converges.
	c.heal()
	c.waitAllValue("k", "v1", 3*time.Second)

	// Now isolate the current leader together with one follower, leaving a
	// majority of three to elect a new leader.
	leader = c.waitLeader(2 * time.Second)
	minoritySet = map[int]bool{leader: true}
	other := -1
	for i := 0; i < c.n; i++ {
		if i != leader {
			other = i
			minoritySet[i] = true
			break
		}
	}
	_ = other
	c.setIsolation(minoritySet)
	newLeader := -1
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && newLeader < 0 {
		for i := 0; i < c.n; i++ {
			if minoritySet[i] || c.nodes[i] == nil {
				continue
			}
			if _, isLeader := c.nodes[i].Raft().GetState(); isLeader {
				newLeader = i
				break
			}
		}
		if newLeader < 0 {
			time.Sleep(20 * time.Millisecond)
		}
	}
	if newLeader < 0 {
		t.Fatalf("majority failed to elect a new leader")
	}
	ck.Put("k", "v2")
	if got := ck.Get("k"); got != "v2" {
		t.Fatalf("new majority put failed: got %q", got)
	}
	// The isolated old leader must not commit anything: its state stays at v1.
	if got := c.nodeValue(leader, "k"); got != "v1" {
		t.Fatalf("isolated old leader committed while partitioned: %q", got)
	}
	// Old leader still reachable by clients must not serve stale reads:
	// Clerk tries all servers; the isolated leader's Get must time out or
	// return WrongLeader and the client must eventually read v2.
	start := time.Now()
	if got := ck.Get("k"); got != "v2" {
		t.Fatalf("linearizable read returned %q, want v2", got)
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("linearizable read took too long after partition: %v", elapsed)
	}
	c.heal()
	c.waitAllValue("k", "v2", 3*time.Second)
}

func TestHardeningRaftConflictBackoffAndOrdering(t *testing.T) {
	c := newRaftCluster(t, 3)
	leader := c.waitLeader(3 * time.Second)
	rf := c.nodes[leader].rf

	// Commit 5 baseline entries.
	for i := 0; i < 5; i++ {
		idx, _, isLeader := rf.Start(fmt.Sprintf("base-%d", i))
		if !isLeader || idx <= 0 {
			t.Fatalf("start failed on leader")
		}
	}
	c.waitApplied(5, 3*time.Second)

	// Isolate the old leader alone; the other two elect a new leader and
	// append 150 entries.
	isolated := map[int]bool{leader: true}
	c.setIsolation(isolated)
	// Old isolated leader appends some divergent uncommitted entries.
	for i := 0; i < 20; i++ {
		rf.Start(fmt.Sprintf("divergent-%d", i))
	}

	newLeader := -1
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for i, nd := range c.nodes {
			if i == leader || nd == nil {
				continue
			}
			if _, isLeader := nd.rf.GetState(); isLeader {
				newLeader = i
				break
			}
		}
		if newLeader >= 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader < 0 {
		t.Fatalf("majority failed to elect a new leader")
	}
	for i := 0; i < 150; i++ {
		_, _, ok := c.nodes[newLeader].rf.Start(fmt.Sprintf("new-%d", i))
		if !ok {
			t.Fatalf("start failed on new leader at %d", i)
		}
	}
	// Majority side has 5 baseline + 150 new = index 155 applied.
	end := time.Now().Add(4 * time.Second)
	for time.Now().Before(end) {
		ok := true
		for i, nd := range c.nodes {
			if i == leader || nd == nil {
				continue
			}
			if nd.appliedCount() < 155 {
				ok = false
			}
		}
		if ok {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	for i, nd := range c.nodes {
		if i == leader || nd == nil {
			continue
		}
		if nd.appliedCount() < 155 {
			t.Fatalf("node %d applied only %d entries, want >=155", i, nd.appliedCount())
		}
	}

	// Heal; the old leader must rapidly discard its divergent entries and
	// match the majority log.
	c.heal()
	healStart := time.Now()
	c.waitApplied(155, 3*time.Second)
	if elapsed := time.Since(healStart); elapsed > 2500*time.Millisecond {
		t.Fatalf("catch-up took too long: %v", elapsed)
	}
	// Every node must now apply the identical commands at all indexes 1..155.
	for idx := 1; idx <= 155; idx++ {
		var ref any
		for i, nd := range c.nodes {
			v, ok := nd.valueAt(idx)
			if !ok {
				t.Fatalf("node %d missing index %d", i, idx)
			}
			if i == 0 {
				ref = v
			} else if ref != v {
				t.Fatalf("log mismatch at index %d: %v vs %v", idx, ref, v)
			}
		}
		want := ""
		if idx <= 5 {
			want = fmt.Sprintf("base-%d", idx-1)
		} else {
			want = fmt.Sprintf("new-%d", idx-6)
		}
		if ref != want {
			t.Fatalf("index %d = %v, want %v", idx, ref, want)
		}
	}
}

func TestHardeningRaftSnapshotRestart(t *testing.T) {
	c := newRaftCluster(t, 3)
	leader := c.waitLeader(3 * time.Second)
	rf := c.nodes[leader].rf
	for i := 0; i < 40; i++ {
		if _, _, ok := rf.Start(fmt.Sprintf("cmd-%d", i)); !ok {
			t.Fatalf("start failed at %d", i)
		}
	}
	c.waitApplied(40, 3*time.Second)
	before := c.persisters[leader].RaftStateSize()
	rf.Snapshot(40, []byte("snap-40"))
	after := c.persisters[leader].RaftStateSize()
	if after >= before {
		t.Fatalf("snapshot did not shrink raft state: before=%d after=%d", before, after)
	}
	if got := string(c.persisters[leader].ReadSnapshot()); got != "snap-40" {
		t.Fatalf("persisted snapshot = %q", got)
	}
	// Snapshotting an index <= lastIncludedIndex must be ignored safely.
	rf.Snapshot(10, []byte("stale"))
	if got := string(c.persisters[leader].ReadSnapshot()); got != "snap-40" {
		t.Fatalf("stale snapshot overwrote data: %q", got)
	}

	// Restart the snapshotted node from its persister.
	c.nodes[leader].kill()
	c.net.DeleteServer(leader)
	c.nodes[leader] = newRaftNode(c.persisters[leader], c.ends[leader], leader)
	srv := MakeServer()
	srv.AddService(MakeService(c.nodes[leader].rf))
	c.net.AddServer(leader, srv)
	end := time.Now().Add(3 * time.Second)
	for time.Now().Before(end) {
		c.nodes[leader].mu.Lock()
		si := c.nodes[leader].snapIndex
		sd := string(c.nodes[leader].snapData)
		c.nodes[leader].mu.Unlock()
		if si == 40 && sd == "snap-40" {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.nodes[leader].mu.Lock()
	si := c.nodes[leader].snapIndex
	sd := string(c.nodes[leader].snapData)
	c.nodes[leader].mu.Unlock()
	if si != 40 || sd != "snap-40" {
		t.Fatalf("restarted node snapshot msg index=%d data=%q", si, sd)
	}

	newLeader := c.waitLeader(3 * time.Second)
	if _, _, ok := c.nodes[newLeader].rf.Start("post-snapshot"); !ok {
		t.Fatalf("start post-snapshot failed")
	}
	c.waitApplied(41, 3*time.Second)
	for i, nd := range c.nodes {
		v, ok := nd.valueAt(41)
		if !ok || v != "post-snapshot" {
			t.Fatalf("node %d value at 41 = %v ok=%v", i, v, ok)
		}
	}
}

func TestHardeningKVAutoSnapshotAndInstall(t *testing.T) {
	const maxState = 800
	c := newKVCluster(t, 3, maxState)
	leader := c.waitLeader(3 * time.Second)
	// Kill one follower early so its persisted state stays empty.
	victim := -1
	for i := 0; i < c.n; i++ {
		if i != leader {
			victim = i
			break
		}
	}
	c.killNode(victim)

	ck := c.makeClerk()
	const nKeys = 80
	val := strings.Repeat("v", 40)
	for i := 0; i < nKeys; i++ {
		ck.Put(fmt.Sprintf("k%03d", i), fmt.Sprintf("%s-%03d", val, i))
	}
	if got := ck.Get("k000"); !strings.HasPrefix(got, val) {
		t.Fatalf("unexpected read %q", got)
	}

	// Wait for snapshots to keep persisted raft state bounded on both live nodes.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ok := true
		sawSnapshot := false
		for i := 0; i < c.n; i++ {
			if c.nodes[i] == nil {
				continue
			}
			if c.persisters[i].RaftStateSize() > maxState {
				ok = false
			}
			if c.persisters[i].SnapshotSize() > 0 {
				sawSnapshot = true
			}
		}
		if ok && sawSnapshot {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	for i := 0; i < c.n; i++ {
		if c.nodes[i] == nil {
			continue
		}
		if sz := c.persisters[i].RaftStateSize(); sz > maxState {
			t.Fatalf("node %d raft state size %d exceeds %d", i, sz, maxState)
		}
		if c.persisters[i].SnapshotSize() == 0 {
			t.Fatalf("node %d has no snapshot", i)
		}
	}

	// Restart the long-dead follower; it must receive an InstallSnapshot and
	// recover all KV data (including dedup table).
	c.restartNode(victim)
	end := time.Now().Add(4 * time.Second)
	for time.Now().Before(end) {
		if c.nodeValue(victim, "k079") == fmt.Sprintf("%s-%03d", val, 79) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got := c.nodeValue(victim, "k079"); got != fmt.Sprintf("%s-%03d", val, 79) {
		t.Fatalf("restarted node did not recover snapshot state, got %q", got)
	}
	c.nodes[victim].mu.Lock()
	dedupSize := len(c.nodes[victim].dedup)
	c.nodes[victim].mu.Unlock()
	if dedupSize == 0 {
		t.Fatalf("restarted node lost dedup table")
	}
	// Continue writing after recovery.
	ck.Append("k079", "!")
	want := fmt.Sprintf("%s-%03d!", val, 79)
	c.waitAllValue("k079", want, 3*time.Second)
}

func TestHardeningKVConcurrentAndUnreliableDedup(t *testing.T) {
	c := newKVCluster(t, 5, -1)
	c.waitLeader(3 * time.Second)

	// Concurrent clerks appending unique tokens.
	const clients = 4
	const perClient = 20
	clerks := make([]*Clerk, clients)
	for cl := 0; cl < clients; cl++ {
		clerks[cl] = c.makeClerk()
	}
	var wg sync.WaitGroup
	for cl := 0; cl < clients; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			ck := clerks[cl]
			for j := 0; j < perClient; j++ {
				ck.Append("log", fmt.Sprintf("<%d:%d>", cl, j))
			}
		}(cl)
	}
	wg.Wait()
	final := c.makeClerk().Get("log")
	if strings.Count(final, "<") != clients*perClient {
		t.Fatalf("missing/duplicated concurrent appends: len=%d", strings.Count(final, "<"))
	}
	for cl := 0; cl < clients; cl++ {
		for j := 0; j < perClient; j++ {
			token := fmt.Sprintf("<%d:%d>", cl, j)
			if strings.Count(final, token) != 1 {
				t.Fatalf("token %s appears %d times", token, strings.Count(final, token))
			}
		}
	}

	// Unreliable network: retries must not duplicate Append effects.
	c.net.Reliable(false)
	ck := c.makeClerk()
	ck.Put("u", "x")
	for i := 0; i < 8; i++ {
		ck.Append("u", "y")
	}
	got := ck.Get("u")
	if got != "x"+"yyyyyyyy" {
		t.Fatalf("unreliable dedup failed: got %q", got)
	}
	// Missing key returns "".
	if got := ck.Get("does-not-exist"); got != "" {
		t.Fatalf("missing key got %q", got)
	}
}
