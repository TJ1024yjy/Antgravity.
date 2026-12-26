package raft

import (
	"bytes"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"
)

// ---------------------------------------------------------------------------
// Raw Raft test harness
// ---------------------------------------------------------------------------

type rNode struct {
	rf       *Raft
	applyCh  chan ApplyMsg
	applied  []int
	crash    bool
	cancelCh chan struct{}
}

type rCluster struct {
	mu          sync.Mutex
	t           *testing.T
	network     *Network
	n           int
	nodes       []*rNode
	persisters  []*Persister
	raftEnds    [][]*ClientEnd // [server][peerIdx] client end owned by server -> connected to peerIdx
	srvEndNames map[string]bool
}

func newRCluster(t *testing.T, n int) *rCluster {
	rc := &rCluster{
		t:           t,
		network:     MakeNetwork(),
		n:           n,
		nodes:       make([]*rNode, n),
		persisters:  make([]*Persister, n),
		raftEnds:    make([][]*ClientEnd, n),
		srvEndNames: make(map[string]bool),
	}
	for i := 0; i < n; i++ {
		rc.persisters[i] = MakePersister()
		rc.nodes[i] = &rNode{}
		rc.raftEnds[i] = make([]*ClientEnd, n)
		for j := 0; j < n; j++ {
			en := fmt.Sprintf("r-%p-%d-%d", rc, i, j)
			rc.raftEnds[i][j] = rc.network.MakeEnd(en)
			rc.network.Connect(en, j)
			rc.network.Enable(en, true)
			rc.srvEndNames[en] = true
		}
	}
	for i := 0; i < n; i++ {
		rc.launchNode(i)
	}
	return rc
}

func (rc *rCluster) launchNode(i int) {
	rc.nodes[i] = &rNode{
		applyCh:  make(chan ApplyMsg, 1024),
		cancelCh: make(chan struct{}),
	}
	peers := make([]*ClientEnd, rc.n)
	for j := 0; j < rc.n; j++ {
		peers[j] = rc.raftEnds[i][j]
	}
	rf := Make(peers, i, rc.persisters[i], rc.nodes[i].applyCh)
	rc.nodes[i].rf = rf
	rc.nodes[i].crash = false

	srv := MakeServer()
	srv.AddService(MakeService(rf))
	rc.network.AddServer(i, srv)
	for j := 0; j < rc.n; j++ {
		rc.network.Enable(rc.raftEnds[i][j].endname.(string), true)
	}

	go func(i int, n *rNode) {
		for {
			select {
			case <-n.cancelCh:
				return
			case msg := <-rc.nodesApplyCh(n):
				if msg.SnapshotValid {
					rc.mu.Lock()
					if msg.SnapshotIndex > len(n.applied) {
						n.applied = make([]int, msg.SnapshotIndex)
					}
					rc.mu.Unlock()
				} else if msg.CommandValid {
					rc.mu.Lock()
					for len(n.applied) < msg.CommandIndex {
						n.applied = append(n.applied, -1)
					}
					v := msg.Command.(int)
					if prev := n.applied[msg.CommandIndex-1]; prev != -1 && prev != v {
						rc.t.Errorf("server %d divergent committed value at index %d: %d vs %d", i, msg.CommandIndex, prev, v)
					}
					n.applied[msg.CommandIndex-1] = v
					rc.mu.Unlock()
				}
			}
		}
	}(i, rc.nodes[i])
}

func (rc *rCluster) nodesApplyCh(n *rNode) <-chan ApplyMsg { return n.applyCh }

func (rc *rCluster) crashNode(i int) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	if rc.nodes[i].crash {
		return
	}
	n := rc.nodes[i]
	n.crash = true
	close(n.cancelCh)
	n.rf.Kill()
	rc.network.DeleteServer(i)
	// Disable all endpoints belonging to server i AND endpoints pointing to server i.
	for j := 0; j < rc.n; j++ {
		// outgoing from i
		enOut := fmt.Sprintf("r-%p-%d-%d", rc, i, j)
		rc.network.Enable(enOut, false)
		// incoming to i: any other server's endpoint connected to i. Use srvEnds lookup via connections map.
		rc.network.mu.Lock()
		for enName, srvName := range rc.network.connections {
			if srvName == i {
				rc.network.enabled[enName] = false
			}
		}
		rc.network.mu.Unlock()
	}
}

func (rc *rCluster) restartNode(i int) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	pers := rc.persisters[i].Copy()
	rc.persisters[i] = pers
	// launchNode takes no lock on rc.mu internally except inside goroutine; safe here.
	n := &rNode{applyCh: make(chan ApplyMsg, 1024), cancelCh: make(chan struct{})}
	rc.nodes[i] = n
	peers := make([]*ClientEnd, rc.n)
	for j := 0; j < rc.n; j++ {
		peers[j] = rc.raftEnds[i][j]
	}
	rf := Make(peers, i, pers, n.applyCh)
	n.rf = rf

	srv := MakeServer()
	srv.AddService(MakeService(rf))
	rc.network.AddServer(i, srv)
	for j := 0; j < rc.n; j++ {
		rc.network.Enable(rc.raftEnds[i][j].endname.(string), true)
		rc.network.Enable(fmt.Sprintf("r-%p-%d-%d", rc, j, i), true)
	}

	go func(i int, n *rNode) {
		for {
			select {
			case <-n.cancelCh:
				return
			case msg := <-n.applyCh:
				rc.mu.Lock()
				if msg.CommandValid {
					for len(n.applied) < msg.CommandIndex {
						n.applied = append(n.applied, -1)
					}
					v := msg.Command.(int)
					if prev := n.applied[msg.CommandIndex-1]; prev != -1 && prev != v {
						rc.t.Errorf("restarted server %d divergent committed value at index %d: %d vs %d", i, msg.CommandIndex, prev, v)
					}
					n.applied[msg.CommandIndex-1] = v
				}
				rc.mu.Unlock()
			}
		}
	}(i, n)
}

func (rc *rCluster) partition(i int, blockFrom []int) {
	// Block communication between server i and all servers in blockFrom.
	rc.network.mu.Lock()
	for _, other := range blockFrom {
		rc.network.enabled[rc.raftEnds[i][other].endname] = false
		rc.network.enabled[rc.raftEnds[other][i].endname] = false
	}
	rc.network.mu.Unlock()
}

func (rc *rCluster) heal(i int) {
	rc.network.mu.Lock()
	for j := 0; j < rc.n; j++ {
		rc.network.enabled[rc.raftEnds[i][j].endname] = true
		rc.network.enabled[rc.raftEnds[j][i].endname] = true
	}
	rc.network.mu.Unlock()
}

func (rc *rCluster) leader() (int, bool) {
	for i := 0; i < rc.n; i++ {
		rc.mu.Lock()
		crashed := rc.nodes[i].crash
		rf := rc.nodes[i].rf
		rc.mu.Unlock()
		if !crashed {
			if _, isL := rf.GetState(); isL {
				return i, true
			}
		}
	}
	return -1, false
}

func (rc *rCluster) waitLeader(timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if l, ok := rc.leader(); ok {
			return l
		}
		time.Sleep(20 * time.Millisecond)
	}
	return -1
}

func (rc *rCluster) cleanup() {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for i := 0; i < rc.n; i++ {
		n := rc.nodes[i]
		if n != nil && !n.crash {
			close(n.cancelCh)
			n.rf.Kill()
		}
	}
	rc.network.Cleanup()
}

func TestSelfRaftElectionAndMinorityPartition(t *testing.T) {
	rc := newRCluster(t, 5)
	defer rc.cleanup()

	l := rc.waitLeader(2 * time.Second)
	if l < 0 {
		t.Fatal("initial leader election exceeded 2s")
	}
	// Isolate leader from other 4 (minority of 1).
	others := []int{}
	for i := 0; i < rc.n; i++ {
		if i != l {
			others = append(others, i)
		}
	}
	rc.partition(l, others)
	rc.nodes[l].rf.Start(999) // cannot commit in minority

	newLeader := -1
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		for i := 0; i < rc.n; i++ {
			if i == l {
				continue
			}
			if _, isL := rc.nodes[i].rf.GetState(); isL {
				newLeader = i
				break
			}
		}
		if newLeader >= 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader < 0 || newLeader == l {
		t.Fatalf("expected new leader in majority within 2s, got %d", newLeader)
	}
	for i := 0; i < 20; i++ {
		rc.nodes[newLeader].rf.Start(100 + i)
	}
	time.Sleep(500 * time.Millisecond)
	rc.mu.Lock()
	leaderApplied := append([]int(nil), rc.nodes[l].applied...)
	rc.mu.Unlock()
	for _, v := range leaderApplied {
		if v == 999 {
			t.Fatal("minority partition committed 999!")
		}
	}
	rc.heal(l)
	time.Sleep(500 * time.Millisecond)

	// Check all applied sequences agree on prefix.
	rc.mu.Lock()
	defer rc.mu.Unlock()
	ref := rc.nodes[newLeader].applied
	if len(ref) < 20 {
		t.Fatalf("too few applied entries: %d", len(ref))
	}
	for i := 0; i < rc.n; i++ {
		for j := 0; j < len(ref); j++ {
			if j >= len(rc.nodes[i].applied) || rc.nodes[i].applied[j] != ref[j] {
				t.Fatalf("server %d log differs at index %d", i, j+1)
			}
		}
	}
}

func TestSelfRaftUnreliableChurnConvergence(t *testing.T) {
	rc := newRCluster(t, 5)
	defer rc.cleanup()
	rc.network.Reliable(false)
	rc.network.LongReordering(true)
	rc.network.LongDelays(true)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if l, ok := rc.leader(); ok {
				rc.nodes[l].rf.Start(rand.Intn(100000) + 1)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	// Random disconnect/reconnect & crash/restart cycles.
	rnd := rand.New(rand.NewSource(42))
	for step := 0; step < 20; step++ {
		victim := rnd.Intn(rc.n)
		mode := rnd.Intn(3)
		if mode == 0 {
			rc.crashNode(victim)
			time.Sleep(time.Duration(150+rnd.Intn(200)) * time.Millisecond)
			rc.restartNode(victim)
		} else {
			others := []int{}
			for j := 0; j < rc.n; j++ {
				if j != victim {
					others = append(others, j)
				}
			}
			rc.partition(victim, others)
			time.Sleep(time.Duration(100+rnd.Intn(200)) * time.Millisecond)
			rc.heal(victim)
		}
	}
	close(stop)
	wg.Wait()

	rc.network.Reliable(true)
	rc.network.LongReordering(false)
	rc.network.LongDelays(false)
	for i := 0; i < rc.n; i++ {
		rc.heal(i)
		if rc.nodes[i].crash {
			rc.restartNode(i)
		}
	}
	l := rc.waitLeader(2 * time.Second)
	if l < 0 {
		t.Fatal("no leader after churn")
	}
	for i := 0; i < 100; i++ {
		l = rc.waitLeader(1 * time.Second)
		if l >= 0 {
			rc.nodes[l].rf.Start(700000 + i)
		}
		time.Sleep(5 * time.Millisecond)
	}

	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		rc.mu.Lock()
		ref := append([]int(nil), rc.nodes[0].applied...)
		allMatch := len(ref) > 0
		for i := 1; i < rc.n; i++ {
			if len(rc.nodes[i].applied) < len(ref) {
				allMatch = false
				break
			}
			for j := 0; j < len(ref); j++ {
				if rc.nodes[i].applied[j] != ref[j] {
					allMatch = false
					break
				}
			}
		}
		rc.mu.Unlock()
		if allMatch && ref[len(ref)-1] >= 700000 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("logs failed to converge after unreliable churn")
}

func TestSelfRaftFigure8DirectScenario(t *testing.T) {
	// Reproduce Figure 8 of Raft paper:
	// 1. Elect leader L1, commit one entry in term T1 on majority, replicate an uncommitted
	//    term-T1 entry at index N to a subset.
	// 2. Force election with another leader whose log doesn't contain index N; it commits a
	//    term-T2 entry at N, while old entries exist elsewhere.
	// 3. Old L1 restarts as leader again in higher term: it must NOT commit its old-term
	//    entry at index N by counting replicas alone.
	// Construct log states directly via RPC / internal state to deterministically hit the window.
	pers := make([]*Persister, 5)
	net := MakeNetwork()
	defer net.Cleanup()
	applyChs := make([]chan ApplyMsg, 5)
	rfs := make([]*Raft, 5)
	ends := make([][]*ClientEnd, 5)
	for i := 0; i < 5; i++ {
		ends[i] = make([]*ClientEnd, 5)
		for j := 0; j < 5; j++ {
			en := fmt.Sprintf("f8-%d-%d-%d", i, j, i)
			en = fmt.Sprintf("f8-%d-%d", i, j)
			// unique endnames
			en = fmt.Sprintf("f8-%p-%d-%d", &rfs[0], i, j)
			ends[i][j] = net.MakeEnd(en)
			net.Connect(en, j)
			net.Enable(en, true)
		}
	}
	for i := 0; i < 5; i++ {
		pers[i] = MakePersister()
		applyChs[i] = make(chan ApplyMsg, 64)
	}

	// Build Figure 8 starting state by crafting persisted logs (term 2 entry at index 2 on 0,1,2;
	// term 3 entry at index 2 on 3,4). Note commitIndex is volatile so only current-term commits count.
	// Entries: index 1 -> term 1 (committed everywhere); index 2 -> term 2 on {0,1,2}, term 3 on {3,4}.
	// Use live elections instead of manual persistence manipulation:
	for i := 0; i < 5; i++ {
		rfs[i] = Make(ends[i], i, pers[i], applyChs[i])
		srv := MakeServer()
		srv.AddService(MakeService(rfs[i]))
		net.AddServer(i, srv)
	}
	defer func() {
		for _, rf := range rfs {
			rf.Kill()
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	leader := -1
	for leader < 0 && time.Now().Before(deadline) {
		for i := 0; i < 5; i++ {
			if _, isL := rfs[i].GetState(); isL {
				leader = i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leader < 0 {
		t.Fatal("no initial leader")
	}
	// Disconnect majority subset {3,4} from everyone so entries only replicate to leader + one other.
	for _, iso := range []int{3, 4} {
		net.mu.Lock()
		for j := 0; j < 5; j++ {
			net.enabled[ends[iso][j].endname] = false
			net.enabled[ends[j][iso].endname] = false
		}
		net.mu.Unlock()
	}
	// Start entry X in current term -> replicated to majority {0,1,2} including self -> will commit on {0,1,2}.
	rfs[leader].Start(42)
	time.Sleep(200 * time.Millisecond)
	// Kill {0,1,2} leader and another so {3,4} plus restarted node? With 5 nodes, {3,4} is only 2.
	// Better: isolate leader alone so it has uncommitted entry at idx 3, while {others} elect new leader.
	net.mu.Lock()
	for j := 0; j < 5; j++ {
		net.enabled[ends[leader][j].endname] = false
		net.enabled[ends[j][leader].endname] = false
		// heal 3,4
	}
	net.mu.Unlock()
	for iso := range []int{3, 4} {
		_ = iso
	}
	net.mu.Lock()
	for j := 0; j < 5; j++ {
		net.enabled[ends[3][j].endname] = true
		net.enabled[ends[j][3].endname] = true
		net.enabled[ends[4][j].endname] = true
		net.enabled[ends[j][4].endname] = true
	}
	net.mu.Unlock()
	// Start 43 on isolated leader -> uncommitted (only itself).
	rfs[leader].Start(43)
	time.Sleep(600 * time.Millisecond)

	// New leader among majority of 4:
	var l2 = -1
	deadline = time.Now().Add(2 * time.Second)
	for l2 < 0 && time.Now().Before(deadline) {
		for i := 0; i < 5; i++ {
			if i != leader {
				if _, isL := rfs[i].GetState(); isL {
					l2 = i
					break
				}
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if l2 < 0 {
		t.Fatal("no second leader")
	}
	// Commit entry at term l2 on majority.
	rfs[l2].Start(44)
	time.Sleep(300 * time.Millisecond)
	// Reconnect old leader: its uncommitted 43 must be overwritten (or committed only after new term entry), never applied out of order.
	net.mu.Lock()
	for j := 0; j < 5; j++ {
		net.enabled[ends[leader][j].endname] = true
		net.enabled[ends[j][leader].endname] = true
	}
	net.mu.Unlock()

	var cmu sync.Mutex
	collected := make([]map[int]int, 5)
	for i := 0; i < 5; i++ {
		collected[i] = make(map[int]int)
		idx := i
		go func() {
			for msg := range applyChs[idx] {
				if msg.CommandValid {
					cmu.Lock()
					collected[idx][msg.CommandIndex] = msg.Command.(int)
					cmu.Unlock()
				}
			}
		}()
	}
	// Give old leader fresh commands to attempt committing its stale term entries.
	rfs[leader].Start(45)
	time.Sleep(1000 * time.Millisecond)
	cmu.Lock()
	defer cmu.Unlock()
	for i := 0; i < 5; i++ {
		for idx, val := range collected[i] {
			if v2, ok := collected[l2][idx]; ok && val != v2 {
				t.Fatalf("committed value mismatch at index %d on server %d: %d vs %d", idx, i, val, v2)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// KV tests
// ---------------------------------------------------------------------------

type kvCluster struct {
	network    *Network
	n          int
	servers    []*KVServer
	persisters []*Persister
	srvEnds    [][]*ClientEnd
	maxstate   int
}

func newKVCluster(n int, maxstate int) *kvCluster {
	kc := &kvCluster{
		network:    MakeNetwork(),
		n:          n,
		servers:    make([]*KVServer, n),
		persisters: make([]*Persister, n),
		srvEnds:    make([][]*ClientEnd, n),
		maxstate:   maxstate,
	}
	for i := 0; i < n; i++ {
		kc.persisters[i] = MakePersister()
		kc.srvEnds[i] = make([]*ClientEnd, n)
		for j := 0; j < n; j++ {
			en := fmt.Sprintf("kv-%p-%d-%d", kc, i, j)
			kc.srvEnds[i][j] = kc.network.MakeEnd(en)
			kc.network.Connect(en, j)
			kc.network.Enable(en, true)
		}
	}
	for i := 0; i < n; i++ {
		kc.startKV(i)
	}
	return kc
}

func (kc *kvCluster) startKV(i int) {
	peers := make([]*ClientEnd, kc.n)
	for j := 0; j < kc.n; j++ {
		peers[j] = kc.srvEnds[i][j]
	}
	kc.servers[i] = StartKVServer(peers, i, kc.persisters[i], kc.maxstate)
	srv := MakeServer()
	srv.AddService(MakeService(kc.servers[i].Raft()))
	srv.AddService(MakeService(kc.servers[i]))
	kc.network.AddServer(i, srv)
}

func (kc *kvCluster) clerkEnds() []*ClientEnd {
	ends := make([]*ClientEnd, kc.n)
	for i := 0; i < kc.n; i++ {
		en := fmt.Sprintf("ck-%p-%d", kc, i)
		ends[i] = kc.network.MakeEnd(en)
		kc.network.Connect(en, i)
		kc.network.Enable(en, true)
	}
	return ends
}

func (kc *kvCluster) cleanup() {
	for _, s := range kc.servers {
		if s != nil {
			s.Kill()
		}
	}
	kc.network.Cleanup()
}

func TestSelfKVUnreliableDedupAndConcurrency(t *testing.T) {
	kc := newKVCluster(3, 1024)
	defer kc.cleanup()
	ckEnds := kc.clerkEnds()
	ck1 := MakeClerk(ckEnds)
	ck2 := MakeClerk(ckEnds)

	kc.network.Reliable(false)
	kc.network.LongReordering(true)

	const nOps = 40
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < nOps; i++ {
			ck1.Append("counter", fmt.Sprintf("<A%d>", i))
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < nOps; i++ {
			ck2.Append("counter", fmt.Sprintf("<B%d>", i))
		}
	}()
	wg.Wait()

	kc.network.Reliable(true)
	kc.network.LongReordering(false)
	got := ck1.Get("counter")
	seen := map[string]int{}
	for i := 0; i < len(got); {
		if got[i] != '<' {
			t.Fatalf("corrupt value %q", got)
		}
		j := bytes.IndexByte([]byte(got[i:]), '>')
		if j < 0 {
			t.Fatalf("unterminated token in %q", got)
		}
		tok := got[i : i+j+1]
		seen[tok]++
		i += j + 1
	}
	for i := 0; i < nOps; i++ {
		a := fmt.Sprintf("<A%d>", i)
		b := fmt.Sprintf("<B%d>", i)
		if seen[a] != 1 || seen[b] != 1 {
			t.Fatalf("at-most-once violated for %s=%d %s=%d (value=%q)", a, seen[a], b, seen[b], got)
		}
	}
}

func TestSelfKVPartitionedOldLeaderCannotServeStaleGet(t *testing.T) {
	kc := newKVCluster(5, -1)
	defer kc.cleanup()
	ends := kc.clerkEnds()

	// Direct Clerk endpoints to a chosen leader so Clerk reaches old leader quickly.
	leader := -1
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		for i := 0; i < 5; i++ {
			if _, isL := kc.servers[i].Raft().GetState(); isL {
				leader = i
				break
			}
		}
		if leader >= 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if leader < 0 {
		t.Fatal("no initial leader")
	}
	ck := MakeClerk([]*ClientEnd{ends[leader], ends[(leader+1)%5], ends[(leader+2)%5], ends[(leader+3)%5], ends[(leader+4)%5]})
	ck.Put("x", "initial")

	// Isolate leader from the other 4 Raft servers (network partition between servers),
	// BUT keep leader connected to Clerk endpoints.
	kc.network.mu.Lock()
	for i := 0; i < 5; i++ {
		if i != leader {
			kc.network.enabled[kc.srvEnds[leader][i].endname] = false
			kc.network.enabled[kc.srvEnds[i][leader].endname] = false
		}
	}
	kc.network.mu.Unlock()

	// Majority elects a new leader and writes new value via a clerk connected ONLY to majority.
	majEnds := make([]*ClientEnd, 0)
	for i := 0; i < 5; i++ {
		if i != leader {
			majEnds = append(majEnds, ends[i])
		}
	}
	ckMaj := MakeClerk(majEnds)
	ckMaj.Put("x", "after-partition")

	// Now old leader is completely partitioned (it will eventually step down only if it gets higher-term
	// messages — it receives NONE because it is isolated from other servers!). Clerk Get must NOT read
	// stale "initial" from the old leader — it must time out on old leader and find new leader in majority.
	doneCh := make(chan string, 1)
	go func() { doneCh <- ck.Get("x") }()
	select {
	case got := <-doneCh:
		if got != "after-partition" {
			t.Fatalf("linearizable Get returned stale value %q, want %q", got, "after-partition")
		}
	case <-time.After(4 * time.Second):
		t.Fatal("Get blocked too long after partition")
	}
}

func TestSelfKVSnapshotAndFullRestart(t *testing.T) {
	kc := newKVCluster(3, 512)
	ends := kc.clerkEnds()
	ck := MakeClerk(ends)
	for i := 0; i < 100; i++ {
		ck.Put(fmt.Sprintf("key%d", i%10), fmt.Sprintf("val-%d-%s", i, string(bytes.Repeat([]byte("x"), 100))))
		ck.Append("acc", "z")
	}
	time.Sleep(400 * time.Millisecond)
	// Check snapshots happened.
	maxRaftSize := 0
	for i := 0; i < 3; i++ {
		sz := kc.persisters[i].RaftStateSize()
		if sz > maxRaftSize {
			maxRaftSize = sz
		}
	}
	if maxRaftSize == 0 {
		t.Fatal("expected non-zero persisted raft state")
	}

	// Kill all and restart from same persisters.
	for i := 0; i < 3; i++ {
		kc.servers[i].Kill()
	}
	time.Sleep(100 * time.Millisecond)
	for i := 0; i < 3; i++ {
		endsI := make([]*ClientEnd, kc.n)
		for j := 0; j < kc.n; j++ {
			en := fmt.Sprintf("kv2-%p-%d-%d", kc, i, j)
			endsI[j] = kc.network.MakeEnd(en)
			kc.network.Connect(en, j)
			kc.network.Enable(en, true)
		}
		kc.servers[i] = StartKVServer(endsI, i, kc.persisters[i], kc.maxstate)
		srv := MakeServer()
		srv.AddService(MakeService(kc.servers[i].Raft()))
		srv.AddService(MakeService(kc.servers[i]))
		kc.network.AddServer(i, srv)
	}
	ends2 := make([]*ClientEnd, 3)
	for i := 0; i < 3; i++ {
		en := fmt.Sprintf("ck2-%p-%d", kc, i)
		ends2[i] = kc.network.MakeEnd(en)
		kc.network.Connect(en, i)
		kc.network.Enable(en, true)
	}
	ck2 := MakeClerk(ends2)
	if got := ck2.Get("key9"); got == "" {
		t.Fatal("key9 missing after full cluster restart")
	}
	if got := ck2.Get("acc"); len(got) != 100 {
		t.Fatalf("expected 100 z's after snapshot+restart, got len=%d", len(got))
	}
	kc.cleanup()
}

func TestSelfRaftRawInstallSnapshotCatchup(t *testing.T) {
	rc := newRCluster(t, 3)
	defer rc.cleanup()
	l := rc.waitLeader(2 * time.Second)
	lag := (l + 1) % rc.n
	others := []int{}
	for i := 0; i < rc.n; i++ {
		if i != lag {
			others = append(others, i)
		}
	}
	rc.partition(lag, others)

	for j := 0; j < 120; j++ {
		l = rc.waitLeader(1 * time.Second)
		rc.nodes[l].rf.Start(j + 1)
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)

	// Snapshot on the two connected nodes.
	for _, i := range others {
		rf := rc.nodes[i].rf
		rf.mu.Lock()
		ci := rf.commitIndex
		rf.mu.Unlock()
		if ci > 0 {
			rf.Snapshot(ci, []byte(fmt.Sprintf("snap-%d", ci)))
		}
	}
	rfL := rc.nodes[l].rf
	rfL.mu.Lock()
	lii := rfL.lastIncludedIndex
	sizeBefore := rfL.persister.RaftStateSize()
	rfL.mu.Unlock()
	if lii < 100 {
		t.Fatalf("expected compaction past index 100, lastIncludedIndex=%d", lii)
	}

	// Heal lagging follower; it has empty log and must receive InstallSnapshot.
	rc.heal(lag)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rc.mu.Lock()
		appliedLag := len(rc.nodes[lag].applied)
		appliedL := len(rc.nodes[l].applied)
		rc.mu.Unlock()
		rfLag := rc.nodes[lag].rf
		rfLag.mu.Lock()
		lagLII := rfLag.lastIncludedIndex
		rfLag.mu.Unlock()
		if lagLII >= lii-5 && appliedLag >= appliedL-2 && appliedLag >= 115 {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	_ = sizeBefore
	t.Fatal("lagging follower failed to catch up via InstallSnapshot")
}
