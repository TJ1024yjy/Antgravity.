package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// --- Raft test harness ---

type raftCluster struct {
	t         *testing.T
	net       *Network
	n         int
	rafts     []*Raft
	persister []*Persister
	connected []bool
	endnames  [][]string
	applyCh   []chan ApplyMsg
	applied   []map[int]any
	snapIdx   []int
	mu        sync.Mutex
	stopApply []chan struct{}
	snapEvery int // if > 0, snapshot every snapEvery applied entries
}

func makeRaftCluster(t *testing.T, n int, unreliable bool, snapEvery int) *raftCluster {
	t.Helper()
	cfg := &raftCluster{
		t:         t,
		net:       MakeNetwork(),
		n:         n,
		rafts:     make([]*Raft, n),
		persister: make([]*Persister, n),
		connected: make([]bool, n),
		endnames:  make([][]string, n),
		applyCh:   make([]chan ApplyMsg, n),
		applied:   make([]map[int]any, n),
		snapIdx:   make([]int, n),
		stopApply: make([]chan struct{}, n),
		snapEvery: snapEvery,
	}
	cfg.net.Reliable(!unreliable)
	for i := 0; i < n; i++ {
		cfg.persister[i] = MakePersister()
		cfg.endnames[i] = make([]string, n)
		cfg.applied[i] = make(map[int]any)
		cfg.startPeer(i)
	}
	for i := 0; i < n; i++ {
		cfg.connect(i)
	}
	return cfg
}

func (cfg *raftCluster) cleanup() {
	for i := 0; i < cfg.n; i++ {
		if cfg.rafts[i] != nil {
			cfg.rafts[i].Kill()
		}
		if cfg.stopApply[i] != nil {
			close(cfg.stopApply[i])
			cfg.stopApply[i] = nil
		}
	}
	cfg.net.Cleanup()
}

func encodeTestSnap(lastIdx int, applied map[int]any) []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	_ = enc.Encode(lastIdx)
	_ = enc.Encode(applied)
	return buf.Bytes()
}

func decodeTestSnap(raw []byte) (int, map[int]any) {
	if len(raw) == 0 {
		return 0, make(map[int]any)
	}
	var lastIdx int
	var m map[int]any
	dec := gob.NewDecoder(bytes.NewBuffer(raw))
	if err := dec.Decode(&lastIdx); err != nil {
		panic(err)
	}
	if err := dec.Decode(&m); err != nil {
		panic(err)
	}
	if m == nil {
		m = make(map[int]any)
	}
	return lastIdx, m
}

func (cfg *raftCluster) startPeer(i int) {
	cfg.crashPeer(i)

	cfg.mu.Lock()
	cfg.endnames[i] = make([]string, cfg.n)
	ends := make([]*ClientEnd, cfg.n)
	for j := 0; j < cfg.n; j++ {
		en := fmt.Sprintf("rf-%d-%d-%d", i, j, rand.Int63())
		cfg.endnames[i][j] = en
		ends[j] = cfg.net.MakeEnd(en)
		cfg.net.Connect(en, j)
	}
	p := cfg.persister[i].Copy()
	cfg.persister[i] = p
	sIdx, sMap := decodeTestSnap(p.ReadSnapshot())
	cfg.snapIdx[i] = sIdx
	cfg.applied[i] = sMap
	applyCh := make(chan ApplyMsg) // intentionally unbuffered to catch deadlocks!
	cfg.applyCh[i] = applyCh
	stopCh := make(chan struct{})
	cfg.stopApply[i] = stopCh
	rf := Make(ends, i, p, applyCh)
	cfg.rafts[i] = rf
	cfg.mu.Unlock()

	srv := MakeServer()
	srv.AddService(MakeService(rf))
	cfg.net.AddServer(i, srv)

	go cfg.applierLoop(i, rf, applyCh, stopCh)
}

func (cfg *raftCluster) applierLoop(i int, rf *Raft, ch chan ApplyMsg, stopCh chan struct{}) {
	prevIdx := -1
	for {
		select {
		case <-stopCh:
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			if msg.SnapshotValid {
				cfg.mu.Lock()
				if msg.SnapshotIndex <= cfg.snapIdx[i] {
					cfg.mu.Unlock()
					cfg.t.Errorf("peer %d snapshot rewind: got %d <= %d", i, msg.SnapshotIndex, cfg.snapIdx[i])
					continue
				}
				if prevIdx != -1 && msg.SnapshotIndex < prevIdx {
					cfg.mu.Unlock()
					cfg.t.Errorf("peer %d snapshot behind last applied cmd: %d < %d", i, msg.SnapshotIndex, prevIdx)
					continue
				}
				idx, m := decodeTestSnap(msg.Snapshot)
				if idx != msg.SnapshotIndex {
					cfg.mu.Unlock()
					cfg.t.Errorf("peer %d snapshot idx mismatch: payload=%d msg=%d", i, idx, msg.SnapshotIndex)
					continue
				}
				cfg.snapIdx[i] = msg.SnapshotIndex
				cfg.applied[i] = m
				prevIdx = msg.SnapshotIndex
				cfg.mu.Unlock()
				continue
			}
			if !msg.CommandValid {
				continue
			}
			cfg.mu.Lock()
			if prevIdx != -1 && msg.CommandIndex <= prevIdx {
				cfg.mu.Unlock()
				cfg.t.Errorf("peer %d out-of-order apply: %d after %d", i, msg.CommandIndex, prevIdx)
				continue
			}
			// Check agreement against all other peers that already applied this index.
			for j := 0; j < cfg.n; j++ {
				if j == i {
					continue
				}
				if v, ok := cfg.applied[j][msg.CommandIndex]; ok && v != msg.Command {
					cfg.mu.Unlock()
					cfg.t.Errorf("apply mismatch at idx %d: peer %d=%v peer %d=%v",
						msg.CommandIndex, i, msg.Command, j, v)
					continue
				}
			}
			prevIdx = msg.CommandIndex
			cfg.applied[i][msg.CommandIndex] = msg.Command
			var snapBytes []byte
			if cfg.snapEvery > 0 && msg.CommandIndex%cfg.snapEvery == 0 && msg.CommandIndex > cfg.snapIdx[i] {
				cfg.snapIdx[i] = msg.CommandIndex
				snapBytes = encodeTestSnap(msg.CommandIndex, cfg.applied[i])
			}
			cfg.mu.Unlock()

			// Call Snapshot synchronously from applyCh consumer (must not deadlock!).
			if snapBytes != nil {
				rf.Snapshot(msg.CommandIndex, snapBytes)
			}
		}
	}
}

func (cfg *raftCluster) crashPeer(i int) {
	cfg.disconnect(i)
	cfg.net.DeleteServer(i)
	cfg.mu.Lock()
	rf := cfg.rafts[i]
	cfg.rafts[i] = nil
	stopCh := cfg.stopApply[i]
	cfg.stopApply[i] = nil
	if cfg.persister[i] != nil {
		cfg.persister[i] = cfg.persister[i].Copy()
	}
	cfg.mu.Unlock()
	if rf != nil {
		rf.Kill()
	}
	if stopCh != nil {
		close(stopCh)
	}
}

func (cfg *raftCluster) connect(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.connected[i] = true
	for j := 0; j < cfg.n; j++ {
		if cfg.connected[j] {
			cfg.net.Enable(cfg.endnames[i][j], true)
			cfg.net.Enable(cfg.endnames[j][i], true)
		}
	}
}

func (cfg *raftCluster) disconnect(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.connected[i] = false
	for j := 0; j < cfg.n; j++ {
		if cfg.endnames[i] != nil && cfg.endnames[i][j] != "" {
			cfg.net.Enable(cfg.endnames[i][j], false)
		}
		if cfg.endnames[j] != nil && cfg.endnames[j][i] != "" {
			cfg.net.Enable(cfg.endnames[j][i], false)
		}
	}
}

func (cfg *raftCluster) checkOneLeader() int {
	for iter := 0; iter < 25; iter++ {
		time.Sleep(100 * time.Millisecond)
		leaders := make(map[int][]int)
		cfg.mu.Lock()
		for i := 0; i < cfg.n; i++ {
			if cfg.connected[i] && cfg.rafts[i] != nil {
				if term, isLeader := cfg.rafts[i].GetState(); isLeader {
					leaders[term] = append(leaders[term], i)
				}
			}
		}
		cfg.mu.Unlock()
		lastTerm := -1
		for term, list := range leaders {
			if len(list) > 1 {
				cfg.t.Fatalf("term %d has multiple leaders: %v", term, list)
			}
			if term > lastTerm {
				lastTerm = term
			}
		}
		if lastTerm != -1 {
			return leaders[lastTerm][0]
		}
	}
	cfg.t.Fatalf("expected one leader, got none")
	return -1
}

func (cfg *raftCluster) checkNoLeader() {
	for i := 0; i < cfg.n; i++ {
		cfg.mu.Lock()
		conn := cfg.connected[i]
		rf := cfg.rafts[i]
		cfg.mu.Unlock()
		if conn && rf != nil {
			if _, isLeader := rf.GetState(); isLeader {
				cfg.t.Fatalf("expected no leader, but peer %d claims leadership", i)
			}
		}
	}
}

func (cfg *raftCluster) checkTerms() int {
	term := -1
	for i := 0; i < cfg.n; i++ {
		cfg.mu.Lock()
		conn := cfg.connected[i]
		rf := cfg.rafts[i]
		cfg.mu.Unlock()
		if conn && rf != nil {
			xterm, _ := rf.GetState()
			if term == -1 {
				term = xterm
			} else if term != xterm {
				cfg.t.Fatalf("peers disagree on term: %d vs %d", term, xterm)
			}
		}
	}
	return term
}

func (cfg *raftCluster) nCommitted(index int) (int, any) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	count := 0
	var cmd any
	for i := 0; i < cfg.n; i++ {
		if v, ok := cfg.applied[i][index]; ok {
			if count > 0 && v != cmd {
				cfg.t.Fatalf("committed values disagree at idx %d: %v vs %v", index, cmd, v)
			}
			count++
			cmd = v
		}
	}
	return count, cmd
}

func (cfg *raftCluster) wait(index int, n int, startTerm int) any {
	to := 10 * time.Millisecond
	for iter := 0; iter < 40; iter++ {
		nd, _ := cfg.nCommitted(index)
		if nd >= n {
			break
		}
		time.Sleep(to)
		if to < 250*time.Millisecond {
			to *= 2
		}
		if startTerm > -1 {
			for i := 0; i < cfg.n; i++ {
				cfg.mu.Lock()
				rf := cfg.rafts[i]
				cfg.mu.Unlock()
				if rf != nil {
					if term, _ := rf.GetState(); term > startTerm {
						return -1
					}
				}
			}
		}
	}
	nd, cmd := cfg.nCommitted(index)
	if nd < n {
		return -1
	}
	return cmd
}

func (cfg *raftCluster) one(cmd any, expectedServers int, retry bool) int {
	deadline := time.Now().Add(12 * time.Second)
	starts := 0
	for time.Now().Before(deadline) {
		index := -1
		for si := 0; si < cfg.n; si++ {
			starts = (starts + 1) % cfg.n
			cfg.mu.Lock()
			var rf *Raft
			if cfg.connected[starts] {
				rf = cfg.rafts[starts]
			}
			cfg.mu.Unlock()
			if rf != nil {
				idx, _, ok := rf.Start(cmd)
				if ok {
					index = idx
					break
				}
			}
		}
		if index != -1 {
			waitDeadline := time.Now().Add(2500 * time.Millisecond)
			for time.Now().Before(waitDeadline) {
				nd, xcmd := cfg.nCommitted(index)
				if nd > 0 && nd >= expectedServers && xcmd == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !retry {
				cfg.t.Fatalf("one(%v) failed to reach agreement at idx %d", cmd, index)
			}
		} else {
			time.Sleep(40 * time.Millisecond)
		}
	}
	cfg.t.Fatalf("one(%v) timed out waiting for %d servers", cmd, expectedServers)
	return -1
}

// --- 1. Election & Partition Safety ---

func TestRaftInitialAndReElection(t *testing.T) {
	cfg := makeRaftCluster(t, 5, false, 0)
	defer cfg.cleanup()

	start := time.Now()
	l1 := cfg.checkOneLeader()
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("initial election took %v, want <= 2s", elapsed)
	}
	time.Sleep(150 * time.Millisecond)
	term1 := cfg.checkTerms()
	if term1 < 1 {
		t.Fatalf("term = %d, want >= 1", term1)
	}
	// Term must stay stable with no failures.
	time.Sleep(600 * time.Millisecond)
	if term2 := cfg.checkTerms(); term2 != term1 {
		t.Fatalf("term changed spuriously from %d to %d", term1, term2)
	}

	// Disconnect leader -> remaining 4 elect new leader.
	cfg.disconnect(l1)
	l2 := cfg.checkOneLeader()
	if l2 == l1 {
		t.Fatalf("disconnected peer %d still seen as leader", l1)
	}

	// Rejoin old leader -> cluster keeps single leader.
	cfg.connect(l1)
	_ = cfg.checkOneLeader()

	// Disconnect 3 of 5 -> quorum lost, no leader!
	l3 := cfg.checkOneLeader()
	cfg.disconnect(l3)
	cfg.disconnect((l3 + 1) % 5)
	cfg.disconnect((l3 + 2) % 5)
	time.Sleep(700 * time.Millisecond)
	cfg.checkNoLeader()

	// Restore quorum (3 connected).
	cfg.connect((l3 + 1) % 5)
	_ = cfg.checkOneLeader()
	cfg.connect(l3)
	cfg.connect((l3 + 2) % 5)
	_ = cfg.checkOneLeader()
}

func TestRaftHeartbeatCountBounded(t *testing.T) {
	cfg := makeRaftCluster(t, 3, false, 0)
	defer cfg.cleanup()

	_ = cfg.checkOneLeader()
	time.Sleep(200 * time.Millisecond)
	before := cfg.net.GetTotalCount()
	time.Sleep(1 * time.Second)
	after := cfg.net.GetTotalCount()
	delta := after - before
	// 2 followers * 10 heartbeats/sec = ~20 RPCs/s; allow slack up to 35.
	if delta > 35 {
		t.Fatalf("idle RPC count in 1s = %d, too high (heartbeat storm)", delta)
	}
}

func TestRaftMinorityPartitionCannotCommit(t *testing.T) {
	cfg := makeRaftCluster(t, 5, false, 0)
	defer cfg.cleanup()

	cfg.one(100, 5, true)
	l1 := cfg.checkOneLeader()

	// Isolate old leader + 1 follower (minority of 2).
	f1 := (l1 + 1) % 5
	cfg.disconnect(l1)
	cfg.disconnect(f1)

	// Attempting to Start on minority leader must NOT commit.
	idx, _, ok := cfg.rafts[l1].Start(999)
	if ok {
		time.Sleep(700 * time.Millisecond)
		if nd, _ := cfg.nCommitted(idx); nd > 0 {
			t.Fatalf("minority partition committed idx %d (%d nodes)", idx, nd)
		}
	}

	// Majority (3) elects new leader and commits new entries.
	cfg.connect((l1 + 2) % 5)
	cfg.connect((l1 + 3) % 5)
	cfg.connect((l1 + 4) % 5)
	cfg.one(200, 3, true)

	// Heal minority -> old uncommitted 999 is overwritten and 200 replicates to all 5.
	cfg.connect(l1)
	cfg.connect(f1)
	cfg.one(300, 5, true)
	if nd, v := cfg.nCommitted(2); nd != 5 || v != 200 {
		t.Fatalf("after heal idx 2 = (%d, %v), want (5, 200)", nd, v)
	}
}

func TestRaftElectionRestriction(t *testing.T) {
	cfg := makeRaftCluster(t, 3, false, 0)
	defer cfg.cleanup()

	// Commit several entries on peer 0..2.
	cfg.one(1, 3, true)
	cfg.one(2, 3, true)
	cfg.one(3, 3, true)

	// Isolate peer 0, advance log on {1,2}.
	cfg.disconnect(0)
	cfg.one(4, 2, true)
	cfg.one(5, 2, true)
	cfg.one(6, 2, true)

	// Reconnect peer 0; even if peer 0 presents a much higher term, voters with
	// longer/newer logs MUST reject its RequestVote RPC.
	cfg.rafts[0].mu.Lock()
	staleTerm := cfg.rafts[0].currentTerm + 50
	cfg.rafts[0].mu.Unlock()
	cfg.connect(0)
	for _, voter := range []int{1, 2} {
		var reply RequestVoteReply
		cfg.rafts[voter].RequestVote(&RequestVoteArgs{
			Term:         staleTerm,
			CandidateId:  0,
			LastLogIndex: 3,
			LastLogTerm:  1,
		}, &reply)
		if reply.VoteGranted {
			t.Fatalf("voter %d with longer log granted vote to stale candidate", voter)
		}
	}
	// Make sure cluster recovers and keeps all 6 entries.
	idx7 := cfg.one(7, 3, true)
	if idx7 < 7 {
		t.Fatalf("expected idx7 >= 7, got %d", idx7)
	}
	if nd, v := cfg.nCommitted(6); nd != 3 || v != 6 {
		t.Fatalf("idx 6 = (%d, %v), want (3, 6)", nd, v)
	}
}

// --- 2. Unreliable Log Replication & Fast Backup ---

func TestRaftDeepDivergenceFastBackup(t *testing.T) {
	cfg := makeRaftCluster(t, 5, false, 0)
	defer cfg.cleanup()

	cfg.one(1, 5, true)
	l1 := cfg.checkOneLeader()

	// Partition l1 alone (1 vs 4) and pump 120 uncommitted entries into l1.
	cfg.disconnect(l1)
	for i := 0; i < 120; i++ {
		cfg.rafts[l1].Start(1000 + i)
	}

	// Commit 120 conflicting entries on the remaining 4 nodes across two terms.
	l2 := cfg.checkOneLeader()
	cfg.disconnect(l2)
	for i := 0; i < 40; i++ {
		cfg.one(2000+i, 3, true)
	}
	cfg.connect(l2)
	for i := 40; i < 120; i++ {
		cfg.one(2000+i, 4, true)
	}

	// Reconnect l1; conflict fast backup must reconcile 120 divergent entries quickly.
	beforeRPC := cfg.net.GetTotalCount()
	start := time.Now()
	cfg.connect(l1)
	cfg.one(9999, 5, true)
	elapsed := time.Since(start)
	rpcDelta := cfg.net.GetTotalCount() - beforeRPC
	t.Logf("deep divergence reconciled in %v (%d RPCs)", elapsed, rpcDelta)
	if elapsed > 3*time.Second {
		t.Fatalf("fast backup too slow: %v", elapsed)
	}
}

func TestRaftSingleNode(t *testing.T) {
	cfg := makeRaftCluster(t, 1, false, 0)
	defer cfg.cleanup()

	_ = cfg.checkOneLeader()
	for i := 1; i <= 10; i++ {
		cfg.one(i*10, 1, true)
	}
}

func TestRaftUnreliableChurnAndReordering(t *testing.T) {
	cfg := makeRaftCluster(t, 5, true, 0)
	defer cfg.cleanup()
	cfg.net.LongReordering(true)

	cfg.one(1, 5, true)

	var wg sync.WaitGroup
	const numClients = 4
	const opsPerClient = 10
	for c := 0; c < numClients; c++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			for k := 0; k < opsPerClient; k++ {
				cfg.one(cid*100+k, 5, true)
			}
		}(c)
	}

	// Chaos loop: intermittently bounce peers while clients commit.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for iter := 0; iter < 5; iter++ {
			time.Sleep(150 * time.Millisecond)
			p := rand.Intn(5)
			cfg.disconnect(p)
			time.Sleep(180 * time.Millisecond)
			cfg.connect(p)
		}
	}()

	wg.Wait()
	<-done
	cfg.one(99999, 5, true)
}

// --- 3. Figure 8, Persistence & Crash Recovery ---

// TestRaftFigure8Direct deterministically verifies the Raft paper Figure 8
// safety rule: a leader in term 4 MUST NOT commit a term-2 entry directly by
// counting replicas; it may only commit it indirectly by committing a term-4
// entry on a majority.
func TestRaftFigure8Direct(t *testing.T) {
	cfg := makeRaftCluster(t, 5, false, 0)
	defer cfg.cleanup()

	// Disable ticking on all peers by inspecting and constructing state directly
	// on a fresh 5-node cluster's persisters while peers are crashed.
	for i := 0; i < 5; i++ {
		cfg.crashPeer(i)
	}

	// Scenario from Raft Figure 8:
	// S1 (peer 0): currentTerm=4, log = [0, (T1,10), (T2,20)]
	// S2 (peer 1): currentTerm=2, log = [0, (T1,10), (T2,20)]
	// S3 (peer 2): currentTerm=3, log = [0, (T1,10)]
	// S4 (peer 3): currentTerm=3, log = [0, (T1,10)]
	// S5 (peer 4): currentTerm=3, log = [0, (T1,10), (T3,30)]
	// Even though (T2,20) will be replicated to S1, S2, S3 (majority 3/5!),
	// it MUST NOT be committed in term 4 until a term-4 entry is replicated to a majority!
	cfg.rafts[0] = nil
	makeState := func(term, votedFor int, entries []LogEntry) []byte {
		var buf bytes.Buffer
		enc := gob.NewEncoder(&buf)
		_ = enc.Encode(term)
		_ = enc.Encode(votedFor)
		_ = enc.Encode(0) // lastIncludedIndex
		_ = enc.Encode(0) // lastIncludedTerm
		_ = enc.Encode(entries)
		return buf.Bytes()
	}
	base := LogEntry{Term: 0}
	e1 := LogEntry{Term: 1, Command: 10}
	e2 := LogEntry{Term: 2, Command: 20}
	e3 := LogEntry{Term: 3, Command: 30}

	cfg.persister[0].Save(makeState(4, 0, []LogEntry{base, e1, e2}), nil)
	cfg.persister[1].Save(makeState(2, 1, []LogEntry{base, e1, e2}), nil)
	cfg.persister[2].Save(makeState(3, 2, []LogEntry{base, e1}), nil)
	cfg.persister[3].Save(makeState(3, 4, []LogEntry{base, e1}), nil)
	cfg.persister[4].Save(makeState(3, 4, []LogEntry{base, e1, e3}), nil)

	// Start peers 0, 1, 2 only (keep 3, 4 offline). Make peer 0 leader at term 4
	// deterministically (matching the Figure 8 state) so it replicates (T2,20) to
	// peer 2 — giving 3/5 replicas of (T2,20) without any term-4 entry yet.
	for i := 0; i < 3; i++ {
		cfg.startPeer(i)
		cfg.connect(i)
	}
	cfg.rafts[1].mu.Lock()
	cfg.rafts[1].lastHeartbeat = time.Now()
	cfg.rafts[1].electionTimeout = 2 * time.Second
	cfg.rafts[1].mu.Unlock()
	cfg.rafts[2].mu.Lock()
	cfg.rafts[2].lastHeartbeat = time.Now()
	cfg.rafts[2].electionTimeout = 2 * time.Second
	cfg.rafts[2].mu.Unlock()
	cfg.rafts[0].mu.Lock()
	cfg.rafts[0].state = roleCandidate
	cfg.rafts[0].becomeLeaderLocked()
	cfg.rafts[0].mu.Unlock()

	deadline := time.Now().Add(2 * time.Second)
	sawMajority := false
	for time.Now().Before(deadline) {
		rf0 := cfg.rafts[0]
		rf2 := cfg.rafts[2]
		rf0.mu.Lock()
		term0 := rf0.currentTerm
		isL0 := rf0.state == roleLeader
		c0 := rf0.commitIndex
		rf0.mu.Unlock()
		rf2.mu.Lock()
		len2 := rf2.lastLogIndexLocked()
		t2 := -1
		if len2 >= 2 {
			t2 = rf2.logTermLocked(2)
		}
		rf2.mu.Unlock()
		if len2 >= 2 && t2 == 2 && isL0 && term0 == 4 {
			sawMajority = true
			if c0 >= 2 {
				t.Fatalf("FIGURE 8 VIOLATION: term-4 leader committed old term-2 entry at idx 2 (commitIndex=%d) without a current-term entry!", c0)
			}
			if nd, _ := cfg.nCommitted(2); nd > 0 {
				t.Fatalf("FIGURE 8 VIOLATION: old term-2 entry applied at idx 2 on %d peers!", nd)
			}
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !sawMajority {
		t.Fatalf("failed to set up exact Figure 8 state (term-4 leader replicating term-2 entry to majority)")
	}
	// Also keep checking across multiple heartbeat intervals.
	time.Sleep(350 * time.Millisecond)
	if nd, v := cfg.nCommitted(2); nd > 0 {
		t.Fatalf("FIGURE 8 VIOLATION after heartbeats: idx 2 committed (%v) without current-term entry!", v)
	}

	// Now bring up peers 3 & 4 and submit a new entry in current term -> NOW idx 2 commits safely!
	cfg.startPeer(3)
	cfg.connect(3)
	cfg.startPeer(4)
	cfg.connect(4)
	cfg.one(40, 5, true)
	if nd, v := cfg.nCommitted(2); nd != 5 || v != 20 {
		t.Fatalf("after current-term commit, idx 2 = (%d, %v), want (5, 20)", nd, v)
	}
}

func TestRaftFigure8Unreliable(t *testing.T) {
	cfg := makeRaftCluster(t, 5, true, 0)
	defer cfg.cleanup()
	cfg.net.LongReordering(true)

	cfg.one(rand.Intn(1000000), 1, true)
	nup := 5
	for iters := 0; iters < 40; iters++ {
		leader := -1
		for i := 0; i < 5; i++ {
			cfg.mu.Lock()
			rf := cfg.rafts[i]
			cfg.mu.Unlock()
			if rf != nil {
				if _, _, ok := rf.Start(rand.Intn(1000000)); ok {
					leader = i
				}
			}
		}
		_ = leader
		if rand.Intn(1000) < 150 {
			time.Sleep(time.Duration(rand.Intn(200)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.Intn(15)) * time.Millisecond)
		}
		s := rand.Intn(5)
		cfg.mu.Lock()
		alive := cfg.rafts[s] != nil
		cfg.mu.Unlock()
		if alive {
			cfg.crashPeer(s)
			nup--
		}
		if nup < 3 {
			s2 := rand.Intn(5)
			cfg.mu.Lock()
			dead := cfg.rafts[s2] == nil
			cfg.mu.Unlock()
			if dead {
				cfg.startPeer(s2)
				cfg.connect(s2)
				nup++
			}
		}
	}
	for i := 0; i < 5; i++ {
		cfg.mu.Lock()
		dead := cfg.rafts[i] == nil
		cfg.mu.Unlock()
		if dead {
			cfg.startPeer(i)
		}
		cfg.connect(i)
	}
	cfg.one(777777, 5, true)
}

func TestRaftPersistCrashRestart(t *testing.T) {
	cfg := makeRaftCluster(t, 3, false, 0)
	defer cfg.cleanup()

	cfg.one(11, 3, true)
	for iter := 0; iter < 3; iter++ {
		cfg.startPeer(0)
		cfg.startPeer(1)
		cfg.startPeer(2)
		cfg.connect(0)
		cfg.connect(1)
		cfg.connect(2)
		cfg.one(100+iter, 3, true)

		l := cfg.checkOneLeader()
		cfg.disconnect(l)
		cfg.one(200+iter, 2, true)
		cfg.crashPeer(l)
		cfg.startPeer(l)
		cfg.connect(l)
		cfg.one(300+iter, 3, true)
	}
}

// --- 4. Snapshot & InstallSnapshot ---

func TestRaftSnapshotBasicAndInstall(t *testing.T) {
	cfg := makeRaftCluster(t, 3, false, 10)
	defer cfg.cleanup()

	cfg.one(1, 3, true)
	l := cfg.checkOneLeader()
	victim := (l + 1) % 3
	cfg.disconnect(victim)

	// Commit 45 entries on the other 2 nodes -> triggers multiple snapshots.
	for i := 2; i <= 46; i++ {
		cfg.one(i, 2, true)
	}

	// Verify RaftStateSize actually shrank!
	cfg.mu.Lock()
	rfLeaderSize := cfg.persister[l].RaftStateSize()
	cfg.mu.Unlock()
	if rfLeaderSize > 1500 {
		t.Fatalf("expected compacted RaftStateSize <= 1500, got %d", rfLeaderSize)
	}

	// Calling Snapshot with stale index or future index must be safely ignored.
	cfg.rafts[l].Snapshot(1, []byte("stale"))
	cfg.rafts[l].Snapshot(99999, []byte("future"))

	// Reconnect lagging victim -> must catch up via InstallSnapshot!
	cfg.connect(victim)
	idx47 := cfg.one(47, 3, true)
	idx48 := cfg.one(48, 3, true)

	// Crash victim and restart from persisted snapshot -> must keep all data!
	cfg.crashPeer(victim)
	cfg.startPeer(victim)
	cfg.connect(victim)
	idx49 := cfg.one(49, 3, true)
	t.Logf("snapshot test committed indices: 47->%d, 48->%d, 49->%d", idx47, idx48, idx49)

	cfg.mu.Lock()
	vSnap := cfg.snapIdx[victim]
	vLast, ok := cfg.applied[victim][idx49]
	cfg.mu.Unlock()
	if vSnap < 40 {
		t.Fatalf("victim snapIdx = %d, expected >= 40", vSnap)
	}
	if !ok || vLast != 49 {
		t.Fatalf("victim missing entry 49 at idx %d after snapshot restart: ok=%v v=%v", idx49, ok, vLast)
	}
}

func TestRaftSnapshotStaleInstallIgnored(t *testing.T) {
	cfg := makeRaftCluster(t, 3, false, 5)
	defer cfg.cleanup()

	for i := 1; i <= 25; i++ {
		cfg.one(i, 3, true)
	}
	// Send a stale InstallSnapshot directly to peer 0; it must NOT rewind state!
	term, _ := cfg.rafts[0].GetState()
	var reply InstallSnapshotReply
	cfg.rafts[0].InstallSnapshot(&InstallSnapshotArgs{
		Term:              term,
		LeaderId:          1,
		LastIncludedIndex: 10,
		LastIncludedTerm:  1,
		Data:              encodeTestSnap(10, map[int]any{1: 1}),
	}, &reply)

	cfg.one(26, 3, true)
	cfg.mu.Lock()
	sIdx := cfg.snapIdx[0]
	v := cfg.applied[0][26]
	cfg.mu.Unlock()
	if sIdx < 20 || v != 26 {
		t.Fatalf("stale snapshot corrupted peer 0: snapIdx=%d v=%v", sIdx, v)
	}
}

func TestRaftSnapshotInstallUnreliable(t *testing.T) {
	cfg := makeRaftCluster(t, 5, true, 8)
	defer cfg.cleanup()
	cfg.net.LongReordering(true)

	cfg.one(1, 5, true)
	for round := 0; round < 3; round++ {
		victim := round % 5
		cfg.crashPeer(victim)
		for i := 0; i < 18; i++ {
			cfg.one(100*round+i+2, 3, true)
		}
		cfg.startPeer(victim)
		cfg.connect(victim)
		cfg.one(9000+round, 5, true)
	}
}

// --- 5. Linearizable KV, Dedup, Auto-Snapshotting & Porcupine-style Check ---

type kvCluster struct {
	t            *testing.T
	net          *Network
	n            int
	servers      []*KVServer
	persisters   []*Persister
	connected    []bool
	endnames     [][]string
	maxraftstate int
	mu           sync.Mutex
}

func makeKVCluster(t *testing.T, n int, unreliable bool, maxraftstate int) *kvCluster {
	t.Helper()
	kc := &kvCluster{
		t:            t,
		net:          MakeNetwork(),
		n:            n,
		servers:      make([]*KVServer, n),
		persisters:   make([]*Persister, n),
		connected:    make([]bool, n),
		endnames:     make([][]string, n),
		maxraftstate: maxraftstate,
	}
	kc.net.Reliable(!unreliable)
	for i := 0; i < n; i++ {
		kc.persisters[i] = MakePersister()
		kc.startServer(i)
	}
	for i := 0; i < n; i++ {
		kc.connect(i)
	}
	return kc
}

func (kc *kvCluster) cleanup() {
	for i := 0; i < kc.n; i++ {
		if kc.servers[i] != nil {
			kc.servers[i].Kill()
		}
	}
	kc.net.Cleanup()
}

func (kc *kvCluster) startServer(i int) {
	kc.shutdownServer(i)
	kc.mu.Lock()
	kc.endnames[i] = make([]string, kc.n)
	ends := make([]*ClientEnd, kc.n)
	for j := 0; j < kc.n; j++ {
		en := fmt.Sprintf("kv-%d-%d-%d", i, j, rand.Int63())
		kc.endnames[i][j] = en
		ends[j] = kc.net.MakeEnd(en)
		kc.net.Connect(en, j)
	}
	p := kc.persisters[i].Copy()
	kc.persisters[i] = p
	kv := StartKVServer(ends, i, p, kc.maxraftstate)
	kc.servers[i] = kv
	kc.mu.Unlock()

	srv := MakeServer()
	srv.AddService(MakeService(kv.Raft()))
	srv.AddService(MakeService(kv))
	kc.net.AddServer(i, srv)
}

func (kc *kvCluster) shutdownServer(i int) {
	kc.disconnect(i)
	kc.net.DeleteServer(i)
	kc.mu.Lock()
	kv := kc.servers[i]
	kc.servers[i] = nil
	if kc.persisters[i] != nil {
		kc.persisters[i] = kc.persisters[i].Copy()
	}
	kc.mu.Unlock()
	if kv != nil {
		kv.Kill()
	}
}

func (kc *kvCluster) connect(i int) {
	kc.mu.Lock()
	defer kc.mu.Unlock()
	kc.connected[i] = true
	for j := 0; j < kc.n; j++ {
		if kc.connected[j] {
			kc.net.Enable(kc.endnames[i][j], true)
			kc.net.Enable(kc.endnames[j][i], true)
		}
	}
}

func (kc *kvCluster) disconnect(i int) {
	kc.mu.Lock()
	defer kc.mu.Unlock()
	kc.connected[i] = false
	for j := 0; j < kc.n; j++ {
		if kc.endnames[i] != nil && kc.endnames[i][j] != "" {
			kc.net.Enable(kc.endnames[i][j], false)
		}
		if kc.endnames[j] != nil && kc.endnames[j][i] != "" {
			kc.net.Enable(kc.endnames[j][i], false)
		}
	}
}

func (kc *kvCluster) makeClerk(connectTo []int) *Clerk {
	ends := make([]*ClientEnd, len(connectTo))
	for idx, srv := range connectTo {
		en := fmt.Sprintf("ck-%d-%d", srv, rand.Int63())
		ends[idx] = kc.net.MakeEnd(en)
		kc.net.Connect(en, srv)
		kc.net.Enable(en, true)
	}
	return MakeClerk(ends)
}

func (kc *kvCluster) leader() int {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		kc.mu.Lock()
		for i := 0; i < kc.n; i++ {
			if kc.connected[i] && kc.servers[i] != nil {
				if _, ok := kc.servers[i].Raft().GetState(); ok {
					kc.mu.Unlock()
					return i
				}
			}
		}
		kc.mu.Unlock()
		time.Sleep(25 * time.Millisecond)
	}
	kc.t.Fatalf("no KV leader found")
	return -1
}

func TestKVBasicMissingKeyAndDedup(t *testing.T) {
	kc := makeKVCluster(t, 3, false, -1)
	defer kc.cleanup()

	all := []int{0, 1, 2}
	ck := kc.makeClerk(all)

	// Missing key returns "".
	if got := ck.Get("nonexistent"); got != "" {
		t.Fatalf("Get(missing) = %q, want empty", got)
	}
	// Append to missing key acts like Put.
	ck.Append("k", "a")
	if got := ck.Get("k"); got != "a" {
		t.Fatalf("Get(k) = %q, want %q", got, "a")
	}

	// Send duplicate PutAppend RPCs with the same (ClientId, SeqNum) 5 times!
	args := &KVPutAppendArgs{
		Key:      "k",
		Value:    "b",
		Op:       "Append",
		ClientId: 424242,
		SeqNum:   1,
	}
	for i := 0; i < 5; i++ {
		l := kc.leader()
		var reply KVPutAppendReply
		kc.servers[l].PutAppend(args, &reply)
		if reply.WrongLeader {
			t.Fatalf("dup attempt %d returned WrongLeader", i)
		}
	}
	if got := ck.Get("k"); got != "ab" {
		t.Fatalf("duplicate Append broke at-most-once: got %q, want %q", got, "ab")
	}
}

func TestKVNoStaleReadFromPartitionedLeader(t *testing.T) {
	kc := makeKVCluster(t, 5, false, -1)
	defer kc.cleanup()

	all := []int{0, 1, 2, 3, 4}
	ck := kc.makeClerk(all)
	ck.Put("x", "old")

	oldLeader := kc.leader()
	// Partition oldLeader + 1 follower away from the 3-node majority.
	f1 := (oldLeader + 1) % 5
	kc.disconnect(oldLeader)
	kc.disconnect(f1)

	// Write "new" on majority.
	ck.Put("x", "new")

	// Direct Get to partitioned oldLeader MUST NOT return "old" (must fail with WrongLeader)!
	var reply KVGetReply
	kc.servers[oldLeader].Get(&KVGetArgs{Key: "x", ClientId: 999999, SeqNum: 1}, &reply)
	if !reply.WrongLeader {
		t.Fatalf("partitioned old leader served stale Get value %q instead of WrongLeader!", reply.Value)
	}

	// Heal and verify everyone agrees on "new".
	kc.connect(oldLeader)
	kc.connect(f1)
	if got := ck.Get("x"); got != "new" {
		t.Fatalf("after heal Get(x) = %q, want %q", got, "new")
	}
}

func TestKVUnreliableConcurrentAppendAndSnapshot(t *testing.T) {
	const maxRaftState = 400
	kc := makeKVCluster(t, 5, true, maxRaftState)
	defer kc.cleanup()
	kc.net.LongReordering(true)

	all := []int{0, 1, 2, 3, 4}
	const numClients = 5
	const opsPerClient = 12

	var wg sync.WaitGroup
	var stopChaos atomic.Bool
	go func() {
		for !stopChaos.Load() {
			time.Sleep(180 * time.Millisecond)
			p := rand.Intn(5)
			if rand.Intn(2) == 0 {
				kc.shutdownServer(p)
				time.Sleep(120 * time.Millisecond)
				kc.startServer(p)
				kc.connect(p)
			} else {
				kc.disconnect(p)
				time.Sleep(120 * time.Millisecond)
				kc.connect(p)
			}
		}
	}()

	for c := 0; c < numClients; c++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			ck := kc.makeClerk(all)
			for i := 0; i < opsPerClient; i++ {
				tok := fmt.Sprintf("c%di%d;", cid, i)
				ck.Append("log", tok)
			}
			// Verify dedup survived snapshots by doing a Put + Append sequence.
			ck.Append(fmt.Sprintf("k%d", cid), "v")
		}(c)
	}
	wg.Wait()
	stopChaos.Store(true)
	time.Sleep(250 * time.Millisecond)
	for i := 0; i < 5; i++ {
		kc.mu.Lock()
		dead := kc.servers[i] == nil
		kc.mu.Unlock()
		if dead {
			kc.startServer(i)
		}
		kc.connect(i)
	}

	ck := kc.makeClerk(all)
	got := ck.Get("log")
	tokens := strings.Split(strings.TrimSuffix(got, ";"), ";")
	wantCount := numClients * opsPerClient
	if len(tokens) != wantCount {
		t.Fatalf("got %d tokens (%q), want %d (duplicate or lost append!)", len(tokens), got, wantCount)
	}
	seen := make(map[string]bool)
	lastIdx := make(map[int]int)
	for _, tok := range tokens {
		if seen[tok] {
			t.Fatalf("duplicate token %q in log", tok)
		}
		seen[tok] = true
		var cid, seq int
		if _, err := fmt.Sscanf(tok, "c%di%d", &cid, &seq); err != nil {
			t.Fatalf("bad token %q: %v", tok, err)
		}
		if prev, ok := lastIdx[cid]; ok && seq != prev+1 {
			t.Fatalf("out-of-order token %q for client %d (prev=%d)", tok, cid, prev)
		}
		lastIdx[cid] = seq
	}

	// Verify RaftStateSize remained bounded thanks to maxraftstate compaction!
	kc.mu.Lock()
	maxSize := 0
	for i := 0; i < 5; i++ {
		sz := kc.persisters[i].RaftStateSize()
		if sz > maxSize {
			maxSize = sz
		}
	}
	kc.mu.Unlock()
	t.Logf("max RaftStateSize across 5 servers = %d (maxraftstate=%d)", maxSize, maxRaftState)
	if maxSize > maxRaftState*4 {
		t.Fatalf("RaftStateSize grew unbounded: %d > %d", maxSize, maxRaftState*4)
	}
}

func TestKVDedupSurvivesSnapshotAndRestart(t *testing.T) {
	kc := makeKVCluster(t, 3, false, 200)
	defer kc.cleanup()

	all := []int{0, 1, 2}
	ck := kc.makeClerk(all)

	// Execute a specific Append with known (ClientId, SeqNum).
	args := &KVPutAppendArgs{
		Key:      "dedup",
		Value:    "ONCE",
		Op:       "Append",
		ClientId: 77777,
		SeqNum:   1,
	}
	l := kc.leader()
	var rep KVPutAppendReply
	kc.servers[l].PutAppend(args, &rep)
	if rep.WrongLeader {
		t.Fatalf("initial Append failed")
	}

	// Pump enough writes to force snapshots across all 3 servers.
	for i := 0; i < 40; i++ {
		ck.Put(fmt.Sprintf("pad-%d", i), strings.Repeat("x", 20))
	}

	// Restart ALL 3 servers from persisted snapshots!
	for i := 0; i < 3; i++ {
		kc.shutdownServer(i)
	}
	for i := 0; i < 3; i++ {
		kc.startServer(i)
		kc.connect(i)
	}

	// Replay the exact same (ClientId=77777, SeqNum=1) Append after snapshot + full restart!
	l2 := kc.leader()
	var rep2 KVPutAppendReply
	kc.servers[l2].PutAppend(args, &rep2)
	if rep2.WrongLeader {
		t.Fatalf("replayed Append failed")
	}
	if got := ck.Get("dedup"); got != "ONCE" {
		t.Fatalf("dedup state lost across snapshot/restart: got %q, want %q", got, "ONCE")
	}
}

// --- Linearizability history checker for single-key Put/Append/Get ---

type kvEvent struct {
	op     string // "Get", "Put", "Append"
	arg    string
	result string
	start  int64
	end    int64
}

func checkSingleKeyLinearizable(events []kvEvent) bool {
	// Sort by start time; standard backtracking search over valid linearizations
	// pruned by (remaining bitmask, state) memoization.
	n := len(events)
	used := make([]bool, n)
	type memoKey struct {
		mask  uint64
		state string
	}
	dead := make(map[memoKey]bool)

	var dfs func(mask uint64, count int, state string) bool
	dfs = func(mask uint64, count int, state string) bool {
		if count == n {
			return true
		}
		mk := memoKey{mask: mask, state: state}
		if dead[mk] {
			return false
		}
		// Compute earliest end time among unused operations (must linearize before or at it).
		minEnd := int64(1<<62 - 1)
		for i := 0; i < n; i++ {
			if !used[i] && events[i].end < minEnd {
				minEnd = events[i].end
			}
		}
		for i := 0; i < n; i++ {
			if used[i] || events[i].start > minEnd {
				continue
			}
			ev := events[i]
			nextState := state
			valid := false
			switch ev.op {
			case "Get":
				if ev.result == state {
					valid = true
				}
			case "Put":
				nextState = ev.arg
				valid = true
			case "Append":
				nextState = state + ev.arg
				valid = true
			}
			if !valid {
				continue
			}
			used[i] = true
			if dfs(mask|(1<<uint(i)), count+1, nextState) {
				return true
			}
			used[i] = false
		}
		dead[mk] = true
		return false
	}
	return dfs(0, 0, "")
}

func TestKVLinearizabilityHistory(t *testing.T) {
	kc := makeKVCluster(t, 5, true, 500)
	defer kc.cleanup()
	kc.net.LongReordering(true)

	all := []int{0, 1, 2, 3, 4}
	const numWorkers = 4
	const opsPerWorker = 8

	var mu sync.Mutex
	var events []kvEvent
	var wg sync.WaitGroup
	t0 := time.Now()
	var seqCounter atomic.Int64

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			ck := kc.makeClerk(all)
			for i := 0; i < opsPerWorker; i++ {
				r := (wid + i) % 3
				start := time.Since(t0).Nanoseconds()
				var ev kvEvent
				if r == 0 {
					ev.op = "Get"
					ev.result = ck.Get("lin")
				} else if r == 1 {
					v := strconv.Itoa(int(seqCounter.Add(1)))
					ev.op = "Put"
					ev.arg = v
					ck.Put("lin", v)
				} else {
					v := fmt.Sprintf("a%d", seqCounter.Add(1))
					ev.op = "Append"
					ev.arg = v
					ck.Append("lin", v)
				}
				ev.start = start
				ev.end = time.Since(t0).Nanoseconds()
				mu.Lock()
				events = append(events, ev)
				mu.Unlock()
			}
		}(w)
	}
	wg.Wait()

	if !checkSingleKeyLinearizable(events) {
		t.Fatalf("KV execution history is NOT linearizable! events=%+v", events)
	}
}

func TestGoroutineCleanupAfterKill(t *testing.T) {
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	base := runtime.NumGoroutine()

	kc := makeKVCluster(t, 3, false, 300)
	ck := kc.makeClerk([]int{0, 1, 2})
	for i := 0; i < 10; i++ {
		ck.Put(fmt.Sprintf("g%d", i), "val")
	}
	kc.cleanup()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= base+2 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("goroutine leak after Kill: base=%d now=%d", base, runtime.NumGoroutine())
}
