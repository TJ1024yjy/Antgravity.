package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// ============================================================================
// Raft Test Harness
// ============================================================================

type raftTestCluster struct {
	mu           sync.Mutex
	t            *testing.T
	net          *Network
	n            int
	rafts        []*Raft
	persisters   []*Persister
	connected    []bool
	endnames     [][]string
	logs         []map[int]any
	lastApplied  []int
	maxIndex     int
	snapInterval int
	applyErr     string
	done         chan struct{}
}

func makeRaftCluster(t *testing.T, n int, unreliable bool, snapInterval int) *raftTestCluster {
	t.Helper()
	rc := &raftTestCluster{
		t:            t,
		net:          MakeNetwork(),
		n:            n,
		rafts:        make([]*Raft, n),
		persisters:   make([]*Persister, n),
		connected:    make([]bool, n),
		endnames:     make([][]string, n),
		logs:         make([]map[int]any, n),
		lastApplied:  make([]int, n),
		snapInterval: snapInterval,
		done:         make(chan struct{}),
	}
	rc.net.Reliable(!unreliable)

	for i := 0; i < n; i++ {
		rc.logs[i] = make(map[int]any)
		rc.persisters[i] = MakePersister()
		rc.startPeer(i)
	}
	for i := 0; i < n; i++ {
		rc.connect(i)
	}
	return rc
}

func (rc *raftTestCluster) cleanup() {
	select {
	case <-rc.done:
	default:
		close(rc.done)
	}
	rc.mu.Lock()
	rafts := make([]*Raft, len(rc.rafts))
	copy(rafts, rc.rafts)
	rc.mu.Unlock()
	for _, rf := range rafts {
		if rf != nil {
			rf.Kill()
		}
	}
	rc.net.Cleanup()
}

func (rc *raftTestCluster) startPeer(i int) {
	rc.crashPeer(i)

	rc.mu.Lock()
	rc.endnames[i] = make([]string, rc.n)
	ends := make([]*ClientEnd, rc.n)
	for j := 0; j < rc.n; j++ {
		en := fmt.Sprintf("rf-%d-%d-%d", i, j, rand.Int63())
		rc.endnames[i][j] = en
		ends[j] = rc.net.MakeEnd(en)
		rc.net.Connect(en, j)
	}

	rc.lastApplied[i] = 0
	ps := rc.persisters[i]
	if snap := ps.ReadSnapshot(); len(snap) > 0 {
		if errMsg := rc.ingestSnapLocked(i, snap); errMsg != "" {
			rc.applyErr = errMsg
		}
	}
	applyCh := make(chan ApplyMsg, 256)
	rf := Make(ends, i, ps, applyCh)
	rc.rafts[i] = rf
	rc.mu.Unlock()

	srv := MakeServer()
	srv.AddService(MakeService(rf))
	rc.net.AddServer(i, srv)

	go rc.applier(i, rf, applyCh)
}

func (rc *raftTestCluster) crashPeer(i int) {
	rc.disconnect(i)
	rc.net.DeleteServer(i)

	rc.mu.Lock()
	rf := rc.rafts[i]
	rc.rafts[i] = nil
	if rc.persisters[i] != nil {
		rc.persisters[i] = rc.persisters[i].Copy()
	}
	rc.mu.Unlock()

	if rf != nil {
		rf.Kill()
	}
}

func (rc *raftTestCluster) connect(i int) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.connected[i] = true
	for j := 0; j < rc.n; j++ {
		if rc.connected[j] {
			if len(rc.endnames[i]) == rc.n {
				rc.net.Enable(rc.endnames[i][j], true)
			}
			if len(rc.endnames[j]) == rc.n {
				rc.net.Enable(rc.endnames[j][i], true)
			}
		}
	}
}

func (rc *raftTestCluster) disconnect(i int) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	rc.connected[i] = false
	for j := 0; j < rc.n; j++ {
		if len(rc.endnames[i]) == rc.n {
			rc.net.Enable(rc.endnames[i][j], false)
		}
		if len(rc.endnames[j]) == rc.n {
			rc.net.Enable(rc.endnames[j][i], false)
		}
	}
}

type testRaftSnap struct {
	LastIndex int
	Logs      map[int]any
}

func (rc *raftTestCluster) encodeSnapLocked(i int, idx int) []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	copied := make(map[int]any, len(rc.logs[i]))
	for k, v := range rc.logs[i] {
		if k <= idx {
			copied[k] = v
		}
	}
	if err := enc.Encode(testRaftSnap{LastIndex: idx, Logs: copied}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (rc *raftTestCluster) ingestSnapLocked(i int, raw []byte) string {
	var snap testRaftSnap
	if err := gob.NewDecoder(bytes.NewBuffer(raw)).Decode(&snap); err != nil {
		return fmt.Sprintf("peer %d failed to decode snapshot: %v", i, err)
	}
	if snap.LastIndex < rc.lastApplied[i] {
		return fmt.Sprintf("peer %d snapshot index %d regressed below lastApplied %d", i, snap.LastIndex, rc.lastApplied[i])
	}
	for idx, cmd := range snap.Logs {
		if existing, ok := rc.logs[i][idx]; ok && existing != cmd {
			return fmt.Sprintf("peer %d snapshot mismatch at %d: have %v, snap %v", i, idx, existing, cmd)
		}
		rc.logs[i][idx] = cmd
		for j := 0; j < rc.n; j++ {
			if other, ok := rc.logs[j][idx]; ok && other != cmd {
				return fmt.Sprintf("cross-peer snapshot mismatch at %d: peer %d=%v vs peer %d=%v", idx, i, cmd, j, other)
			}
		}
	}
	rc.lastApplied[i] = snap.LastIndex
	if snap.LastIndex > rc.maxIndex {
		rc.maxIndex = snap.LastIndex
	}
	return ""
}

func (rc *raftTestCluster) applier(i int, rf *Raft, applyCh chan ApplyMsg) {
	for {
		select {
		case <-rc.done:
			return
		case msg := <-applyCh:
			if rf.Killed() {
				return
			}
			var snapBytes []byte
			snapIdx := 0

			rc.mu.Lock()
			if rc.rafts[i] != rf {
				rc.mu.Unlock()
				return
			}
			if msg.SnapshotValid {
				if msg.SnapshotIndex <= rc.lastApplied[i] {
					rc.applyErr = fmt.Sprintf("peer %d received non-monotonic snapshot %d <= lastApplied %d", i, msg.SnapshotIndex, rc.lastApplied[i])
				} else if errMsg := rc.ingestSnapLocked(i, msg.Snapshot); errMsg != "" {
					rc.applyErr = errMsg
				}
			} else if msg.CommandValid {
				idx := msg.CommandIndex
				if idx != rc.lastApplied[i]+1 {
					rc.applyErr = fmt.Sprintf("peer %d applied out-of-order index %d (lastApplied=%d)", i, idx, rc.lastApplied[i])
				} else {
					for j := 0; j < rc.n; j++ {
						if prev, ok := rc.logs[j][idx]; ok && prev != msg.Command {
							rc.applyErr = fmt.Sprintf("commit mismatch at index %d: peer %d=%v vs peer %d=%v", idx, i, msg.Command, j, prev)
							break
						}
					}
					rc.logs[i][idx] = msg.Command
					rc.lastApplied[i] = idx
					if idx > rc.maxIndex {
						rc.maxIndex = idx
					}
					if rc.snapInterval > 0 && idx%rc.snapInterval == 0 {
						snapBytes = rc.encodeSnapLocked(i, idx)
						snapIdx = idx
					}
				}
			}
			rc.mu.Unlock()

			if snapBytes != nil {
				rf.Snapshot(snapIdx, snapBytes)
			}
		}
	}
}

func (rc *raftTestCluster) checkApplyErr() {
	rc.mu.Lock()
	err := rc.applyErr
	rc.mu.Unlock()
	if err != "" {
		rc.t.Fatalf("apply error: %s", err)
	}
}

func (rc *raftTestCluster) checkOneLeader() int {
	for iter := 0; iter < 10; iter++ {
		time.Sleep(time.Duration(250+rand.Intn(150)) * time.Millisecond)
		leaders := make(map[int][]int)
		rc.mu.Lock()
		for i := 0; i < rc.n; i++ {
			if rc.connected[i] && rc.rafts[i] != nil {
				if term, isLeader := rc.rafts[i].GetState(); isLeader {
					leaders[term] = append(leaders[term], i)
				}
			}
		}
		rc.mu.Unlock()

		lastTermWithLeader := -1
		for term, list := range leaders {
			if len(list) > 1 {
				rc.t.Fatalf("term %d has %d leaders: %v", term, len(list), list)
			}
			if term > lastTermWithLeader {
				lastTermWithLeader = term
			}
		}
		if lastTermWithLeader != -1 {
			return leaders[lastTermWithLeader][0]
		}
	}
	rc.t.Fatalf("expected one leader, got none")
	return -1
}

func (rc *raftTestCluster) checkTerms() int {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	term := -1
	for i := 0; i < rc.n; i++ {
		if rc.connected[i] && rc.rafts[i] != nil {
			xterm, _ := rc.rafts[i].GetState()
			if term == -1 {
				term = xterm
			} else if term != xterm {
				rc.t.Fatalf("connected servers disagree on term: %d vs %d", term, xterm)
			}
		}
	}
	return term
}

func (rc *raftTestCluster) checkNoLeader() {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	for i := 0; i < rc.n; i++ {
		if rc.connected[i] && rc.rafts[i] != nil {
			if _, isLeader := rc.rafts[i].GetState(); isLeader {
				rc.t.Fatalf("expected no leader, but peer %d claims leadership", i)
			}
		}
	}
}

func (rc *raftTestCluster) nCommittedErr(index int) (int, any, error) {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	count := 0
	var cmd any
	for i := 0; i < rc.n; i++ {
		if rc.applyErr != "" {
			return 0, nil, fmt.Errorf("apply error: %s", rc.applyErr)
		}
		if v, ok := rc.logs[i][index]; ok {
			if count > 0 && v != cmd {
				return 0, nil, fmt.Errorf("committed values disagree at index %d: %v vs %v", index, cmd, v)
			}
			count++
			cmd = v
		}
	}
	return count, cmd, nil
}

func (rc *raftTestCluster) nCommitted(index int) (int, any) {
	count, cmd, err := rc.nCommittedErr(index)
	if err != nil {
		rc.t.Fatalf("%v", err)
	}
	return count, cmd
}

func (rc *raftTestCluster) oneErr(cmd any, expectedServers int, retry bool) (int, error) {
	deadline := time.Now().Add(10 * time.Second)
	starts := 0
	for time.Now().Before(deadline) {
		index := -1
		for si := 0; si < rc.n; si++ {
			starts = (starts + 1) % rc.n
			rc.mu.Lock()
			var rf *Raft
			if rc.connected[starts] {
				rf = rc.rafts[starts]
			}
			rc.mu.Unlock()
			if rf != nil {
				idx, _, ok := rf.Start(cmd)
				if ok {
					index = idx
					break
				}
			}
		}

		if index != -1 {
			waitDeadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(waitDeadline) {
				nd, gotCmd, err := rc.nCommittedErr(index)
				if err != nil {
					return -1, err
				}
				if nd > 0 && nd >= expectedServers && gotCmd == cmd {
					return index, nil
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !retry {
				return -1, fmt.Errorf("one(%v) failed to commit at index %d", cmd, index)
			}
		} else {
			time.Sleep(40 * time.Millisecond)
		}
	}
	return -1, fmt.Errorf("one(%v) failed to reach agreement within 10s", cmd)
}

func (rc *raftTestCluster) one(cmd any, expectedServers int, retry bool) int {
	idx, err := rc.oneErr(cmd, expectedServers, retry)
	if err != nil {
		rc.t.Fatalf("%v", err)
	}
	return idx
}

// ============================================================================
// Rubric 1: Election & Partition Safety
// ============================================================================

func TestInitialElectionAndHeartbeatRate(t *testing.T) {
	rc := makeRaftCluster(t, 3, false, 0)
	defer rc.cleanup()

	start := time.Now()
	leader1 := rc.checkOneLeader()
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("initial election too slow: %v", elapsed)
	}

	time.Sleep(50 * time.Millisecond)
	term1 := rc.checkTerms()
	if term1 < 1 {
		t.Fatalf("expected term >= 1, got %d", term1)
	}

	// Verify stability and bounded idle heartbeat RPC rate over 1.2s.
	rpcBefore := rc.net.GetTotalCount()
	time.Sleep(1200 * time.Millisecond)
	rpcDelta := rc.net.GetTotalCount() - rpcBefore

	term2 := rc.checkTerms()
	if term1 != term2 {
		t.Fatalf("term changed without failure: %d -> %d", term1, term2)
	}
	leader2 := rc.checkOneLeader()
	if leader1 != leader2 {
		t.Fatalf("leader changed without failure: %d -> %d", leader1, leader2)
	}

	// At 80ms heartbeat interval to 2 followers over 1.2s, expect ~30 RPCs (allow wide safe band 10..80).
	if rpcDelta < 10 || rpcDelta > 80 {
		t.Fatalf("idle heartbeat RPC count out of expected bounds [10,80]: got %d", rpcDelta)
	}
}

func TestReElectionAndPartitionSafety(t *testing.T) {
	rc := makeRaftCluster(t, 5, false, 0)
	defer rc.cleanup()

	leader1 := rc.checkOneLeader()
	rc.one(101, 5, true)

	// Disconnect leader1 -> majority (4 nodes) must elect a new leader < 2s.
	t0 := time.Now()
	rc.disconnect(leader1)
	leader2 := rc.checkOneLeader()
	if leader2 == leader1 {
		t.Fatalf("disconnected leader %d still reported as leader", leader1)
	}
	if time.Since(t0) > 2*time.Second {
		t.Fatalf("re-election took too long: %v", time.Since(t0))
	}

	// Reconnect old leader1 -> must step down and catch up.
	rc.connect(leader1)
	rc.one(102, 5, true)

	// Isolate 3 nodes (leaving minority of 2) -> minority must NOT commit.
	curLeader := rc.checkOneLeader()
	f1 := (curLeader + 1) % 5
	f2 := (curLeader + 2) % 5
	f3 := (curLeader + 3) % 5
	rc.disconnect(f1)
	rc.disconnect(f2)
	rc.disconnect(f3)

	// Submit command on isolated leader (only 2 nodes connected: curLeader and f4).
	idx, _, ok := rc.rafts[curLeader].Start(999)
	if ok {
		time.Sleep(400 * time.Millisecond)
		if nd, _ := rc.nCommitted(idx); nd > 0 {
			t.Fatalf("minority partition committed entry at index %d (count=%d)!", idx, nd)
		}
	}

	// Heal network -> new agreement succeeds and all 5 converge.
	rc.connect(f1)
	rc.connect(f2)
	rc.connect(f3)
	rc.one(103, 5, true)
	rc.checkApplyErr()
}

func TestElectionRestriction(t *testing.T) {
	rc := makeRaftCluster(t, 5, false, 0)
	defer rc.cleanup()

	rc.one(1, 5, true)
	leader := rc.checkOneLeader()

	// Partition 2 followers away so they fall behind.
	stale1 := (leader + 1) % 5
	stale2 := (leader + 2) % 5
	up1 := (leader + 3) % 5
	up2 := (leader + 4) % 5
	rc.disconnect(stale1)
	rc.disconnect(stale2)

	// Commit entries on majority {leader, up1, up2}.
	for c := 2; c <= 6; c++ {
		rc.one(c, 3, true)
	}

	// Disconnect old leader, reconnect the 2 stale followers.
	// Active cluster is {stale1, stale2, up1, up2}.
	// By §5.4.1, ONLY up1 or up2 can win the election!
	rc.disconnect(leader)
	rc.connect(stale1)
	rc.connect(stale2)

	newLeader := rc.checkOneLeader()
	if newLeader != up1 && newLeader != up2 {
		t.Fatalf("election restriction violated: stale peer %d became leader (expected %d or %d)", newLeader, up1, up2)
	}

	// New commits must preserve all prior committed entries and replicate to stale followers.
	rc.one(7, 4, true)
	rc.connect(leader)
	rc.one(8, 5, true)
	rc.checkApplyErr()
}

// ============================================================================
// Rubric 2: Unreliable Log Replication & Fast Conflict Rollback
// ============================================================================

func TestConcurrentStartsAgreement(t *testing.T) {
	rc := makeRaftCluster(t, 3, false, 0)
	defer rc.cleanup()

	rc.one(1, 3, true)
	leader := rc.checkOneLeader()

	const numCmds = 25
	var wg sync.WaitGroup
	indices := make([]int, numCmds)
	var mu sync.Mutex
	for k := 0; k < numCmds; k++ {
		wg.Add(1)
		go func(val int) {
			defer wg.Done()
			idx, _, ok := rc.rafts[leader].Start(1000 + val)
			if ok {
				mu.Lock()
				indices[val] = idx
				mu.Unlock()
			}
		}(k)
	}
	wg.Wait()

	// Ensure a trailing command commits on all 3 peers, guaranteeing all prior concurrent starts applied.
	rc.one(9999, 3, true)
	for k := 0; k < numCmds; k++ {
		if indices[k] > 0 {
			nd, _ := rc.nCommitted(indices[k])
			if nd != 3 {
				t.Fatalf("concurrent cmd %d at index %d only committed on %d peers", k, indices[k], nd)
			}
		}
	}
	rc.checkApplyErr()
}

func TestFastConflictRollback(t *testing.T) {
	rc := makeRaftCluster(t, 5, false, 0)
	defer rc.cleanup()

	rc.one(1, 5, true)

	// Put leader1 and 1 follower in a minority partition and pile up 150 uncommitted entries.
	leader1 := rc.checkOneLeader()
	rc.disconnect((leader1 + 2) % 5)
	rc.disconnect((leader1 + 3) % 5)
	rc.disconnect((leader1 + 4) % 5)

	for i := 0; i < 150; i++ {
		rc.rafts[leader1].Start(1000 + i)
	}
	time.Sleep(150 * time.Millisecond)

	// Switch to the other 3 peers (majority) and commit 150 entries.
	rc.disconnect(leader1)
	rc.disconnect((leader1 + 1) % 5)
	rc.connect((leader1 + 2) % 5)
	rc.connect((leader1 + 3) % 5)
	rc.connect((leader1 + 4) % 5)

	leader2 := rc.checkOneLeader()
	for i := 0; i < 150; i++ {
		rc.rafts[leader2].Start(2000 + i)
	}
	rc.one(2999, 3, true)

	// Put leader2 in a minority with 1 follower and pile up 150 MORE uncommitted entries in a new branch.
	other1 := (leader2 + 1) % 5
	for other1 == leader1 || other1 == (leader1+1)%5 {
		other1 = (other1 + 1) % 5
	}
	for i := 0; i < 5; i++ {
		if i != leader2 && i != other1 {
			rc.disconnect(i)
		}
	}
	for i := 0; i < 150; i++ {
		rc.rafts[leader2].Start(3000 + i)
	}
	time.Sleep(150 * time.Millisecond)

	// Heal the entire 5-node cluster and measure fast catch-up speed.
	tStart := time.Now()
	for i := 0; i < 5; i++ {
		rc.connect(i)
	}
	rc.one(4000, 5, true)
	elapsed := time.Since(tStart)
	if elapsed > 4*time.Second {
		t.Fatalf("fast conflict rollback too slow: %v", elapsed)
	}
	rc.checkApplyErr()
}

func TestUnreliableAgreeAndLongReordering(t *testing.T) {
	rc := makeRaftCluster(t, 5, true, 0)
	defer rc.cleanup()
	rc.net.LongReordering(true)

	var wg sync.WaitGroup
	for iter := 1; iter <= 15; iter++ {
		for j := 0; j < 4; j++ {
			wg.Add(1)
			go func(val int) {
				defer wg.Done()
				if _, err := rc.oneErr(val, 1, true); err != nil {
					t.Errorf("concurrent unreliable agreement failed: %v", err)
				}
			}(iter*100 + j)
		}
		rc.one(iter, 1, true)
	}
	wg.Wait()

	rc.net.Reliable(true)
	rc.net.LongReordering(false)
	rc.one(99999, 5, true)
	rc.checkApplyErr()
}

// ============================================================================
// Rubric 3: Figure 8, Persistence & Crash Recovery
// ============================================================================

func TestPersistCrashRestart(t *testing.T) {
	rc := makeRaftCluster(t, 3, false, 0)
	defer rc.cleanup()

	rc.one(11, 3, true)

	// Crash and restart all 3 peers.
	for i := 0; i < 3; i++ {
		rc.crashPeer(i)
	}
	for i := 0; i < 3; i++ {
		rc.startPeer(i)
		rc.connect(i)
	}

	rc.one(12, 3, true)

	// Crash current leader, agree on remaining 2, restart old leader, verify full catch-up.
	leader := rc.checkOneLeader()
	rc.crashPeer(leader)
	rc.one(13, 2, true)
	rc.one(14, 2, true)
	rc.startPeer(leader)
	rc.connect(leader)
	rc.one(15, 3, true)
	rc.checkApplyErr()
}

func TestFigure8Unreliable(t *testing.T) {
	rc := makeRaftCluster(t, 5, true, 0)
	defer rc.cleanup()
	rc.net.LongReordering(true)

	rc.one(rand.Int(), 1, true)
	nup := 5

	for iters := 0; iters < 60; iters++ {
		if iters == 30 {
			rc.net.LongDelays(true)
		}
		leader := -1
		for i := 0; i < 5; i++ {
			rc.mu.Lock()
			rf := rc.rafts[i]
			rc.mu.Unlock()
			if rf != nil {
				if _, _, ok := rf.Start(rand.Int()); ok {
					leader = i
				}
			}
		}

		if rand.Intn(1000) < 150 {
			time.Sleep(time.Duration(rand.Intn(300)) * time.Millisecond)
		} else {
			time.Sleep(time.Duration(rand.Intn(20)) * time.Millisecond)
		}

		if leader != -1 && rand.Intn(1000) < int(300) {
			rc.crashPeer(leader)
			nup--
		}

		if nup < 3 {
			s := rand.Intn(5)
			rc.mu.Lock()
			dead := rc.rafts[s] == nil
			rc.mu.Unlock()
			if dead {
				rc.startPeer(s)
				rc.connect(s)
				nup++
			}
		}
	}

	rc.net.LongDelays(false)
	for i := 0; i < 5; i++ {
		rc.mu.Lock()
		dead := rc.rafts[i] == nil
		rc.mu.Unlock()
		if dead {
			rc.startPeer(i)
		}
		rc.connect(i)
	}

	rc.one(rand.Int(), 5, true)
	rc.checkApplyErr()
}

func TestFigure8DeterministicRule(t *testing.T) {
	rc := makeRaftCluster(t, 5, false, 0)
	defer rc.cleanup()

	rc.one("init", 5, true)
	l1 := rc.checkOneLeader()
	f1 := (l1 + 1) % 5
	f2 := (l1 + 2) % 5
	f3 := (l1 + 3) % 5
	f4 := (l1 + 4) % 5

	// Isolate {l1, f1} as a 2-node minority.
	rc.disconnect(f2)
	rc.disconnect(f3)
	rc.disconnect(f4)

	idx, t1, ok := rc.rafts[l1].Start("old-term-entry")
	if !ok || idx != 2 {
		t.Fatalf("expected Start on l1 at index 2, got idx=%d ok=%v", idx, ok)
	}
	// Let l1 replicate index 2 (term t1) to f1; cannot commit in minority of 2.
	time.Sleep(150 * time.Millisecond)
	if nd, _ := rc.nCommitted(2); nd != 0 {
		t.Fatalf("minority committed index 2!")
	}

	// Disconnect l1 and reconnect f2, f3 -> active majority is {f1, f2, f3}.
	// By §5.4.1, only f1 has index 2 (term t1), so f1 must win election in term t2 > t1.
	rc.disconnect(l1)
	rc.connect(f2)
	rc.connect(f3)

	newLeader := rc.checkOneLeader()
	if newLeader != f1 {
		t.Fatalf("expected f1 (%d) to win election with up-to-date log, got %d", f1, newLeader)
	}
	t2, _ := rc.rafts[f1].GetState()
	if t2 <= t1 {
		t.Fatalf("expected higher term t2 > t1 (%d), got %d", t1, t2)
	}

	// Give f1 plenty of time to replicate index 2 (term t1) to f2 and f3 (now on 4/5 servers).
	// By Raft Figure 8 (§5.4.2), f1 MUST NOT commit index 2 before committing a term-t2 entry!
	time.Sleep(350 * time.Millisecond)
	if nd, _ := rc.nCommitted(2); nd != 0 {
		t.Fatalf("Figure 8 (§5.4.2) violation: committed old-term index 2 on %d peers without a current-term commit!", nd)
	}

	// Now commit a new entry in current term t2 -> indirectly commits index 2 as well!
	idx3 := rc.one("new-term-entry", 3, true)
	if idx3 != 3 {
		t.Fatalf("expected new-term-entry at index 3, got %d", idx3)
	}
	nd2, cmd2 := rc.nCommitted(2)
	if nd2 < 3 || cmd2 != "old-term-entry" {
		t.Fatalf("expected index 2 to commit alongside index 3, got count=%d cmd=%v", nd2, cmd2)
	}

	rc.connect(l1)
	rc.connect(f4)
	rc.one("final", 5, true)
	rc.checkApplyErr()
}

func TestEmptySnapshotInstall(t *testing.T) {
	net := MakeNetwork()
	defer net.Cleanup()

	const n = 3
	rafts := make([]*Raft, n)
	persisters := make([]*Persister, n)
	applyChs := make([]chan ApplyMsg, n)
	endnames := make([][]string, n)

	for i := 0; i < n; i++ {
		persisters[i] = MakePersister()
		applyChs[i] = make(chan ApplyMsg, 128)
		endnames[i] = make([]string, n)
		ends := make([]*ClientEnd, n)
		for j := 0; j < n; j++ {
			en := fmt.Sprintf("es-%d-%d", i, j)
			endnames[i][j] = en
			ends[j] = net.MakeEnd(en)
			net.Connect(en, j)
			net.Enable(en, true)
		}
		rafts[i] = Make(ends, i, persisters[i], applyChs[i])
		srv := MakeServer()
		srv.AddService(MakeService(rafts[i]))
		net.AddServer(i, srv)
	}
	defer func() {
		for _, rf := range rafts {
			rf.Kill()
		}
	}()

	// Wait for leader
	leader := -1
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && leader == -1 {
		for i := 0; i < n; i++ {
			if _, ok := rafts[i].GetState(); ok {
				leader = i
				break
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if leader == -1 {
		t.Fatalf("no leader elected")
	}

	// Disconnect one follower
	lagging := (leader + 1) % n
	for j := 0; j < n; j++ {
		net.Enable(endnames[lagging][j], false)
		net.Enable(endnames[j][lagging], false)
	}

	// Commit 5 entries on leader + other follower
	for k := 1; k <= 5; k++ {
		rafts[leader].Start(k)
	}
	for k := 1; k <= 5; k++ {
		select {
		case msg := <-applyChs[leader]:
			if !msg.CommandValid || msg.CommandIndex != k {
				t.Fatalf("unexpected msg on leader: %+v", msg)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for leader to apply %d", k)
		}
	}

	// Take a 0-byte (nil) snapshot at index 5 on leader!
	rafts[leader].Snapshot(5, nil)

	// Reconnect lagging follower -> must receive SnapshotValid=true with SnapshotIndex=5!
	for j := 0; j < n; j++ {
		net.Enable(endnames[lagging][j], true)
		net.Enable(endnames[j][lagging], true)
	}

	select {
	case msg := <-applyChs[lagging]:
		if !msg.SnapshotValid || msg.SnapshotIndex != 5 {
			t.Fatalf("expected SnapshotValid at index 5 on lagging follower, got %+v", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for 0-byte InstallSnapshot delivery on lagging follower")
	}
}

// ============================================================================
// Rubric 4: Snapshot & InstallSnapshot
// ============================================================================

func TestSnapshotBasicAndInstallSnapshot(t *testing.T) {
	rc := makeRaftCluster(t, 3, false, 10)
	defer rc.cleanup()

	rc.one(1, 3, true)
	leader := rc.checkOneLeader()
	lagging := (leader + 1) % 3

	// Disconnect lagging follower while committing 55 entries -> forces multiple snapshots on leader.
	rc.disconnect(lagging)
	for i := 2; i <= 56; i++ {
		rc.one(i, 2, true)
	}

	// Verify leader's Raft state size is compacted and snapshot exists.
	if snapSz := rc.persisters[leader].SnapshotSize(); snapSz == 0 {
		t.Fatalf("expected non-empty snapshot on leader")
	}
	// Verify stale Snapshot() call is safely ignored.
	rc.rafts[leader].Snapshot(1, []byte("stale"))

	// Reconnect lagging follower -> must catch up via InstallSnapshot!
	rc.connect(lagging)
	rc.one(57, 3, true)

	rc.mu.Lock()
	lagApplied := rc.lastApplied[lagging]
	rc.mu.Unlock()
	if lagApplied < 57 {
		t.Fatalf("lagging follower only applied up to %d, want >= 57", lagApplied)
	}
	rc.checkApplyErr()
}

func TestSnapshotInstallUnreliableAndCrash(t *testing.T) {
	rc := makeRaftCluster(t, 5, true, 10)
	defer rc.cleanup()
	rc.net.LongReordering(true)

	for i := 1; i <= 45; i++ {
		rc.one(i, 3, true)
		if i%9 == 0 {
			victim := rand.Intn(5)
			rc.crashPeer(victim)
		}
		if i%12 == 0 {
			for j := 0; j < 5; j++ {
				rc.mu.Lock()
				dead := rc.rafts[j] == nil
				rc.mu.Unlock()
				if dead {
					rc.startPeer(j)
					rc.connect(j)
				}
			}
		}
	}

	for j := 0; j < 5; j++ {
		rc.mu.Lock()
		dead := rc.rafts[j] == nil
		rc.mu.Unlock()
		if dead {
			rc.startPeer(j)
		}
		rc.connect(j)
	}

	rc.one(999, 5, true)
	rc.checkApplyErr()
}

// ============================================================================
// Rubric 5: Linearizable KV, Dedup & Auto-Snapshot
// ============================================================================

type kvTestCluster struct {
	mu           sync.Mutex
	t            *testing.T
	net          *Network
	n            int
	servers      []*KVServer
	persisters   []*Persister
	connected    []bool
	endnames     [][]string
	maxraftstate int
}

func makeKVCluster(t *testing.T, n int, unreliable bool, maxraftstate int) *kvTestCluster {
	t.Helper()
	kc := &kvTestCluster{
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

func (kc *kvTestCluster) cleanup() {
	kc.mu.Lock()
	servers := make([]*KVServer, len(kc.servers))
	copy(servers, kc.servers)
	kc.mu.Unlock()
	for _, s := range servers {
		if s != nil {
			s.Kill()
		}
	}
	kc.net.Cleanup()
}

func (kc *kvTestCluster) startServer(i int) {
	kc.crashServer(i)

	kc.mu.Lock()
	kc.endnames[i] = make([]string, kc.n)
	ends := make([]*ClientEnd, kc.n)
	for j := 0; j < kc.n; j++ {
		en := fmt.Sprintf("kv-%d-%d-%d", i, j, rand.Int63())
		kc.endnames[i][j] = en
		ends[j] = kc.net.MakeEnd(en)
		kc.net.Connect(en, j)
	}
	ps := kc.persisters[i]
	kv := StartKVServer(ends, i, ps, kc.maxraftstate)
	kc.servers[i] = kv
	kc.mu.Unlock()

	srv := MakeServer()
	srv.AddService(MakeService(kv.Raft()))
	srv.AddService(MakeService(kv))
	kc.net.AddServer(i, srv)
}

func (kc *kvTestCluster) crashServer(i int) {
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

func (kc *kvTestCluster) connect(i int) {
	kc.mu.Lock()
	defer kc.mu.Unlock()
	kc.connected[i] = true
	for j := 0; j < kc.n; j++ {
		if kc.connected[j] {
			if len(kc.endnames[i]) == kc.n {
				kc.net.Enable(kc.endnames[i][j], true)
			}
			if len(kc.endnames[j]) == kc.n {
				kc.net.Enable(kc.endnames[j][i], true)
			}
		}
	}
}

func (kc *kvTestCluster) disconnect(i int) {
	kc.mu.Lock()
	defer kc.mu.Unlock()
	kc.connected[i] = false
	for j := 0; j < kc.n; j++ {
		if len(kc.endnames[i]) == kc.n {
			kc.net.Enable(kc.endnames[i][j], false)
		}
		if len(kc.endnames[j]) == kc.n {
			kc.net.Enable(kc.endnames[j][i], false)
		}
	}
}

func (kc *kvTestCluster) makeClerk(subset []int) *Clerk {
	if subset == nil {
		subset = make([]int, kc.n)
		for i := 0; i < kc.n; i++ {
			subset[i] = i
		}
	}
	ends := make([]*ClientEnd, len(subset))
	for idx, srvID := range subset {
		en := fmt.Sprintf("ck-%d-%d", srvID, rand.Int63())
		ends[idx] = kc.net.MakeEnd(en)
		kc.net.Connect(en, srvID)
		kc.net.Enable(en, true)
	}
	return MakeClerk(ends)
}

func (kc *kvTestCluster) findLeader() int {
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		kc.mu.Lock()
		for i := 0; i < kc.n; i++ {
			if kc.connected[i] && kc.servers[i] != nil {
				if _, isLeader := kc.servers[i].Raft().GetState(); isLeader {
					kc.mu.Unlock()
					return i
				}
			}
		}
		kc.mu.Unlock()
		time.Sleep(30 * time.Millisecond)
	}
	kc.t.Fatalf("no KV leader found")
	return -1
}

func TestKVPartitionNoStaleRead(t *testing.T) {
	kc := makeKVCluster(t, 5, false, -1)
	defer kc.cleanup()

	ckAll := kc.makeClerk(nil)
	ckAll.Put("alpha", "v1")
	if got := ckAll.Get("alpha"); got != "v1" {
		t.Fatalf("Get(alpha) = %q, want v1", got)
	}
	if got := ckAll.Get("missing"); got != "" {
		t.Fatalf("Get(missing) = %q, want empty", got)
	}

	// Partition old leader + 1 follower into minority; 3 nodes in majority.
	oldLeader := kc.findLeader()
	minPeer := (oldLeader + 1) % 5
	var majPeers []int
	for i := 0; i < 5; i++ {
		if i != oldLeader && i != minPeer {
			majPeers = append(majPeers, i)
		}
	}
	kc.disconnect(oldLeader)
	kc.disconnect(minPeer)

	// Re-enable link between oldLeader and minPeer so they form an isolated 2-node island.
	kc.mu.Lock()
	kc.net.Enable(kc.endnames[oldLeader][minPeer], true)
	kc.net.Enable(kc.endnames[minPeer][oldLeader], true)
	kc.mu.Unlock()

	// Majority writes new value "v2".
	ckMaj := kc.makeClerk(majPeers)
	ckMaj.Put("alpha", "v2")

	// Direct Get RPC to partitioned oldLeader MUST NOT return stale "v1"!
	directEndName := fmt.Sprintf("direct-%d", rand.Int63())
	directEnd := kc.net.MakeEnd(directEndName)
	kc.net.Connect(directEndName, oldLeader)
	kc.net.Enable(directEndName, true)

	var directReply KVGetReply
	ok := directEnd.Call("KVServer.Get", &KVGetArgs{Key: "alpha", ClientID: 777, SeqNum: 1}, &directReply)
	if ok && !directReply.WrongLeader {
		t.Fatalf("linearizability violation: partitioned old leader returned value %q!", directReply.Value)
	}

	// Clerk with cached leaderID pointing at oldLeader must fail over to majority and read "v2".
	if got := ckAll.Get("alpha"); got != "v2" {
		t.Fatalf("Get(alpha) after partition = %q, want v2", got)
	}
}

func TestKVUnreliableConcurrentDedup(t *testing.T) {
	kc := makeKVCluster(t, 5, true, -1)
	defer kc.cleanup()
	kc.net.LongReordering(true)

	const numClients = 6
	const opsPerClient = 20

	var wg sync.WaitGroup
	// Background chaos: periodically bounce one node at a time.
	stopChaos := make(chan struct{})
	var chaosWg sync.WaitGroup
	chaosWg.Add(1)
	go func() {
		defer chaosWg.Done()
		for {
			select {
			case <-stopChaos:
				return
			case <-time.After(350 * time.Millisecond):
				victim := rand.Intn(5)
				kc.disconnect(victim)
				time.Sleep(150 * time.Millisecond)
				kc.connect(victim)
			}
		}
	}()

	for c := 0; c < numClients; c++ {
		wg.Add(1)
		go func(cid int) {
			defer wg.Done()
			ck := kc.makeClerk(nil)
			key := fmt.Sprintf("key-%d", cid)
			expected := ""
			for i := 0; i < opsPerClient; i++ {
				tok := fmt.Sprintf("[%d:%d]", cid, i)
				if i == 0 {
					ck.Put(key, tok)
					expected = tok
				} else {
					ck.Append(key, tok)
					expected += tok
				}
				if i%5 == 0 {
					got := ck.Get(key)
					if got != expected {
						t.Errorf("client %d step %d: Get(%s) = %q, want %q", cid, i, key, got, expected)
						return
					}
				}
			}
			// Shared key append by all clients to verify exact-once under contention.
			ck.Append("shared", fmt.Sprintf("C%d;", cid))

			if got := ck.Get(key); got != expected {
				t.Errorf("client %d final Get(%s) = %q, want %q", cid, key, got, expected)
			}
		}(c)
	}

	wg.Wait()
	close(stopChaos)
	chaosWg.Wait()

	// Verify every client's token appears EXACTLY ONCE in "shared".
	verifier := kc.makeClerk(nil)
	sharedVal := verifier.Get("shared")
	for c := 0; c < numClients; c++ {
		tok := fmt.Sprintf("C%d;", c)
		cnt := strings.Count(sharedVal, tok)
		if cnt != 1 {
			t.Fatalf("shared key dedup failure for %q: count=%d in %q", tok, cnt, sharedVal)
		}
	}
}

func TestKVAutoSnapshotAndRecovery(t *testing.T) {
	const maxRaftState = 800
	kc := makeKVCluster(t, 5, true, maxRaftState)
	defer kc.cleanup()
	kc.net.LongReordering(true)

	ck := kc.makeClerk(nil)
	// Disconnect node 4 so it falls far behind and requires InstallSnapshot later.
	kc.disconnect(4)

	payload := strings.Repeat("x", 60)
	expected := make(map[string]string)
	for i := 0; i < 60; i++ {
		k := fmt.Sprintf("k-%d", i%10)
		v := fmt.Sprintf("%s-%d;", payload, i)
		if i < 10 {
			ck.Put(k, v)
			expected[k] = v
		} else {
			ck.Append(k, v)
			expected[k] += v
		}
	}

	// Verify snapshots were created and RaftStateSize stays bounded.
	anySnap := false
	for i := 0; i < 4; i++ {
		if kc.persisters[i].SnapshotSize() > 0 {
			anySnap = true
		}
		if sz := kc.persisters[i].RaftStateSize(); sz > maxRaftState*4 {
			t.Fatalf("server %d RaftStateSize=%d exceeded 4*maxraftstate (%d)", i, sz, maxRaftState*4)
		}
	}
	if !anySnap {
		t.Fatalf("expected KVServer auto-snapshotting to produce non-empty snapshots")
	}

	// Reconnect lagging node 4 so it installs snapshot.
	kc.connect(4)
	ck.Put("sync-marker", "done")
	expected["sync-marker"] = "done"

	// Wait for lagging node 4 to receive and persist InstallSnapshot.
	snapDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(snapDeadline) {
		if kc.persisters[4].SnapshotSize() > 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if kc.persisters[4].SnapshotSize() == 0 {
		t.Fatalf("lagging KV server 4 never received InstallSnapshot after reconnect")
	}

	// Record last clientID & seqNum to test dedup persistence across full cluster crash/restart!
	lastClientID := ck.clientID
	lastSeqNum := ck.seqNum

	// Crash ALL 5 servers and restart ALL 5 from persisted snapshots + raft state.
	kc.net.Reliable(true)
	kc.net.LongReordering(false)
	for i := 0; i < 5; i++ {
		kc.crashServer(i)
	}
	for i := 0; i < 5; i++ {
		kc.startServer(i)
		kc.connect(i)
	}

	// Verify all KV keys survived full crash/restart.
	ck2 := kc.makeClerk(nil)
	for k, want := range expected {
		if got := ck2.Get(k); got != want {
			t.Fatalf("after full restart Get(%s) = %q, want %q", k, got, want)
		}
	}

	// Replay an already-applied Append with (lastClientID, lastSeqNum) -> MUST be deduplicated!
	leader := kc.findLeader()
	replayEndName := fmt.Sprintf("replay-%d", rand.Int63())
	replayEnd := kc.net.MakeEnd(replayEndName)
	kc.net.Connect(replayEndName, leader)
	kc.net.Enable(replayEndName, true)

	var replayReply KVPutAppendReply
	ok := replayEnd.Call("KVServer.PutAppend", &KVPutAppendArgs{
		Key:      "sync-marker",
		Value:    "-DUPLICATE",
		Op:       "Append",
		ClientID: lastClientID,
		SeqNum:   lastSeqNum,
	}, &replayReply)
	if !ok || replayReply.WrongLeader {
		t.Fatalf("expected duplicate replay to succeed idempotently on leader, ok=%v reply=%+v", ok, replayReply)
	}
	if got := ck2.Get("sync-marker"); got != "done" {
		t.Fatalf("dedup table lost across snapshot+restart! sync-marker=%q, want %q", got, "done")
	}
}

func TestGoroutineCleanupOnKill(t *testing.T) {
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	before := runtime.NumGoroutine()

	kc := makeKVCluster(t, 3, false, 1000)
	ck := kc.makeClerk(nil)
	for i := 0; i < 20; i++ {
		ck.Put(fmt.Sprintf("g-%d", i), "val")
	}
	kc.cleanup()

	// Allow goroutines to unwind cleanly.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if runtime.NumGoroutine() <= before+4 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	after := runtime.NumGoroutine()
	t.Fatalf("potential goroutine leak after Kill/Cleanup: before=%d, after=%d", before, after)
}
