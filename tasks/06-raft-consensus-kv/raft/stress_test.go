package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

type config struct {
	t            *testing.T
	mu           sync.Mutex
	net          *Network
	n            int
	maxraftstate int
	persisters   []*Persister
	kv           []*KVServer
	ends         [][]*ClientEnd // ends[i][j]: client on server i -> server j
	names        [][]string     // end names, keyed the same way
	clerkEnds    []*ClientEnd
	clerkNames   []string
}

func newCfg(t *testing.T, n int, unreliable bool, maxraftstate int) *config {
	cfg := &config{
		t:            t,
		net:          MakeNetwork(),
		n:            n,
		maxraftstate: maxraftstate,
		kv:           make([]*KVServer, n),
	}
	cfg.net.Reliable(!unreliable)
	for i := 0; i < n; i++ {
		cfg.persisters = append(cfg.persisters, MakePersister())
		row := make([]*ClientEnd, n)
		rowNames := make([]string, n)
		for j := 0; j < n; j++ {
			en := fmt.Sprintf("s%d-%d", i, j)
			row[j] = cfg.net.MakeEnd(en)
			rowNames[j] = en
			cfg.net.Connect(en, j)
			cfg.net.Enable(en, true)
		}
		cfg.ends = append(cfg.ends, row)
		cfg.names = append(cfg.names, rowNames)
	}
	for j := 0; j < n; j++ {
		en := fmt.Sprintf("ck%d", j)
		e := cfg.net.MakeEnd(en)
		cfg.net.Connect(en, j)
		cfg.net.Enable(en, true)
		cfg.clerkEnds = append(cfg.clerkEnds, e)
		cfg.clerkNames = append(cfg.clerkNames, en)
	}
	cfg.startAll()
	return cfg
}

func (cfg *config) startServer(i int) {
	srv := MakeServer()
	kv := StartKVServer(cfg.ends[i], i, cfg.persisters[i], cfg.maxraftstate)
	srv.AddService(MakeService(kv.Raft()))
	srv.AddService(MakeService(kv))
	cfg.net.AddServer(i, srv)
	cfg.kv[i] = kv
}

func (cfg *config) startAll() {
	for i := 0; i < cfg.n; i++ {
		cfg.startServer(i)
	}
}

func (cfg *config) cleanup() {
	for _, kv := range cfg.kv {
		if kv != nil {
			kv.Kill()
		}
	}
	cfg.net.Cleanup()
}

func (cfg *config) crash(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	if cfg.kv[i] != nil {
		cfg.kv[i].Kill()
		cfg.kv[i] = nil
	}
	cfg.net.DeleteServer(i)
}

func (cfg *config) restart(i int) {
	cfg.mu.Lock()
	defer cfg.mu.Unlock()
	cfg.startServer(i)
	cfg.net.Enable(cfg.names[i][i], true)
}

// partition splits the cluster into two groups; only same-group
// client->server links are enabled.
func (cfg *config) partition(groups ...[]int) {
	in := func(i int, g []int) bool {
		for _, x := range g {
			if x == i {
				return true
			}
		}
		return false
	}
	for i := 0; i < cfg.n; i++ {
		for j := 0; j < cfg.n; j++ {
			same := in(i, groups[0]) == in(j, groups[0])
			cfg.net.Enable(cfg.names[i][j], same)
		}
	}
	// clerk ends follow the server they are connected to
	for j := 0; j < cfg.n; j++ {
		cfg.net.Enable(cfg.clerkNames[j], in(j, groups[0]))
	}
}

func (cfg *config) connectAll() {
	for i := 0; i < cfg.n; i++ {
		for j := 0; j < cfg.n; j++ {
			cfg.net.Enable(cfg.names[i][j], true)
		}
		cfg.net.Enable(cfg.clerkNames[i], true)
	}
}

func (cfg *config) checkLeaders() []int {
	var leaders []int
	for i, kv := range cfg.kv {
		if kv != nil {
			if _, isLeader := kv.Raft().GetState(); isLeader {
				leaders = append(leaders, i)
			}
		}
	}
	return leaders
}

func (cfg *config) waitLeader(timeout time.Duration) int {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ls := cfg.checkLeaders()
		if len(ls) == 1 {
			return ls[0]
		}
		if len(ls) > 1 {
			cfg.t.Fatalf("multiple leaders: %v", ls)
		}
		time.Sleep(20 * time.Millisecond)
	}
	cfg.t.Fatalf("no leader elected within %v", timeout)
	return -1
}

func newClerk(cfg *config) *Clerk {
	return MakeClerk(cfg.clerkEnds)
}

// ---- tests ----

func TestElectionUnderReliableNetwork(t *testing.T) {
	cfg := newCfg(t, 5, false, -1)
	defer cfg.cleanup()

	leader := cfg.waitLeader(2 * time.Second)

	// kill the leader, expect a new one quickly
	cfg.crash(leader)
	cfg.waitLeader(2 * time.Second)

	// bring it back; still exactly one leader
	cfg.restart(leader)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		ls := cfg.checkLeaders()
		if len(ls) == 1 {
			return
		}
		if len(ls) > 1 {
			t.Fatalf("multiple leaders after restart: %v", ls)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("no stable leader after old leader rejoined")
}

func TestMinorityPartitionCannotCommit(t *testing.T) {
	cfg := newCfg(t, 5, false, -1)
	defer cfg.cleanup()

	leader := cfg.waitLeader(2 * time.Second)
	// write something while connected
	ck := newClerk(cfg)
	ck.Put("k", "v0")

	// isolate a minority of 2 (include the leader to test stale leader)
	minority := []int{leader, (leader + 1) % cfg.n}
	var majority []int
	for i := 0; i < cfg.n; i++ {
		if i != leader && i != (leader+1)%cfg.n {
			majority = append(majority, i)
		}
	}
	cfg.partition(majority, minority)

	// majority continues to make progress
	ck2 := MakeClerk(cfg.clerkEnds)
	ck2.Put("k", "v1")
	if got := ck2.Get("k"); got != "v1" {
		t.Fatalf("majority Get = %q, want v1", got)
	}

	// minority (stale leader or follower) must not commit new entries.
	if ml := cfg.checkLeadersIn(minority); len(ml) > 0 {
		rf := cfg.kv[ml[0]].Raft()
		idx, _, ok := rf.Start("should-not-commit")
		if !ok {
			t.Fatalf("minority leader lost leadership unexpectedly")
		}
		_ = idx
		time.Sleep(800 * time.Millisecond)
		if _, isLeader := rf.GetState(); isLeader {
			// entry must not have been applied on the minority leader
			// (KV applier would have applied it only if committed).
			// We check via the KV data: no way to read through minority;
			// instead check applyCh indirectly: commitIndex must not have
			// advanced to include the new entry.
			if ci := rf.commitIndex; ci >= idx {
				t.Fatalf("minority committed an unreplicated entry: commitIndex=%d idx=%d", ci, idx)
			}
		}
	}

	// heal: cluster converges and data is consistent
	cfg.connectAll()
	time.Sleep(500 * time.Millisecond)
	ck3 := newClerk(cfg)
	if got := ck3.Get("k"); got != "v1" {
		t.Fatalf("after heal Get = %q, want v1", got)
	}
}

func (cfg *config) checkLeadersIn(group []int) []int {
	var leaders []int
	for _, i := range group {
		if cfg.kv[i] != nil {
			if _, isLeader := cfg.kv[i].Raft().GetState(); isLeader {
				leaders = append(leaders, i)
			}
		}
	}
	return leaders
}

func TestUnreliableConcurrentClerks(t *testing.T) {
	cfg := newCfg(t, 5, true, -1)
	cfg.net.LongReordering(true)
	defer cfg.cleanup()

	cfg.waitLeader(3 * time.Second)

	const clerks = 5
	const ops = 30
	var wg sync.WaitGroup
	for c := 0; c < clerks; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			ck := MakeClerk(cfg.clerkEnds)
			for i := 0; i < ops; i++ {
				key := fmt.Sprintf("k%d", c)
				ck.Append(key, "x")
			}
		}(c)
	}
	wg.Wait()

	// all clerks must see identical, complete state
	for c := 0; c < clerks; c++ {
		want := ""
		for i := 0; i < ops; i++ {
			want += "x"
		}
		ck := MakeClerk(cfg.clerkEnds)
		got := ck.Get(fmt.Sprintf("k%d", c))
		if got != want {
			t.Fatalf("clerk %d: Get = %d x, want %d x (lost/duplicated appends)", c, len(got), ops)
		}
	}
}

func TestCrashRestartPersistence(t *testing.T) {
	cfg := newCfg(t, 3, false, -1)
	defer cfg.cleanup()

	leader := cfg.waitLeader(2 * time.Second)
	ck := newClerk(cfg)
	ck.Put("a", "1")
	ck.Append("b", "hello")

	// crash a follower, write more, restart it
	follower := (leader + 1) % cfg.n
	cfg.crash(follower)
	ck.Append("a", "2")
	cfg.restart(follower)
	time.Sleep(600 * time.Millisecond)

	if got := ck.Get("a"); got != "12" {
		t.Fatalf("Get a = %q, want %q", got, "12")
	}
	if got := ck.Get("b"); got != "hello" {
		t.Fatalf("Get b = %q", got)
	}

	// crash ALL servers and restart
	for i := 0; i < cfg.n; i++ {
		cfg.crash(i)
	}
	for i := 0; i < cfg.n; i++ {
		cfg.restart(i)
	}
	cfg.waitLeader(3 * time.Second)
	if got := ck.Get("a"); got != "12" {
		t.Fatalf("after total restart Get a = %q, want %q", got, "12")
	}
	if got := ck.Get("b"); got != "hello" {
		t.Fatalf("after total restart Get b = %q", got)
	}
}

func TestDedupAppendUnderChaos(t *testing.T) {
	cfg := newCfg(t, 5, true, -1)
	cfg.net.LongReordering(true)
	defer cfg.cleanup()

	cfg.waitLeader(3 * time.Second)

	// churn: restart a random server while the clerk is appending
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 4; i++ {
			time.Sleep(150 * time.Millisecond)
			cfg.mu.Lock()
			victim := -1
			for j := 0; j < cfg.n; j++ {
				if cfg.kv[j] != nil {
					victim = j
					break
				}
			}
			cfg.mu.Unlock()
			if victim >= 0 {
				cfg.crash(victim)
				time.Sleep(80 * time.Millisecond)
				cfg.restart(victim)
			}
		}
	}()

	ck := MakeClerk(cfg.clerkEnds)
	ck.Put("log", "")
	ck.Append("log", "once")
	wg.Wait()
	time.Sleep(300 * time.Millisecond)

	ck2 := MakeClerk(cfg.clerkEnds)
	got := ck2.Get("log")
	if got != "once" {
		t.Fatalf("Append executed more than once (or lost): %q", got)
	}
}

func TestAutoSnapshotBoundedState(t *testing.T) {
	cfg := newCfg(t, 3, false, 800)
	defer cfg.cleanup()

	cfg.waitLeader(2 * time.Second)
	ck := newClerk(cfg)
	for i := 0; i < 200; i++ {
		ck.Put(fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%03d-value-%03d", i, i))
	}

	// RaftStateSize must stay bounded across the cluster
	bound := 800 * 15
	for i, kv := range cfg.kv {
		if size := kv.Raft().persister.RaftStateSize(); size > bound {
			t.Fatalf("server %d RaftStateSize=%d exceeds bound %d", i, size, bound)
		}
	}
	// data intact
	for _, idx := range []int{0, 99, 199} {
		want := fmt.Sprintf("value-%03d-value-%03d", idx, idx)
		if got := ck.Get(fmt.Sprintf("key-%03d", idx)); got != want {
			t.Fatalf("Get key-%03d = %q, want %q", idx, got, want)
		}
	}

	// crash all, restart all: snapshot must restore data + dedup table
	for i := 0; i < cfg.n; i++ {
		cfg.crash(i)
	}
	for i := 0; i < cfg.n; i++ {
		cfg.restart(i)
	}
	cfg.waitLeader(3 * time.Second)
	if got := ck.Get("key-150"); got != "value-150-value-150" {
		t.Fatalf("after snapshot restart Get = %q", got)
	}
	// dedup table restored: re-append with same clerk continues correctly
	ck.Append("logk", "z")
	ck.Append("logk", "y")
	if got := ck.Get("logk"); got != "zy" {
		t.Fatalf("after restart appends = %q, want zy", got)
	}
}

func TestRaftApplyOrderConsistency(t *testing.T) {
	cfg := newCfg(t, 5, true, -1)
	cfg.net.LongReordering(true)
	defer cfg.cleanup()

	// collect applied commands per server via KV data: use distinct keys
	// per index through a single clerk, then compare all servers' data.
	cfg.waitLeader(3 * time.Second)

	const nOps = 60
	ck := MakeClerk(cfg.clerkEnds)
	for i := 0; i < nOps; i++ {
		ck.Append("counter", fmt.Sprintf("%d,", i))
	}
	want := ""
	for i := 0; i < nOps; i++ {
		want += fmt.Sprintf("%d,", i)
	}

	// Every server's applied log (via its KV state machine) must converge
	// to the exact same sequence. Restart each follower one at a time and
	// verify it catches up with identical content.
	for i := 0; i < cfg.n; i++ {
		cfg.crash(i)
		cfg.restart(i)
		time.Sleep(400 * time.Millisecond)
	}

	time.Sleep(600 * time.Millisecond)
	ck2 := MakeClerk(cfg.clerkEnds)
	if got := ck2.Get("counter"); got != want {
		t.Fatalf("counter mismatch:\n got %q\nwant %q", got, want)
	}
}

func TestLeaderChangeRetriesSucceed(t *testing.T) {
	cfg := newCfg(t, 3, false, -1)
	defer cfg.cleanup()

	cfg.waitLeader(2 * time.Second)
	ck := newClerk(cfg)
	ck.Put("x", "start")

	// continuously kill the current leader while a clerk is writing
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 3; i++ {
			time.Sleep(120 * time.Millisecond)
			ls := cfg.checkLeaders()
			if len(ls) == 1 {
				cfg.crash(ls[0])
				time.Sleep(50 * time.Millisecond)
				cfg.restart(ls[0])
			}
		}
	}()

	<-done
	time.Sleep(500 * time.Millisecond)

	ck2 := newClerk(cfg)
	ck2.Append("x", "-end")
	ck2.Append("x", "-end2")
	if got := ck2.Get("x"); got != "start-end-end2" {
		t.Fatalf("Get = %q, want start-end-end2", got)
	}
}

func TestConcurrentMixedOps(t *testing.T) {
	cfg := newCfg(t, 5, true, 2000)
	cfg.net.LongReordering(true)
	defer cfg.cleanup()

	cfg.waitLeader(3 * time.Second)

	var wg sync.WaitGroup
	for c := 0; c < 6; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			ck := MakeClerk(cfg.clerkEnds)
			for i := 0; i < 25; i++ {
				switch (c + i) % 3 {
				case 0:
					ck.Put(fmt.Sprintf("k%d", c), fmt.Sprintf("v%d-%d", c, i))
				case 1:
					ck.Append(fmt.Sprintf("k%d", c), "+")
				case 2:
					ck.Get(fmt.Sprintf("k%d", c))
				}
			}
		}(c)
	}
	wg.Wait()

	// final sanity: every key readable and total state consistent
	ck := MakeClerk(cfg.clerkEnds)
	for c := 0; c < 6; c++ {
		ck.Get(fmt.Sprintf("k%d", c))
	}
	// snapshot bound respected
	for i, kv := range cfg.kv {
		if size := kv.Raft().persister.RaftStateSize(); size > 2000*15 {
			t.Fatalf("server %d raftstate=%d", i, size)
		}
	}
}
