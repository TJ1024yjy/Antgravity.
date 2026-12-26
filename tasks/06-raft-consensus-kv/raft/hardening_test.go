package raft

import (
	"fmt"
	"testing"
	"time"
)

type testCluster struct {
	net        *Network
	n          int
	ends       [][]*ClientEnd
	persisters []*Persister
	servers    []*KVServer
}

func startTestCluster(t *testing.T, n int, maxRaftState int) *testCluster {
	t.Helper()

	net := MakeNetwork()
	cluster := &testCluster{
		net:        net,
		n:          n,
		ends:       make([][]*ClientEnd, n),
		persisters: make([]*Persister, n),
		servers:    make([]*KVServer, n),
	}

	for i := 0; i < n; i++ {
		cluster.ends[i] = make([]*ClientEnd, n)
		cluster.persisters[i] = MakePersister()
		for j := 0; j < n; j++ {
			name := fmt.Sprintf("kv-%d-%d", i, j)
			end := net.MakeEnd(name)
			net.Connect(name, j)
			net.Enable(name, true)
			cluster.ends[i][j] = end
		}

		kv := StartKVServer(cluster.ends[i], i, cluster.persisters[i], maxRaftState)
		cluster.servers[i] = kv
		server := MakeServer()
		server.AddService(MakeService(kv.Raft()))
		server.AddService(MakeService(kv))
		net.AddServer(i, server)
	}

	t.Cleanup(func() {
		for _, kv := range cluster.servers {
			if kv != nil {
				kv.Kill()
			}
		}
		net.Cleanup()
	})

	return cluster
}

func (c *testCluster) waitLeader(t *testing.T, timeout time.Duration) int {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for i, kv := range c.servers {
			if _, isLeader := kv.Raft().GetState(); isLeader {
				return i
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no leader before timeout")
	return -1
}

func (c *testCluster) clerk() *Clerk {
	ends := make([]*ClientEnd, c.n)
	for i := 0; i < c.n; i++ {
		name := fmt.Sprintf("ck-test-%d-%d", time.Now().UnixNano(), i)
		end := c.net.MakeEnd(name)
		c.net.Connect(name, i)
		c.net.Enable(name, true)
		ends[i] = end
	}
	return MakeClerk(ends)
}

func (c *testCluster) setPairEnabled(a, b int, enabled bool) {
	c.net.Enable(fmt.Sprintf("kv-%d-%d", a, b), enabled)
	c.net.Enable(fmt.Sprintf("kv-%d-%d", b, a), enabled)
}

func (c *testCluster) isolate(node int) {
	for other := 0; other < c.n; other++ {
		if other != node {
			c.setPairEnabled(node, other, false)
		}
	}
}

func TestHardeningFailoverAndClientDedup(t *testing.T) {
	cluster := startTestCluster(t, 5, -1)
	leader := cluster.waitLeader(t, 3*time.Second)

	ck := cluster.clerk()
	ck.Put("dedup", "a")

	// Duplicate the exact same client operation at the state machine boundary.
	var first KVPutAppendReply
	cluster.servers[leader].PutAppend(&KVPutAppendArgs{
		Key: "append-once", Value: "a", Op: "Append", ClientID: 999001, Seq: 1,
	}, &first)
	if first.WrongLeader {
		t.Fatal("first direct append returned WrongLeader")
	}

	var duplicate KVPutAppendReply
	cluster.servers[leader].PutAppend(&KVPutAppendArgs{
		Key: "append-once", Value: "a", Op: "Append", ClientID: 999001, Seq: 1,
	}, &duplicate)
	if duplicate.WrongLeader {
		t.Fatal("duplicate direct append returned WrongLeader")
	}

	if got := ck.Get("append-once"); got != "a" {
		t.Fatalf("duplicate append executed: got %q, want %q", got, "a")
	}

	cluster.isolate(leader)
	deadline := time.Now().Add(4 * time.Second)
	newLeader := -1
	for time.Now().Before(deadline) {
		for i, kv := range cluster.servers {
			if i != leader {
				if _, isLeader := kv.Raft().GetState(); isLeader {
					newLeader = i
					break
				}
			}
		}
		if newLeader != -1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if newLeader == -1 {
		t.Fatalf("majority did not elect a replacement for isolated leader %d", leader)
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		ck.Put("after-partition", "ok")
		if got := ck.Get("after-partition"); got == "ok" {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("write/read did not recover after leader isolation")
}

func TestHardeningRestartPersistence(t *testing.T) {
	cluster := startTestCluster(t, 3, -1)
	cluster.waitLeader(t, 3*time.Second)
	ck := cluster.clerk()
	ck.Put("persisted", "yes")
	if got := ck.Get("persisted"); got != "yes" {
		t.Fatalf("before restart Get = %q", got)
	}

	for _, kv := range cluster.servers {
		kv.Kill()
	}
	for i := range cluster.servers {
		cluster.servers[i] = nil
	}

	for i := 0; i < cluster.n; i++ {
		kv := StartKVServer(cluster.ends[i], i, cluster.persisters[i], -1)
		cluster.servers[i] = kv
		server := MakeServer()
		server.AddService(MakeService(kv.Raft()))
		server.AddService(MakeService(kv))
		cluster.net.AddServer(i, server)
	}

	cluster.waitLeader(t, 4*time.Second)
	ck = cluster.clerk()
	if got := ck.Get("persisted"); got != "yes" {
		t.Fatalf("after restart Get = %q, want yes", got)
	}
}

func TestHardeningSnapshotControlsRaftState(t *testing.T) {
	cluster := startTestCluster(t, 3, 1024)
	cluster.waitLeader(t, 3*time.Second)
	ck := cluster.clerk()

	for i := 0; i < 80; i++ {
		ck.Put(fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%03d-%s", i, "padding-padding"))
	}

	deadline := time.Now().Add(5 * time.Second)
	controlled := false
	for time.Now().Before(deadline) {
		controlled = true
		for i := 0; i < cluster.n; i++ {
			if cluster.persisters[i].RaftStateSize() > 8192 {
				controlled = false
			}
		}
		if controlled {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !controlled {
		sizes := make([]int, cluster.n)
		for i := range sizes {
			sizes[i] = cluster.persisters[i].RaftStateSize()
		}
		t.Fatalf("raft state was not compacted: sizes=%v", sizes)
	}

	if got := ck.Get("key-040"); got != "value-040-padding-padding" {
		t.Fatalf("snapshot data mismatch: %q", got)
	}
}
