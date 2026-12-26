package raft

import (
	"bytes"
	"crypto/rand"
	"encoding/gob"
	"math/big"
	"sync"
	"sync/atomic"
	"time"
)

func init() {
	gob.Register(KVOp{})
}

type KVOp struct {
	Op       string // "Get", "Put", "Append"
	Key      string
	Value    string
	ClientId int64
	Seq      int64
}

type KVGetArgs struct {
	Key      string
	ClientId int64
	Seq      int64
}

type KVGetReply struct {
	WrongLeader bool
	Value       string
}

type KVPutAppendArgs struct {
	Key      string
	Value    string
	Op       string
	ClientId int64
	Seq      int64
}

type KVPutAppendReply struct {
	WrongLeader bool
}

type kvApplyResult struct {
	clientId int64
	seq      int64
	value    string
}

// KVServer provides a linearizable, fault-tolerant replicated key-value store
// atop Raft with at-most-once client deduplication and automatic log snapshotting.
type KVServer struct {
	mu           sync.Mutex
	me           int
	rf           *Raft
	applyCh      chan ApplyMsg
	persister    *Persister
	maxraftstate int

	dead     atomic.Int32
	stopOnce sync.Once
	stopCh   chan struct{}

	data        map[string]string
	lastSeq     map[int64]int64
	lastApplied int
	waitChs     map[int]chan kvApplyResult
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 256)
	kv := &KVServer{
		me:           me,
		rf:           Make(servers, me, persister, applyCh),
		applyCh:      applyCh,
		persister:    persister,
		maxraftstate: maxraftstate,
		stopCh:       make(chan struct{}),
		data:         make(map[string]string),
		lastSeq:      make(map[int64]int64),
		waitChs:      make(map[int]chan kvApplyResult),
	}

	kv.restoreSnapshotLocked(persister.ReadSnapshot())
	go kv.applierLoop()
	return kv
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

func (kv *KVServer) encodeSnapshotLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	_ = enc.Encode(kv.lastApplied)
	_ = enc.Encode(kv.data)
	_ = enc.Encode(kv.lastSeq)
	return buf.Bytes()
}

func (kv *KVServer) restoreSnapshotLocked(snap []byte) {
	if len(snap) == 0 {
		return
	}
	dec := gob.NewDecoder(bytes.NewBuffer(snap))
	var snapIdx int
	var data map[string]string
	var lastSeq map[int64]int64
	if dec.Decode(&snapIdx) != nil || dec.Decode(&data) != nil || dec.Decode(&lastSeq) != nil {
		return
	}
	if data == nil {
		data = make(map[string]string)
	}
	if lastSeq == nil {
		lastSeq = make(map[int64]int64)
	}
	kv.lastApplied = snapIdx
	kv.data = data
	kv.lastSeq = lastSeq
}

func (kv *KVServer) submitOp(op KVOp) (string, bool) {
	if kv.dead.Load() == 1 {
		return "", false
	}

	kv.mu.Lock()
	idx, startTerm, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.mu.Unlock()
		return "", false
	}
	ch := make(chan kvApplyResult, 1)
	kv.waitChs[idx] = ch
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		if cur, ok := kv.waitChs[idx]; ok && cur == ch {
			delete(kv.waitChs, idx)
		}
		kv.mu.Unlock()
	}()

	ticker := time.NewTicker(40 * time.Millisecond)
	defer ticker.Stop()
	timeout := time.NewTimer(480 * time.Millisecond)
	defer timeout.Stop()

	for {
		select {
		case res := <-ch:
			if res.clientId == op.ClientId && res.seq == op.Seq {
				return res.value, true
			}
			return "", false
		case <-ticker.C:
			curTerm, stillLeader := kv.rf.GetState()
			if !stillLeader || curTerm != startTerm {
				return "", false
			}
		case <-timeout.C:
			return "", false
		case <-kv.stopCh:
			return "", false
		}
	}
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	val, ok := kv.submitOp(KVOp{
		Op:       "Get",
		Key:      args.Key,
		ClientId: args.ClientId,
		Seq:      args.Seq,
	})
	if !ok {
		reply.WrongLeader = true
		return
	}
	reply.WrongLeader = false
	reply.Value = val
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	_, ok := kv.submitOp(KVOp{
		Op:       args.Op,
		Key:      args.Key,
		Value:    args.Value,
		ClientId: args.ClientId,
		Seq:      args.Seq,
	})
	reply.WrongLeader = !ok
}

func (kv *KVServer) applierLoop() {
	for {
		select {
		case <-kv.stopCh:
			return
		case msg, ok := <-kv.applyCh:
			if !ok {
				return
			}
			if msg.SnapshotValid {
				kv.mu.Lock()
				if msg.SnapshotIndex > kv.lastApplied {
					kv.restoreSnapshotLocked(msg.Snapshot)
					kv.lastApplied = msg.SnapshotIndex
					// Cancel any pending waiters at or below snapshot index so RPCs retry cleanly
					for wIdx, ch := range kv.waitChs {
						if wIdx <= msg.SnapshotIndex {
							select {
							case ch <- kvApplyResult{clientId: -1}:
							default:
							}
							delete(kv.waitChs, wIdx)
						}
					}
				}
				kv.mu.Unlock()
				continue
			}

			if !msg.CommandValid {
				continue
			}

			kv.mu.Lock()
			if msg.CommandIndex <= kv.lastApplied {
				kv.mu.Unlock()
				continue
			}
			kv.lastApplied = msg.CommandIndex

			var res kvApplyResult
			if op, isKV := msg.Command.(KVOp); isKV {
				if op.Op == "Put" || op.Op == "Append" {
					if op.Seq > kv.lastSeq[op.ClientId] {
						if op.Op == "Put" {
							kv.data[op.Key] = op.Value
						} else {
							kv.data[op.Key] += op.Value
						}
						kv.lastSeq[op.ClientId] = op.Seq
					}
				}
				res = kvApplyResult{
					clientId: op.ClientId,
					seq:      op.Seq,
					value:    kv.data[op.Key],
				}
			}

			if ch, waiting := kv.waitChs[msg.CommandIndex]; waiting {
				select {
				case ch <- res:
				default:
				}
				delete(kv.waitChs, msg.CommandIndex)
			}

			var snapBytes []byte
			snapIdx := kv.lastApplied
			if kv.maxraftstate > 0 && kv.persister.RaftStateSize() >= kv.maxraftstate {
				snapBytes = kv.encodeSnapshotLocked()
			}
			kv.mu.Unlock()

			if snapBytes != nil {
				kv.rf.Snapshot(snapIdx, snapBytes)
			}
		}
	}
}

func (kv *KVServer) Kill() {
	kv.dead.Store(1)
	kv.stopOnce.Do(func() {
		close(kv.stopCh)
	})
	kv.rf.Kill()
}

type Clerk struct {
	servers  []*ClientEnd
	clientId int64
	seq      atomic.Int64
	leaderMu sync.Mutex
	leaderId int
}

func cryptoRandInt64() int64 {
	max := big.NewInt(int64(1) << 62)
	val, err := rand.Int(rand.Reader, max)
	if err != nil {
		return time.Now().UnixNano()
	}
	return val.Int64() + 1
}

func MakeClerk(servers []*ClientEnd) *Clerk {
	return &Clerk{
		servers:  servers,
		clientId: cryptoRandInt64(),
	}
}

func (ck *Clerk) getLeader() int {
	ck.leaderMu.Lock()
	defer ck.leaderMu.Unlock()
	return ck.leaderId
}

func (ck *Clerk) setLeader(id int) {
	ck.leaderMu.Lock()
	ck.leaderId = id
	ck.leaderMu.Unlock()
}

func (ck *Clerk) Get(key string) string {
	seq := ck.seq.Add(1)
	args := &KVGetArgs{
		Key:      key,
		ClientId: ck.clientId,
		Seq:      seq,
	}
	n := len(ck.servers)
	if n == 0 {
		return ""
	}
	start := ck.getLeader()
	for {
		for offset := 0; offset < n; offset++ {
			srv := (start + offset) % n
			var reply KVGetReply
			if ck.servers[srv].Call("KVServer.Get", args, &reply) && !reply.WrongLeader {
				ck.setLeader(srv)
				return reply.Value
			}
		}
		start = (start + 1) % n
		time.Sleep(15 * time.Millisecond)
	}
}

func (ck *Clerk) putAppend(key, value, op string) {
	seq := ck.seq.Add(1)
	args := &KVPutAppendArgs{
		Key:      key,
		Value:    value,
		Op:       op,
		ClientId: ck.clientId,
		Seq:      seq,
	}
	n := len(ck.servers)
	if n == 0 {
		return
	}
	start := ck.getLeader()
	for {
		for offset := 0; offset < n; offset++ {
			srv := (start + offset) % n
			var reply KVPutAppendReply
			if ck.servers[srv].Call("KVServer.PutAppend", args, &reply) && !reply.WrongLeader {
				ck.setLeader(srv)
				return
			}
		}
		start = (start + 1) % n
		time.Sleep(15 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.putAppend(key, value, "Put")
}

func (ck *Clerk) Append(key, value string) {
	ck.putAppend(key, value, "Append")
}
