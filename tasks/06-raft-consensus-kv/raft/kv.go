package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

func init() {
	gob.Register(Op{})
}

// Op is the replicated command for the linearizable KV service.
type Op struct {
	Op       string // "Get" | "Put" | "Append"
	Key      string
	Value    string
	ClientId int64
	SeqNum   int64
}

type KVGetArgs struct {
	Key      string
	ClientId int64
	SeqNum   int64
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
	SeqNum   int64
}

type KVPutAppendReply struct {
	WrongLeader bool
}

// LastOp records the newest executed sequence number per client (and the
// cached read value for deduplicated Gets).
type LastOp struct {
	SeqNum int64
	Value  string
}

type kvSnapshot struct {
	Data        map[string]string
	LastResult  map[int64]LastOp
	LastApplied int
}

// KVServer is a linearizable fault-tolerant KV store built on Raft with
// at-most-once execution via client dedup and automatic log compaction.
type KVServer struct {
	mu           sync.Mutex
	me           int
	rf           *Raft
	applyCh      chan ApplyMsg
	persister    *Persister
	maxraftstate int
	dead         atomic.Int32

	data        map[string]string
	lastResult  map[int64]LastOp
	lastApplied int
	notify      map[int]chan Op
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 512)
	kv := &KVServer{
		me:           me,
		applyCh:      applyCh,
		persister:    persister,
		maxraftstate: maxraftstate,
		data:         make(map[string]string),
		lastResult:   make(map[int64]LastOp),
		notify:       make(map[int]chan Op),
	}
	// Restore from an existing snapshot (crash recovery).
	if snap := persister.ReadSnapshot(); len(snap) > 0 {
		if st, err := decodeKVSnap(snap); err == nil {
			kv.data = st.Data
			kv.lastResult = st.LastResult
			kv.lastApplied = st.LastApplied
			if kv.data == nil {
				kv.data = make(map[string]string)
			}
			if kv.lastResult == nil {
				kv.lastResult = make(map[int64]LastOp)
			}
		}
	}
	kv.rf = Make(servers, me, persister, applyCh)
	go kv.applier()
	return kv
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

func encodeKVSnap(st *kvSnapshot) []byte {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(st); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func decodeKVSnap(data []byte) (*kvSnapshot, error) {
	st := &kvSnapshot{}
	r := bytes.NewBuffer(data)
	if err := gob.NewDecoder(r).Decode(st); err != nil {
		return nil, err
	}
	return st, nil
}

func (kv *KVServer) applier() {
	for {
		select {
		case msg, ok := <-kv.applyCh:
			if !ok {
				return
			}
			if kv.dead.Load() == 1 {
				return
			}
			kv.processApply(&msg)
		case <-time.After(50 * time.Millisecond):
			if kv.dead.Load() == 1 {
				return
			}
		}
	}
}

func (kv *KVServer) processApply(msg *ApplyMsg) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if msg.SnapshotValid {
		if st, err := decodeKVSnap(msg.Snapshot); err == nil {
			kv.data = st.Data
			kv.lastResult = st.LastResult
			if kv.data == nil {
				kv.data = make(map[string]string)
			}
			if kv.lastResult == nil {
				kv.lastResult = make(map[int64]LastOp)
			}
			if st.LastApplied > kv.lastApplied {
				kv.lastApplied = st.LastApplied
			}
		}
		if msg.SnapshotIndex > kv.lastApplied {
			kv.lastApplied = msg.SnapshotIndex
		}
		return
	}

	if msg.CommandIndex <= kv.lastApplied {
		return
	}

	op, isOp := msg.Command.(Op)
	if isOp {
		lo, seen := kv.lastResult[op.ClientId]
		if !seen || op.SeqNum > lo.SeqNum {
			switch op.Op {
			case "Put":
				kv.data[op.Key] = op.Value
			case "Append":
				kv.data[op.Key] += op.Value
			}
			value := ""
			if op.Op == "Get" {
				value = kv.data[op.Key]
			}
			kv.lastResult[op.ClientId] = LastOp{SeqNum: op.SeqNum, Value: value}
		}
		// duplicates (op.SeqNum <= lastResult.SeqNum) are no-ops: the
		// at-most-once guarantee.
	}
	kv.lastApplied = msg.CommandIndex

	if ch, ok := kv.notify[msg.CommandIndex]; ok {
		delete(kv.notify, msg.CommandIndex)
		select {
		case ch <- op:
		default:
		}
	}

	// Automatic log compaction when the Raft state grows too large.
	if kv.maxraftstate > 0 && kv.persister.RaftStateSize() >= kv.maxraftstate {
		snap := encodeKVSnap(&kvSnapshot{
			Data:        kv.data,
			LastResult:  kv.lastResult,
			LastApplied: kv.lastApplied,
		})
		kv.rf.Snapshot(kv.lastApplied, snap)
	}
}

// submit routes op through Raft and waits (dedup-aware) for it to be
// applied. Returns (value, ok); ok=false means retry with a new leader.
func (kv *KVServer) submit(op Op) (string, bool) {
	for {
		if kv.dead.Load() == 1 {
			return "", false
		}
		kv.mu.Lock()
		if lo, ok := kv.lastResult[op.ClientId]; ok && lo.SeqNum >= op.SeqNum {
			if op.Op == "Get" {
				v := lo.Value
				kv.mu.Unlock()
				return v, true
			}
			kv.mu.Unlock()
			return "", true
		}
		kv.mu.Unlock()

		index, _, isLeader := kv.rf.Start(op)
		if !isLeader {
			return "", false
		}

		kv.mu.Lock()
		if lo, ok := kv.lastResult[op.ClientId]; ok && lo.SeqNum >= op.SeqNum {
			kv.mu.Unlock()
			if op.Op == "Get" {
				return lo.Value, true
			}
			return "", true
		}
		ch, exists := kv.notify[index]
		if !exists {
			ch = make(chan Op, 1)
			kv.notify[index] = ch
		}
		kv.mu.Unlock()

		deadline := time.Now().Add(600 * time.Millisecond)
		for {
			select {
			case <-ch:
				kv.mu.Lock()
				lo, ok := kv.lastResult[op.ClientId]
				kv.mu.Unlock()
				if ok && lo.SeqNum >= op.SeqNum {
					if op.Op == "Get" {
						return lo.Value, true
					}
					return "", true
				}
				// The entry at this index was not our command (leader
				// changed): retry from scratch.
				return "", false
			case <-time.After(100 * time.Millisecond):
				if kv.dead.Load() == 1 {
					kv.mu.Lock()
					if kv.notify[index] == ch {
						delete(kv.notify, index)
					}
					kv.mu.Unlock()
					return "", false
				}
				if _, stillLeader := kv.rf.GetState(); !stillLeader {
					kv.mu.Lock()
					if kv.notify[index] == ch {
						delete(kv.notify, index)
					}
					kv.mu.Unlock()
					return "", false
				}
				if time.Now().After(deadline) {
					kv.mu.Lock()
					if kv.notify[index] == ch {
						delete(kv.notify, index)
					}
					kv.mu.Unlock()
					return "", false
				}
			}
		}
	}
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	op := Op{Op: "Get", Key: args.Key, ClientId: args.ClientId, SeqNum: args.SeqNum}
	value, ok := kv.submit(op)
	if !ok {
		reply.WrongLeader = true
		return
	}
	reply.Value = value
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	op := Op{Op: args.Op, Key: args.Key, Value: args.Value, ClientId: args.ClientId, SeqNum: args.SeqNum}
	_, ok := kv.submit(op)
	if !ok {
		reply.WrongLeader = true
	}
}

func (kv *KVServer) Kill() {
	kv.dead.Store(1)
	kv.rf.Kill()
}

// Clerk retries across leader changes until the operation commits.
type Clerk struct {
	servers []*ClientEnd
	mu      sync.Mutex
	leader  int
	id      int64
	seq     int64
}

func MakeClerk(servers []*ClientEnd) *Clerk {
	return &Clerk{
		servers: servers,
		leader:  rand.Intn(len(servers)),
		id:      time.Now().UnixNano() ^ rand.Int63(),
	}
}

func (ck *Clerk) nextSeq() int64 {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seq++
	return ck.seq
}

func (ck *Clerk) rotateLeader(from int) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	if ck.leader == from {
		ck.leader = (from + 1) % len(ck.servers)
	}
}

func (ck *Clerk) leaderIndex() int {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	return ck.leader
}

func (ck *Clerk) Get(key string) string {
	seq := ck.nextSeq()
	for {
		li := ck.leaderIndex()
		var reply KVGetReply
		if ck.servers[li].Call("KVServer.Get", &KVGetArgs{
			Key: key, ClientId: ck.id, SeqNum: seq,
		}, &reply) && !reply.WrongLeader {
			return reply.Value
		}
		ck.rotateLeader(li)
		time.Sleep(3 * time.Millisecond)
	}
}

func (ck *Clerk) putAppend(key, value, op string) {
	seq := ck.nextSeq() // one seq per logical op: retries stay deduplicated
	for {
		li := ck.leaderIndex()
		var reply KVPutAppendReply
		if ck.servers[li].Call("KVServer.PutAppend", &KVPutAppendArgs{
			Key: key, Value: value, Op: op, ClientId: ck.id, SeqNum: seq,
		}, &reply) && !reply.WrongLeader {
			return
		}
		ck.rotateLeader(li)
		time.Sleep(3 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.putAppend(key, value, "Put")
}

func (ck *Clerk) Append(key, value string) {
	ck.putAppend(key, value, "Append")
}
