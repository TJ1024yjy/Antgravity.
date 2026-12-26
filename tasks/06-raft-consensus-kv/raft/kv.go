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
	gob.Register(Op{})
}

type Op struct {
	Type     string // "Get", "Put", "Append"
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

type opResult struct {
	op    Op
	value string
}

type kvSnapshotState struct {
	Data    map[string]string
	LastSeq map[int64]int64
}

type KVServer struct {
	mu           sync.Mutex
	me           int
	rf           *Raft
	persister    *Persister
	maxraftstate int
	applyCh      chan ApplyMsg
	dead         atomic.Int32
	stopCh       chan struct{}
	stopOnce     sync.Once

	data        map[string]string
	lastSeq     map[int64]int64
	lastApplied int
	waitCh      map[int]chan opResult
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 1024)
	kv := &KVServer{
		me:           me,
		persister:    persister,
		maxraftstate: maxraftstate,
		applyCh:      applyCh,
		stopCh:       make(chan struct{}),
		data:         make(map[string]string),
		lastSeq:      make(map[int64]int64),
		waitCh:       make(map[int]chan opResult),
	}
	kv.restoreSnapshotLocked(persister.ReadSnapshot())
	kv.rf = Make(servers, me, persister, applyCh)
	go kv.applier()
	return kv
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

func (kv *KVServer) encodeSnapshotLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(kvSnapshotState{
		Data:    kv.data,
		LastSeq: kv.lastSeq,
	}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVServer) restoreSnapshotLocked(data []byte) {
	if len(data) == 0 {
		return
	}
	var st kvSnapshotState
	dec := gob.NewDecoder(bytes.NewBuffer(data))
	if err := dec.Decode(&st); err != nil {
		return
	}
	if st.Data != nil {
		kv.data = st.Data
	} else {
		kv.data = make(map[string]string)
	}
	if st.LastSeq != nil {
		kv.lastSeq = st.LastSeq
	} else {
		kv.lastSeq = make(map[int64]int64)
	}
}

func (kv *KVServer) waitForOp(op Op) (string, bool) {
	idx, term, isLeader := kv.rf.Start(op)
	if !isLeader {
		return "", false
	}

	ch := make(chan opResult, 1)
	kv.mu.Lock()
	kv.waitCh[idx] = ch
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		if kv.waitCh[idx] == ch {
			delete(kv.waitCh, idx)
		}
		kv.mu.Unlock()
	}()

	ticker := time.NewTicker(40 * time.Millisecond)
	defer ticker.Stop()
	timer := time.NewTimer(800 * time.Millisecond)
	defer timer.Stop()

	for {
		select {
		case res := <-ch:
			if res.op.ClientId == op.ClientId && res.op.SeqNum == op.SeqNum {
				return res.value, true
			}
			return "", false
		case <-ticker.C:
			curTerm, stillLeader := kv.rf.GetState()
			if !stillLeader || curTerm != term || kv.dead.Load() == 1 {
				return "", false
			}
		case <-timer.C:
			return "", false
		case <-kv.stopCh:
			return "", false
		}
	}
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	op := Op{
		Type:     "Get",
		Key:      args.Key,
		ClientId: args.ClientId,
		SeqNum:   args.SeqNum,
	}
	val, ok := kv.waitForOp(op)
	if !ok {
		reply.WrongLeader = true
		return
	}
	reply.Value = val
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	op := Op{
		Type:     args.Op,
		Key:      args.Key,
		Value:    args.Value,
		ClientId: args.ClientId,
		SeqNum:   args.SeqNum,
	}
	_, ok := kv.waitForOp(op)
	if !ok {
		reply.WrongLeader = true
	}
}

func (kv *KVServer) applier() {
	for {
		var msg ApplyMsg
		select {
		case msg = <-kv.applyCh:
		case <-kv.stopCh:
			return
		}

		if msg.SnapshotValid {
			kv.mu.Lock()
			if msg.SnapshotIndex > kv.lastApplied {
				kv.restoreSnapshotLocked(msg.Snapshot)
				kv.lastApplied = msg.SnapshotIndex
			}
			kv.mu.Unlock()
			continue
		}

		if !msg.CommandValid {
			continue
		}

		op, ok := msg.Command.(Op)
		if !ok {
			continue
		}

		kv.mu.Lock()
		if msg.CommandIndex <= kv.lastApplied {
			kv.mu.Unlock()
			continue
		}
		kv.lastApplied = msg.CommandIndex

		if op.Type == "Put" {
			if op.SeqNum == 0 || op.SeqNum > kv.lastSeq[op.ClientId] {
				kv.data[op.Key] = op.Value
				if op.SeqNum > 0 {
					kv.lastSeq[op.ClientId] = op.SeqNum
				}
			}
		} else if op.Type == "Append" {
			if op.SeqNum == 0 || op.SeqNum > kv.lastSeq[op.ClientId] {
				kv.data[op.Key] += op.Value
				if op.SeqNum > 0 {
					kv.lastSeq[op.ClientId] = op.SeqNum
				}
			}
		}

		val := ""
		if op.Type == "Get" {
			val = kv.data[op.Key]
		}

		if ch, exists := kv.waitCh[msg.CommandIndex]; exists {
			select {
			case ch <- opResult{op: op, value: val}:
			default:
			}
		}

		var snapBytes []byte
		snapIdx := 0
		if kv.maxraftstate > 0 && kv.persister.RaftStateSize() >= kv.maxraftstate {
			snapBytes = kv.encodeSnapshotLocked()
			snapIdx = kv.lastApplied
		}
		kv.mu.Unlock()

		if snapBytes != nil {
			kv.rf.Snapshot(snapIdx, snapBytes)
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

func nrand() int64 {
	max := big.NewInt(int64(1) << 62)
	bigx, _ := rand.Int(rand.Reader, max)
	return bigx.Int64()
}

type Clerk struct {
	mu       sync.Mutex
	servers  []*ClientEnd
	clientId int64
	seqNum   int64
	leaderId int
}

func MakeClerk(servers []*ClientEnd) *Clerk {
	return &Clerk{
		servers:  servers,
		clientId: nrand(),
	}
}

func (ck *Clerk) Get(key string) string {
	ck.mu.Lock()
	ck.seqNum++
	seq := ck.seqNum
	cid := ck.clientId
	idx := ck.leaderId
	ck.mu.Unlock()

	args := &KVGetArgs{Key: key, ClientId: cid, SeqNum: seq}
	attempts := 0
	for {
		var reply KVGetReply
		if ck.servers[idx].Call("KVServer.Get", args, &reply) && !reply.WrongLeader {
			ck.mu.Lock()
			ck.leaderId = idx
			ck.mu.Unlock()
			return reply.Value
		}
		idx = (idx + 1) % len(ck.servers)
		attempts++
		if attempts%len(ck.servers) == 0 {
			time.Sleep(15 * time.Millisecond)
		}
	}
}

func (ck *Clerk) putAppend(key, value, op string) {
	ck.mu.Lock()
	ck.seqNum++
	seq := ck.seqNum
	cid := ck.clientId
	idx := ck.leaderId
	ck.mu.Unlock()

	args := &KVPutAppendArgs{Key: key, Value: value, Op: op, ClientId: cid, SeqNum: seq}
	attempts := 0
	for {
		var reply KVPutAppendReply
		if ck.servers[idx].Call("KVServer.PutAppend", args, &reply) && !reply.WrongLeader {
			ck.mu.Lock()
			ck.leaderId = idx
			ck.mu.Unlock()
			return
		}
		idx = (idx + 1) % len(ck.servers)
		attempts++
		if attempts%len(ck.servers) == 0 {
			time.Sleep(15 * time.Millisecond)
		}
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.putAppend(key, value, "Put")
}

func (ck *Clerk) Append(key, value string) {
	ck.putAppend(key, value, "Append")
}
