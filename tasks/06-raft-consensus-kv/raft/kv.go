package raft

import (
	"bytes"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"time"
)

const (
	opGet    = "Get"
	opPut    = "Put"
	opAppend = "Append"

	kvWaitPollInterval = 50 * time.Millisecond
	kvWaitTimeout      = 600 * time.Millisecond
	clerkRetryBackoff  = 15 * time.Millisecond
)

var nextClerkID atomic.Int64

func init() {
	gob.Register(Op{})
}

// Op is the command payload replicated through Raft for the KV state machine.
type Op struct {
	Type     string
	Key      string
	Value    string
	ClientId int64
	SeqNum   int64
}

type kvSnapshot struct {
	Data           map[string]string
	LastAppliedSeq map[int64]int64
	LastApplied    int
}

type applyResult struct {
	ok       bool
	clientId int64
	seqNum   int64
	value    string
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

// KVServer implements a linearizable, fault-tolerant key-value store backed by
// Raft with at-most-once client deduplication and automatic log compaction.
type KVServer struct {
	mu           sync.Mutex
	me           int
	rf           *Raft
	persister    *Persister
	applyCh      chan ApplyMsg
	dead         atomic.Int32
	maxraftstate int

	data           map[string]string
	lastAppliedSeq map[int64]int64
	lastApplied    int
	waiters        map[int]chan applyResult

	stopCh   chan struct{}
	stopOnce sync.Once
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 128)
	kv := &KVServer{
		me:             me,
		persister:      persister,
		applyCh:        applyCh,
		maxraftstate:   maxraftstate,
		data:           make(map[string]string),
		lastAppliedSeq: make(map[int64]int64),
		waiters:        make(map[int]chan applyResult),
		stopCh:         make(chan struct{}),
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
	snap := kvSnapshot{
		Data:           kv.data,
		LastAppliedSeq: kv.lastAppliedSeq,
		LastApplied:    kv.lastApplied,
	}
	if err := enc.Encode(snap); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVServer) restoreSnapshotLocked(raw []byte) {
	if len(raw) == 0 {
		return
	}
	var snap kvSnapshot
	dec := gob.NewDecoder(bytes.NewBuffer(raw))
	if err := dec.Decode(&snap); err != nil {
		panic(err)
	}
	if snap.Data == nil {
		snap.Data = make(map[string]string)
	}
	if snap.LastAppliedSeq == nil {
		snap.LastAppliedSeq = make(map[int64]int64)
	}
	kv.data = snap.Data
	kv.lastAppliedSeq = snap.LastAppliedSeq
	kv.lastApplied = snap.LastApplied
}

func (kv *KVServer) executeOp(op Op) (string, bool) {
	if kv.dead.Load() == 1 {
		return "", false
	}
	index, startTerm, isLeader := kv.rf.Start(op)
	if !isLeader {
		return "", false
	}

	ch := make(chan applyResult, 1)
	kv.mu.Lock()
	if kv.lastApplied >= index {
		kv.mu.Unlock()
		return "", false
	}
	kv.waiters[index] = ch
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		if cur, ok := kv.waiters[index]; ok && cur == ch {
			delete(kv.waiters, index)
		}
		kv.mu.Unlock()
	}()

	poll := time.NewTicker(kvWaitPollInterval)
	defer poll.Stop()
	timeout := time.NewTimer(kvWaitTimeout)
	defer timeout.Stop()

	for {
		select {
		case res := <-ch:
			if res.ok && res.clientId == op.ClientId && res.seqNum == op.SeqNum {
				return res.value, true
			}
			return "", false
		case <-kv.stopCh:
			return "", false
		case <-timeout.C:
			return "", false
		case <-poll.C:
			curTerm, stillLeader := kv.rf.GetState()
			if !stillLeader || curTerm != startTerm {
				return "", false
			}
		}
	}
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	op := Op{
		Type:     opGet,
		Key:      args.Key,
		ClientId: args.ClientId,
		SeqNum:   args.SeqNum,
	}
	val, ok := kv.executeOp(op)
	if !ok {
		reply.WrongLeader = true
		return
	}
	reply.Value = val
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	if args.Op != opPut && args.Op != opAppend {
		reply.WrongLeader = true
		return
	}
	op := Op{
		Type:     args.Op,
		Key:      args.Key,
		Value:    args.Value,
		ClientId: args.ClientId,
		SeqNum:   args.SeqNum,
	}
	_, ok := kv.executeOp(op)
	if !ok {
		reply.WrongLeader = true
	}
}

func (kv *KVServer) applier() {
	for {
		select {
		case <-kv.stopCh:
			return
		case msg, ok := <-kv.applyCh:
			if !ok {
				return
			}
			if msg.SnapshotValid {
				kv.applySnapshot(msg)
			} else if msg.CommandValid {
				kv.applyCommand(msg)
			}
		}
	}
}

func (kv *KVServer) applySnapshot(msg ApplyMsg) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if msg.SnapshotIndex <= kv.lastApplied {
		return
	}
	kv.restoreSnapshotLocked(msg.Snapshot)
	if kv.lastApplied < msg.SnapshotIndex {
		kv.lastApplied = msg.SnapshotIndex
	}
	for idx, ch := range kv.waiters {
		if idx <= msg.SnapshotIndex {
			ch <- applyResult{ok: false}
			delete(kv.waiters, idx)
		}
	}
}

func (kv *KVServer) applyCommand(msg ApplyMsg) {
	var snapIdx int
	var snapData []byte

	kv.mu.Lock()
	if msg.CommandIndex <= kv.lastApplied {
		kv.mu.Unlock()
		return
	}
	op, isOp := msg.Command.(Op)
	var res applyResult
	if isOp {
		res = applyResult{
			ok:       true,
			clientId: op.ClientId,
			seqNum:   op.SeqNum,
		}
		if op.Type == opGet {
			res.value = kv.data[op.Key]
		} else if op.ClientId == 0 || op.SeqNum > kv.lastAppliedSeq[op.ClientId] {
			if op.Type == opPut {
				kv.data[op.Key] = op.Value
			} else if op.Type == opAppend {
				kv.data[op.Key] += op.Value
			}
			if op.ClientId != 0 {
				kv.lastAppliedSeq[op.ClientId] = op.SeqNum
			}
		}
	}
	kv.lastApplied = msg.CommandIndex
	if ch, exists := kv.waiters[msg.CommandIndex]; exists {
		ch <- res
		delete(kv.waiters, msg.CommandIndex)
	}
	if kv.maxraftstate > 0 && kv.persister.RaftStateSize() >= kv.maxraftstate {
		snapIdx = kv.lastApplied
		snapData = kv.encodeSnapshotLocked()
	}
	kv.mu.Unlock()

	if snapData != nil {
		kv.rf.Snapshot(snapIdx, snapData)
	}
}

func (kv *KVServer) Kill() {
	kv.dead.Store(1)
	kv.stopOnce.Do(func() {
		close(kv.stopCh)
	})
	kv.rf.Kill()
}

// Clerk is a retry-capable linearizable client for KVServer.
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
		clientId: nextClerkID.Add(1),
	}
}

func (ck *Clerk) nextRequestMeta() (int64, int64, int) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seqNum++
	return ck.clientId, ck.seqNum, ck.leaderId
}

func (ck *Clerk) setLeader(id int) {
	ck.mu.Lock()
	ck.leaderId = id
	ck.mu.Unlock()
}

func (ck *Clerk) Get(key string) string {
	if len(ck.servers) == 0 {
		return ""
	}
	clientId, seqNum, server := ck.nextRequestMeta()
	args := &KVGetArgs{
		Key:      key,
		ClientId: clientId,
		SeqNum:   seqNum,
	}
	n := len(ck.servers)
	attempts := 0
	for {
		var reply KVGetReply
		if ck.servers[server].Call("KVServer.Get", args, &reply) && !reply.WrongLeader {
			ck.setLeader(server)
			return reply.Value
		}
		server = (server + 1) % n
		attempts++
		if attempts%n == 0 {
			time.Sleep(clerkRetryBackoff)
		}
	}
}

func (ck *Clerk) putAppend(key, value, op string) {
	if len(ck.servers) == 0 {
		return
	}
	clientId, seqNum, server := ck.nextRequestMeta()
	args := &KVPutAppendArgs{
		Key:      key,
		Value:    value,
		Op:       op,
		ClientId: clientId,
		SeqNum:   seqNum,
	}
	n := len(ck.servers)
	attempts := 0
	for {
		var reply KVPutAppendReply
		if ck.servers[server].Call("KVServer.PutAppend", args, &reply) && !reply.WrongLeader {
			ck.setLeader(server)
			return
		}
		server = (server + 1) % n
		attempts++
		if attempts%n == 0 {
			time.Sleep(clerkRetryBackoff)
		}
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.putAppend(key, value, opPut)
}

func (ck *Clerk) Append(key, value string) {
	ck.putAppend(key, value, opAppend)
}
