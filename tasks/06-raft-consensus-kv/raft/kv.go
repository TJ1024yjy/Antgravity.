package raft

import (
	"bytes"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"time"
)

func init() {
	gob.Register(Op{})
}

const (
	kvOpTimeout         = 500 * time.Millisecond
	kvLeaderCheckPeriod = 30 * time.Millisecond
	clerkRetryDelay     = 15 * time.Millisecond
)

type KVGetArgs struct {
	Key      string
	ClientID int64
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
	ClientID int64
	SeqNum   int64
}

type KVPutAppendReply struct {
	WrongLeader bool
}

// Op is the command replicated in the Raft log for KVServer.
type Op struct {
	Kind     string // "Get", "Put", "Append"
	Key      string
	Value    string
	ClientID int64
	SeqNum   int64
}

type kvOpResult struct {
	Kind     string
	Key      string
	ClientID int64
	SeqNum   int64
	Value    string
	Err      string
}

type kvWaiter struct {
	ch chan kvOpResult
}

func (w *kvWaiter) notify(res kvOpResult) {
	select {
	case w.ch <- res:
	default:
	}
}

type kvSnapshot struct {
	Data        map[string]string
	LastSeq     map[int64]int64
	LastApplied int
}

// KVServer implements a linearizable fault-tolerant key-value store backed by Raft.
type KVServer struct {
	mu           sync.Mutex
	me           int
	rf           *Raft
	persister    *Persister
	maxraftstate int
	applyCh      chan ApplyMsg
	dead         atomic.Int32
	killCh       chan struct{}

	data        map[string]string
	lastSeq     map[int64]int64
	lastApplied int
	waiters     map[int]*kvWaiter
}

// StartKVServer initializes and starts a KVServer backed by a Raft peer.
func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 256)
	kv := &KVServer{
		me:           me,
		persister:    persister,
		maxraftstate: maxraftstate,
		applyCh:      applyCh,
		killCh:       make(chan struct{}),
		data:         make(map[string]string),
		lastSeq:      make(map[int64]int64),
		waiters:      make(map[int]*kvWaiter),
	}

	if snap := persister.ReadSnapshot(); len(snap) > 0 {
		kv.restoreSnapshotLocked(snap, 0)
	}

	kv.rf = Make(servers, me, persister, applyCh)
	if idx := kv.rf.lastIncludedIndexSafe(); kv.lastApplied < idx {
		kv.lastApplied = idx
	}

	go kv.applier()
	return kv
}

// Raft returns the underlying Raft instance for RPC service registration and testing.
func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

// Kill shuts down the KVServer and its underlying Raft peer.
func (kv *KVServer) Kill() {
	if kv.dead.CompareAndSwap(0, 1) {
		close(kv.killCh)
		kv.rf.Kill()
		kv.mu.Lock()
		for idx, w := range kv.waiters {
			w.notify(kvOpResult{Err: "Killed"})
			delete(kv.waiters, idx)
		}
		kv.mu.Unlock()
	}
}

// Killed reports whether Kill() has been called on this KVServer.
func (kv *KVServer) Killed() bool {
	return kv.dead.Load() == 1
}

// Get handles linearizable Get RPCs by committing the read through Raft.
func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	if kv.Killed() {
		reply.WrongLeader = true
		return
	}
	op := Op{
		Kind:     "Get",
		Key:      args.Key,
		ClientID: args.ClientID,
		SeqNum:   args.SeqNum,
	}
	val, ok := kv.executeOp(op)
	if !ok {
		reply.WrongLeader = true
		return
	}
	reply.WrongLeader = false
	reply.Value = val
}

// PutAppend handles linearizable Put and Append RPCs with at-most-once deduplication.
func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	if kv.Killed() {
		reply.WrongLeader = true
		return
	}

	// Fast path for already-applied duplicate writes on the current leader.
	if args.ClientID != 0 && args.SeqNum > 0 {
		if _, isLeader := kv.rf.GetState(); !isLeader {
			reply.WrongLeader = true
			return
		}
		kv.mu.Lock()
		dup := kv.lastSeq[args.ClientID] >= args.SeqNum
		kv.mu.Unlock()
		if dup {
			reply.WrongLeader = false
			return
		}
	}

	op := Op{
		Kind:     args.Op,
		Key:      args.Key,
		Value:    args.Value,
		ClientID: args.ClientID,
		SeqNum:   args.SeqNum,
	}
	_, ok := kv.executeOp(op)
	if !ok {
		reply.WrongLeader = true
		return
	}
	reply.WrongLeader = false
}

func (kv *KVServer) executeOp(op Op) (string, bool) {
	kv.mu.Lock()
	if kv.Killed() {
		kv.mu.Unlock()
		return "", false
	}

	// Hold kv.mu across rf.Start + waiter registration (strict lock order: kv.mu -> rf.mu)
	// so applier cannot apply index before waiter is registered.
	index, term, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.mu.Unlock()
		return "", false
	}

	if old, exists := kv.waiters[index]; exists {
		old.notify(kvOpResult{Err: "Superseded"})
	}
	w := &kvWaiter{ch: make(chan kvOpResult, 1)}
	kv.waiters[index] = w
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		if kv.waiters[index] == w {
			delete(kv.waiters, index)
		}
		kv.mu.Unlock()
	}()

	deadline := time.NewTimer(kvOpTimeout)
	defer deadline.Stop()
	ticker := time.NewTicker(kvLeaderCheckPeriod)
	defer ticker.Stop()

	for {
		select {
		case res := <-w.ch:
			if res.Err != "" {
				return "", false
			}
			if res.Kind != op.Kind || res.Key != op.Key || res.ClientID != op.ClientID || res.SeqNum != op.SeqNum {
				return "", false
			}
			if op.ClientID == 0 {
				if curTerm, _ := kv.rf.GetState(); curTerm != term {
					return "", false
				}
			}
			return res.Value, true
		case <-ticker.C:
			curTerm, stillLeader := kv.rf.GetState()
			if !stillLeader || curTerm != term {
				return "", false
			}
		case <-deadline.C:
			return "", false
		case <-kv.killCh:
			return "", false
		}
	}
}

func (kv *KVServer) applier() {
	for {
		select {
		case <-kv.killCh:
			return
		case msg := <-kv.applyCh:
			if kv.Killed() {
				return
			}
			if msg.SnapshotValid {
				kv.applySnapshot(msg)
				continue
			}
			if !msg.CommandValid {
				continue
			}
			kv.applyCommand(msg)
		}
	}
}

func (kv *KVServer) applyCommand(msg ApplyMsg) {
	op, ok := msg.Command.(Op)
	if !ok {
		return
	}

	kv.mu.Lock()
	if msg.CommandIndex <= kv.lastApplied {
		kv.mu.Unlock()
		return
	}
	kv.lastApplied = msg.CommandIndex

	res := kvOpResult{
		Kind:     op.Kind,
		Key:      op.Key,
		ClientID: op.ClientID,
		SeqNum:   op.SeqNum,
	}

	switch op.Kind {
	case "Get":
		res.Value = kv.data[op.Key]
	case "Put":
		if op.ClientID == 0 || op.SeqNum > kv.lastSeq[op.ClientID] {
			kv.data[op.Key] = op.Value
			if op.ClientID != 0 {
				kv.lastSeq[op.ClientID] = op.SeqNum
			}
		}
	case "Append":
		if op.ClientID == 0 || op.SeqNum > kv.lastSeq[op.ClientID] {
			kv.data[op.Key] += op.Value
			if op.ClientID != 0 {
				kv.lastSeq[op.ClientID] = op.SeqNum
			}
		}
	}

	if w, exists := kv.waiters[msg.CommandIndex]; exists {
		w.notify(res)
		delete(kv.waiters, msg.CommandIndex)
	}

	var snap []byte
	var snapIdx int
	if kv.maxraftstate > 0 && kv.persister.RaftStateSize() >= kv.maxraftstate {
		snap = kv.encodeSnapshotLocked()
		snapIdx = kv.lastApplied
	}
	kv.mu.Unlock()

	if snap != nil {
		kv.rf.Snapshot(snapIdx, snap)
	}
}

func (kv *KVServer) applySnapshot(msg ApplyMsg) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if msg.SnapshotIndex <= kv.lastApplied {
		return
	}
	kv.restoreSnapshotLocked(msg.Snapshot, msg.SnapshotIndex)
	for idx, w := range kv.waiters {
		if idx <= msg.SnapshotIndex {
			w.notify(kvOpResult{Err: "SnapshotInstalled"})
			delete(kv.waiters, idx)
		}
	}
}

func (kv *KVServer) encodeSnapshotLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	snap := kvSnapshot{
		Data:        kv.data,
		LastSeq:     kv.lastSeq,
		LastApplied: kv.lastApplied,
	}
	if err := enc.Encode(snap); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVServer) restoreSnapshotLocked(raw []byte, snapIndex int) {
	if len(raw) == 0 {
		kv.data = make(map[string]string)
		kv.lastSeq = make(map[int64]int64)
		if snapIndex > kv.lastApplied {
			kv.lastApplied = snapIndex
		}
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
	if snap.LastSeq == nil {
		snap.LastSeq = make(map[int64]int64)
	}
	kv.data = snap.Data
	kv.lastSeq = snap.LastSeq
	if snapIndex > kv.lastApplied {
		kv.lastApplied = snapIndex
	}
	if snap.LastApplied > kv.lastApplied {
		kv.lastApplied = snap.LastApplied
	}
}

func newClientID() int64 {
	var b [8]byte
	for {
		if _, err := crand.Read(b[:]); err == nil {
			v := int64(binary.LittleEndian.Uint64(b[:]) & ((1 << 63) - 1))
			if v != 0 {
				return v
			}
		} else {
			v := time.Now().UnixNano() & ((1 << 63) - 1)
			if v != 0 {
				return v
			}
		}
	}
}

// Clerk is a linearizable KV client with leader caching, automatic retry, and dedup sequencing.
type Clerk struct {
	mu       sync.Mutex
	servers  []*ClientEnd
	clientID int64
	seqNum   int64
	leaderID int
}

// MakeClerk constructs a new Clerk with a unique client identifier.
func MakeClerk(servers []*ClientEnd) *Clerk {
	return &Clerk{
		servers:  servers,
		clientID: newClientID(),
		seqNum:   0,
		leaderID: 0,
	}
}

// Get fetches the current value for key, retrying until linearizably committed.
func (ck *Clerk) Get(key string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	ck.seqNum++
	args := KVGetArgs{
		Key:      key,
		ClientID: ck.clientID,
		SeqNum:   ck.seqNum,
	}

	n := len(ck.servers)
	if n == 0 {
		return ""
	}
	attempts := 0
	for {
		var reply KVGetReply
		if ck.servers[ck.leaderID].Call("KVServer.Get", &args, &reply) && !reply.WrongLeader {
			return reply.Value
		}
		ck.leaderID = (ck.leaderID + 1) % n
		attempts++
		if attempts%n == 0 {
			time.Sleep(clerkRetryDelay)
		}
	}
}

// Put replaces the value for key, retrying with at-most-once semantics until committed.
func (ck *Clerk) Put(key, value string) {
	ck.putAppend(key, value, "Put")
}

// Append appends value to key's current value, retrying with at-most-once semantics until committed.
func (ck *Clerk) Append(key, value string) {
	ck.putAppend(key, value, "Append")
}

func (ck *Clerk) putAppend(key, value, op string) {
	ck.mu.Lock()
	defer ck.mu.Unlock()

	ck.seqNum++
	args := KVPutAppendArgs{
		Key:      key,
		Value:    value,
		Op:       op,
		ClientID: ck.clientID,
		SeqNum:   ck.seqNum,
	}

	n := len(ck.servers)
	if n == 0 {
		return
	}
	attempts := 0
	for {
		var reply KVPutAppendReply
		if ck.servers[ck.leaderID].Call("KVServer.PutAppend", &args, &reply) && !reply.WrongLeader {
			return
		}
		ck.leaderID = (ck.leaderID + 1) % n
		attempts++
		if attempts%n == 0 {
			time.Sleep(clerkRetryDelay)
		}
	}
}
