package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type KVGetArgs struct {
	Key string
}

type KVGetReply struct {
	WrongLeader bool
	Value       string
}

type KVPutAppendArgs struct {
	Key   string
	Value string
	Op    string
}

type KVDedupPutAppendArgs struct {
	Key      string
	Value    string
	Op       string
	ClientId int64
	SeqNum   int64
}

type KVPutAppendReply struct {
	WrongLeader bool
}

// Op is the state-machine command replicated through Raft.
type Op struct {
	Op       string
	Key      string
	Value    string
	ClientId int64
	SeqNum   int64
}

type kvSnapshotState struct {
	Data  map[string]string
	Dedup map[int64]int64
}

type kvWaiter struct {
	ch       chan bool
	expected *Op // nil for Get
}

const kvOpTimeout = 800 * time.Millisecond

func init() {
	ensureGobType(Op{})
}

// KVServer is a linearizable, fault-tolerant key/value store built on Raft.
type KVServer struct {
	mu           sync.Mutex
	me           int
	rf           *Raft
	applyCh      chan ApplyMsg
	persister    *Persister
	maxraftstate int
	dead         atomic.Int32
	killOnce     sync.Once
	done         chan struct{}

	data        map[string]string
	dedup       map[int64]int64
	lastApplied int
	waiters     map[int][]*kvWaiter
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 256)
	kv := &KVServer{
		me:           me,
		applyCh:      applyCh,
		persister:    persister,
		maxraftstate: maxraftstate,
		done:         make(chan struct{}),
		data:         make(map[string]string),
		dedup:        make(map[int64]int64),
		waiters:      make(map[int][]*kvWaiter),
	}
	kv.rf = Make(servers, me, persister, applyCh)
	go kv.applier()
	return kv
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

func (kv *KVServer) Kill() {
	kv.dead.Store(1)
	kv.killOnce.Do(func() { close(kv.done) })
	kv.rf.Kill()
}

func (kv *KVServer) Killed() bool {
	return kv.dead.Load() == 1
}

func (kv *KVServer) applier() {
	for {
		select {
		case msg := <-kv.applyCh:
			if kv.Killed() {
				return
			}
			kv.handleApply(msg)
		case <-kv.done:
			return
		}
	}
}

func (kv *KVServer) handleApply(msg ApplyMsg) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if msg.SnapshotValid {
		var st kvSnapshotState
		if err := gob.NewDecoder(bytes.NewReader(msg.Snapshot)).Decode(&st); err == nil {
			if st.Data == nil {
				st.Data = make(map[string]string)
			}
			if st.Dedup == nil {
				st.Dedup = make(map[int64]int64)
			}
			kv.data = st.Data
			kv.dedup = st.Dedup
		}
		if msg.SnapshotIndex > kv.lastApplied {
			kv.lastApplied = msg.SnapshotIndex
		}
		kv.notifySnapshotLocked(kv.lastApplied)
		kv.maybeSnapshotLocked()
		return
	}
	if !msg.CommandValid {
		return
	}
	if msg.CommandIndex <= kv.lastApplied {
		return
	}
	var cmdPtr *Op
	if op, ok := msg.Command.(Op); ok {
		kv.applyOpLocked(op)
		cmdPtr = &op
	}
	kv.lastApplied = msg.CommandIndex
	kv.notifyAppliedLocked(msg.CommandIndex, cmdPtr)
	kv.maybeSnapshotLocked()
}

func (kv *KVServer) applyOpLocked(op Op) {
	if op.Op == "Get" {
		return
	}
	if op.SeqNum > 0 {
		if op.SeqNum <= kv.dedup[op.ClientId] {
			return
		}
		kv.dedup[op.ClientId] = op.SeqNum
	}
	switch op.Op {
	case "Put":
		kv.data[op.Key] = op.Value
	case "Append":
		kv.data[op.Key] += op.Value
	}
}

func (kv *KVServer) notifyAppliedLocked(index int, cmd *Op) {
	for idx, list := range kv.waiters {
		if idx > index {
			continue
		}
		for _, w := range list {
			ok := false
			if idx == index && cmd != nil {
				if w.expected == nil {
					ok = true
				} else if *w.expected == *cmd {
					ok = true
				}
			} else if idx < index && w.expected == nil {
				ok = true
			}
			select {
			case w.ch <- ok:
			default:
			}
		}
		delete(kv.waiters, idx)
	}
}

func (kv *KVServer) notifySnapshotLocked(index int) {
	for idx, list := range kv.waiters {
		if idx > index {
			continue
		}
		for _, w := range list {
			ok := w.expected == nil
			select {
			case w.ch <- ok:
			default:
			}
		}
		delete(kv.waiters, idx)
	}
}

func (kv *KVServer) removeWaiterLocked(index int, ch chan bool) {
	list := kv.waiters[index]
	if len(list) == 0 {
		return
	}
	out := list[:0]
	for _, w := range list {
		if w.ch != ch {
			out = append(out, w)
		}
	}
	if len(out) == 0 {
		delete(kv.waiters, index)
	} else {
		kv.waiters[index] = out
	}
}

func (kv *KVServer) maybeSnapshotLocked() {
	if kv.maxraftstate <= 0 || kv.rf.Killed() {
		return
	}
	if kv.persister.RaftStateSize() < kv.maxraftstate {
		return
	}
	if kv.lastApplied <= 0 {
		return
	}
	var buf bytes.Buffer
	st := kvSnapshotState{Data: kv.data, Dedup: kv.dedup}
	if err := gob.NewEncoder(&buf).Encode(&st); err != nil {
		return
	}
	kv.rf.Snapshot(kv.lastApplied, buf.Bytes())
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	reply.WrongLeader = true
	if kv.Killed() {
		return
	}
	op := Op{Op: "Get", Key: args.Key}
	kv.mu.Lock()
	if kv.Killed() {
		kv.mu.Unlock()
		return
	}
	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.mu.Unlock()
		return
	}
	ch := make(chan bool, 1)
	kv.waiters[index] = append(kv.waiters[index], &kvWaiter{ch: ch})
	kv.mu.Unlock()

	select {
	case ok := <-ch:
		if !ok {
			return
		}
		kv.mu.Lock()
		reply.Value = kv.data[args.Key]
		reply.WrongLeader = false
		kv.mu.Unlock()
	case <-time.After(kvOpTimeout):
		kv.mu.Lock()
		kv.removeWaiterLocked(index, ch)
		kv.mu.Unlock()
	case <-kv.done:
	}
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	kv.putAppendInternal(Op{Op: args.Op, Key: args.Key, Value: args.Value}, reply)
}

func (kv *KVServer) PutAppendDedup(args *KVDedupPutAppendArgs, reply *KVPutAppendReply) {
	kv.putAppendInternal(Op{
		Op:       args.Op,
		Key:      args.Key,
		Value:    args.Value,
		ClientId: args.ClientId,
		SeqNum:   args.SeqNum,
	}, reply)
}

func (kv *KVServer) putAppendInternal(op Op, reply *KVPutAppendReply) {
	reply.WrongLeader = true
	if kv.Killed() {
		return
	}
	expected := op
	kv.mu.Lock()
	if kv.Killed() {
		kv.mu.Unlock()
		return
	}
	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.mu.Unlock()
		return
	}
	ch := make(chan bool, 1)
	kv.waiters[index] = append(kv.waiters[index], &kvWaiter{ch: ch, expected: &expected})
	kv.mu.Unlock()

	select {
	case ok := <-ch:
		reply.WrongLeader = !ok
	case <-time.After(kvOpTimeout):
		kv.mu.Lock()
		kv.removeWaiterLocked(index, ch)
		kv.mu.Unlock()
	case <-kv.done:
	}
}

// Clerk is a client endpoint that talks to a KVServer cluster.
type Clerk struct {
	mu       sync.Mutex
	servers  []*ClientEnd
	clientId int64
	seqNum   int64
	leader   int
}

var clerkCounter atomic.Int64

func init() {
	clerkCounter.Store(time.Now().UnixNano())
}

func MakeClerk(servers []*ClientEnd) *Clerk {
	id := clerkCounter.Add(1)
	return &Clerk{
		servers:  servers,
		clientId: id,
	}
}

func (ck *Clerk) Get(key string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seqNum++
	n := len(ck.servers)
	if n == 0 {
		return ""
	}
	for {
		for k := 0; k < n; k++ {
			i := (ck.leader + k) % n
			var reply KVGetReply
			ok := ck.servers[i].Call("KVServer.Get", &KVGetArgs{Key: key}, &reply)
			if ok && !reply.WrongLeader {
				ck.leader = i
				return reply.Value
			}
		}
		time.Sleep(time.Duration(10+rand.Intn(20)) * time.Millisecond)
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.doPutAppend("Put", key, value)
}

func (ck *Clerk) Append(key, value string) {
	ck.doPutAppend("Append", key, value)
}

func (ck *Clerk) doPutAppend(opType, key, value string) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seqNum++
	seq := ck.seqNum
	clientId := ck.clientId
	n := len(ck.servers)
	if n == 0 {
		return
	}
	args := &KVDedupPutAppendArgs{Key: key, Value: value, Op: opType, ClientId: clientId, SeqNum: seq}
	for {
		for k := 0; k < n; k++ {
			i := (ck.leader + k) % n
			var reply KVPutAppendReply
			ok := ck.servers[i].Call("KVServer.PutAppendDedup", args, &reply)
			if ok && !reply.WrongLeader {
				ck.leader = i
				return
			}
		}
		time.Sleep(time.Duration(10+rand.Intn(20)) * time.Millisecond)
	}
}
