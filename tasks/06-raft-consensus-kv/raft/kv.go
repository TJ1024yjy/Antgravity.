package raft

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

func init() {
	gob.Register(Op{})
}

type Op struct {
	ClientID int64
	Seq      int64
	Method   string
	Key      string
	Value    string
}

type KVGetArgs struct {
	Key      string
	ClientID int64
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
	ClientID int64
	Seq      int64
}

type KVPutAppendReply struct {
	WrongLeader bool
}

type applyResult struct {
	value string
}

type kvSnapshotData struct {
	Data        map[string]string
	LastSeq     map[int64]int64
	LastApplied int
}

// KVServer is a linearizable replicated state machine built on Raft.
type KVServer struct {
	mu       sync.Mutex
	me       int
	rf       *Raft
	applyCh  chan ApplyMsg
	dead     atomic.Int32
	done     chan struct{}
	killOnce sync.Once

	persister    *Persister
	maxRaftState int

	data        map[string]string
	lastSeq     map[int64]int64
	lastApplied int

	waiters    map[string]map[uint64]chan applyResult
	nextWaiter uint64
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 128)
	kv := &KVServer{
		me:           me,
		applyCh:      applyCh,
		done:         make(chan struct{}),
		persister:    persister,
		maxRaftState: maxraftstate,
		data:         make(map[string]string),
		lastSeq:      make(map[int64]int64),
		waiters:      make(map[string]map[uint64]chan applyResult),
	}

	if persister != nil {
		if snapshot := persister.ReadSnapshot(); len(snapshot) > 0 {
			var state kvSnapshotData
			if err := gob.NewDecoder(bytes.NewReader(snapshot)).Decode(&state); err == nil {
				if state.Data != nil {
					kv.data = state.Data
				}
				if state.LastSeq != nil {
					kv.lastSeq = state.LastSeq
				}
				kv.lastApplied = state.LastApplied
			}
		}
	}

	kv.rf = Make(servers, me, persister, applyCh)
	go kv.applyLoop()
	return kv
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	op := Op{
		ClientID: args.ClientID,
		Seq:      args.Seq,
		Method:   "Get",
		Key:      args.Key,
	}
	value, ok := kv.submitAndWait(op)
	if !ok {
		reply.WrongLeader = true
		return
	}
	reply.Value = value
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	op := Op{
		ClientID: args.ClientID,
		Seq:      args.Seq,
		Method:   args.Op,
		Key:      args.Key,
		Value:    args.Value,
	}
	_, ok := kv.submitAndWait(op)
	if !ok {
		reply.WrongLeader = true
	}
}

func (kv *KVServer) submitAndWait(op Op) (string, bool) {
	if kv.Killed() {
		return "", false
	}

	key := opKey(op.ClientID, op.Seq)
	waiterID, resultCh := kv.registerWaiter(key)

	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		kv.removeWaiter(key, waiterID, resultCh)
		return "", false
	}
	_ = index

	timer := time.NewTimer(700 * time.Millisecond)
	defer timer.Stop()

	select {
	case result := <-resultCh:
		return result.value, true
	case <-timer.C:
		kv.removeWaiter(key, waiterID, resultCh)
		return "", false
	case <-kv.done:
		return "", false
	}
}

func (kv *KVServer) registerWaiter(key string) (uint64, chan applyResult) {
	ch := make(chan applyResult, 1)
	kv.mu.Lock()
	defer kv.mu.Unlock()

	kv.nextWaiter++
	id := kv.nextWaiter
	group := kv.waiters[key]
	if group == nil {
		group = make(map[uint64]chan applyResult)
		kv.waiters[key] = group
	}
	group[id] = ch
	return id, ch
}

func (kv *KVServer) removeWaiter(key string, id uint64, ch chan applyResult) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	group := kv.waiters[key]
	if group == nil {
		return
	}
	if current, ok := group[id]; ok && current == ch {
		delete(group, id)
	}
	if len(group) == 0 {
		delete(kv.waiters, key)
	}
}

func (kv *KVServer) applyLoop() {
	for {
		select {
		case <-kv.done:
			return
		case msg, ok := <-kv.applyCh:
			if !ok {
				return
			}
			kv.applyMessage(msg)
		}
	}
}

func (kv *KVServer) applyMessage(msg ApplyMsg) {
	kv.mu.Lock()
	defer kv.mu.Unlock()

	if msg.SnapshotValid {
		var state kvSnapshotData
		if err := gob.NewDecoder(bytes.NewReader(msg.Snapshot)).Decode(&state); err == nil {
			if state.Data != nil {
				kv.data = state.Data
			} else {
				kv.data = make(map[string]string)
			}
			if state.LastSeq != nil {
				kv.lastSeq = state.LastSeq
			} else {
				kv.lastSeq = make(map[int64]int64)
			}
			if msg.SnapshotIndex > kv.lastApplied {
				kv.lastApplied = msg.SnapshotIndex
			}
		}
		return
	}

	if !msg.CommandValid {
		return
	}
	if msg.CommandIndex <= kv.lastApplied {
		return
	}

	op, ok := msg.Command.(Op)
	if !ok {
		kv.lastApplied = msg.CommandIndex
		return
	}

	value := ""
	switch op.Method {
	case "Get":
		value = kv.data[op.Key]
	case "Put":
		if op.Seq > kv.lastSeq[op.ClientID] {
			kv.data[op.Key] = op.Value
			kv.lastSeq[op.ClientID] = op.Seq
		}
	case "Append":
		if op.Seq > kv.lastSeq[op.ClientID] {
			kv.data[op.Key] += op.Value
			kv.lastSeq[op.ClientID] = op.Seq
		}
	}

	kv.lastApplied = msg.CommandIndex
	kv.maybeSnapshotLocked()

	key := opKey(op.ClientID, op.Seq)
	if group := kv.waiters[key]; group != nil {
		result := applyResult{value: value}
		for _, ch := range group {
			select {
			case ch <- result:
			default:
			}
		}
		delete(kv.waiters, key)
	}
}

func (kv *KVServer) maybeSnapshotLocked() {
	if kv.maxRaftState <= 0 || kv.persister == nil {
		return
	}
	if kv.persister.RaftStateSize() < kv.maxRaftState {
		return
	}

	state := kvSnapshotData{
		Data:        make(map[string]string, len(kv.data)),
		LastSeq:     make(map[int64]int64, len(kv.lastSeq)),
		LastApplied: kv.lastApplied,
	}
	for key, value := range kv.data {
		state.Data[key] = value
	}
	for client, seq := range kv.lastSeq {
		state.LastSeq[client] = seq
	}

	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(state); err != nil {
		return
	}
	// Raft acquires its own lock; no Raft->KV lock ordering exists because Raft
	// hands apply messages over a channel before KV acquires kv.mu.
	kv.rf.Snapshot(kv.lastApplied, buffer.Bytes())
}

func (kv *KVServer) Kill() {
	kv.killOnce.Do(func() {
		kv.dead.Store(1)
		close(kv.done)
		kv.rf.Kill()
	})
}

func (kv *KVServer) Killed() bool {
	return kv.dead.Load() == 1
}

func opKey(clientID, seq int64) string {
	return fmt.Sprintf("%d:%d", clientID, seq)
}

type Clerk struct {
	servers    []*ClientEnd
	clientID   int64
	nextSeq    atomic.Int64
	leaderHint atomic.Int64
}

var clerkClientCounter atomic.Int64

func MakeClerk(servers []*ClientEnd) *Clerk {
	id := time.Now().UnixNano()*1000 + clerkClientCounter.Add(1)
	ck := &Clerk{
		servers:  servers,
		clientID: id,
	}
	ck.leaderHint.Store(int64(rand.Intn(maxInt(1, len(servers)))))
	return ck
}

func (ck *Clerk) Get(key string) string {
	seq := ck.nextSeq.Add(1)

	for {
		count := len(ck.servers)
		start := int(ck.leaderHint.Load()) % maxInt(1, count)

		for offset := 0; offset < count; offset++ {
			server := (start + offset) % count
			var reply KVGetReply
			ok := ck.servers[server].Call(
				"KVServer.Get",
				&KVGetArgs{Key: key, ClientID: ck.clientID, Seq: seq},
				&reply,
			)
			if ok && !reply.WrongLeader {
				ck.leaderHint.Store(int64(server))
				return reply.Value
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.putAppend("Put", key, value)
}

func (ck *Clerk) Append(key, value string) {
	ck.putAppend("Append", key, value)
}

func (ck *Clerk) putAppend(method, key, value string) {
	seq := ck.nextSeq.Add(1)

	for {
		count := len(ck.servers)
		start := int(ck.leaderHint.Load()) % maxInt(1, count)

		for offset := 0; offset < count; offset++ {
			server := (start + offset) % count
			var reply KVPutAppendReply
			ok := ck.servers[server].Call(
				"KVServer.PutAppend",
				&KVPutAppendArgs{
					Key:      key,
					Value:    value,
					Op:       method,
					ClientID: ck.clientID,
					Seq:      seq,
				},
				&reply,
			)
			if ok && !reply.WrongLeader {
				ck.leaderHint.Store(int64(server))
				return
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
}
