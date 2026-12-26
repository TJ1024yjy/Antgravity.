package raft

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"time"
)

func init() {
	gob.Register(Op{})
}

// Op is the replicated state-machine command.
type Op struct {
	ClientId int64
	SeqNum   int64
	Op       string // "Get" | "Put" | "Append"
	Key      string
	Value    string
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

type pendingResult struct {
	clientId int64
	seqNum   int64
	value    string
}

type notifyEntry struct {
	clientId int64
	seqNum   int64
	ch       chan pendingResult
}

// KVServer is a linearizable replicated KV store on top of Raft with
// at-most-once client semantics and automatic state snapshots.
type KVServer struct {
	mu           sync.Mutex
	me           int
	rf           *Raft
	applyCh      chan ApplyMsg
	dead         atomic.Int32
	data         map[string]string
	dedup        map[int64]int64 // clientId -> highest applied seqNum
	notify       map[int]notifyEntry
	lastApplied  int
	maxraftstate int
	persister    *Persister
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 256)
	kv := &KVServer{
		me:           me,
		rf:           Make(servers, me, persister, applyCh),
		applyCh:      applyCh,
		data:         make(map[string]string),
		dedup:        make(map[int64]int64),
		notify:       make(map[int]notifyEntry),
		maxraftstate: maxraftstate,
		persister:    persister,
	}
	kv.restoreSnapshot(persister.ReadSnapshot())
	go kv.applyLoop()
	return kv
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

// ---- snapshot encode / restore ----

type kvSnapshot struct {
	Data  map[string]string
	Dedup map[int64]int64
}

func (kv *KVServer) encodeSnapshot() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(kvSnapshot{Data: kv.data, Dedup: kv.dedup}); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVServer) restoreSnapshot(raw []byte) {
	if len(raw) == 0 {
		return
	}
	var snap kvSnapshot
	if err := gob.NewDecoder(bytes.NewBuffer(raw)).Decode(&snap); err != nil {
		return
	}
	kv.data = make(map[string]string, len(snap.Data))
	for k, v := range snap.Data {
		kv.data[k] = v
	}
	kv.dedup = make(map[int64]int64, len(snap.Dedup))
	for k, v := range snap.Dedup {
		kv.dedup[k] = v
	}
}

func (kv *KVServer) applyLoop() {
	for !kv.killed() {
		select {
		case msg := <-kv.applyCh:
			if msg.SnapshotValid {
				kv.mu.Lock()
				if msg.SnapshotIndex > kv.lastApplied {
					kv.restoreSnapshot(msg.Snapshot)
					kv.lastApplied = msg.SnapshotIndex
					kv.wakeAllPendingLocked()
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
			duplicate := false
			if last, seen := kv.dedup[op.ClientId]; seen && op.SeqNum <= last {
				duplicate = true
			}
			value := ""
			if !duplicate {
				switch op.Op {
				case "Put":
					kv.data[op.Key] = op.Value
				case "Append":
					kv.data[op.Key] += op.Value
				case "Get":
					value = kv.data[op.Key]
				}
				kv.dedup[op.ClientId] = op.SeqNum
			} else {
				value = kv.data[op.Key]
			}
			kv.lastApplied = msg.CommandIndex
			if n, waiting := kv.notify[msg.CommandIndex]; waiting {
				delete(kv.notify, msg.CommandIndex)
				n.ch <- pendingResult{clientId: n.clientId, seqNum: n.seqNum, value: value}
			}
			if kv.maxraftstate > 0 && kv.persister.RaftStateSize() >= kv.maxraftstate {
				kv.rf.Snapshot(msg.CommandIndex, kv.encodeSnapshot())
			}
			kv.mu.Unlock()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (kv *KVServer) wakeAllPendingLocked() {
	for idx, n := range kv.notify {
		delete(kv.notify, idx)
		// Signal with mismatched identity so waiters reply WrongLeader.
		n.ch <- pendingResult{clientId: -1, seqNum: -1}
	}
}

func (kv *KVServer) killed() bool {
	return kv.dead.Load() == 1
}

// submitAndWait routes an operation through Raft and waits for its commit.
func (kv *KVServer) submitAndWait(op Op) (string, bool) {
	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		return "", false
	}
	ch := make(chan pendingResult, 1)
	kv.mu.Lock()
	if old, exists := kv.notify[index]; exists {
		delete(kv.notify, index)
		old.ch <- pendingResult{clientId: -1, seqNum: -1}
	}
	kv.notify[index] = notifyEntry{clientId: op.ClientId, seqNum: op.SeqNum, ch: ch}
	kv.mu.Unlock()

	select {
	case res := <-ch:
		if res.clientId == op.ClientId && res.seqNum == op.SeqNum {
			return res.value, true
		}
		return "", false
	case <-time.After(1500 * time.Millisecond):
		kv.mu.Lock()
		if n, exists := kv.notify[index]; exists && n.ch == ch {
			delete(kv.notify, index)
		}
		kv.mu.Unlock()
		return "", false
	}
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	reply.WrongLeader = true
	if kv.killed() {
		return
	}
	op := Op{ClientId: args.ClientId, SeqNum: args.SeqNum, Op: "Get", Key: args.Key}
	value, ok := kv.submitAndWait(op)
	if ok {
		reply.WrongLeader = false
		reply.Value = value
	}
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	reply.WrongLeader = true
	if kv.killed() {
		return
	}
	op := Op{ClientId: args.ClientId, SeqNum: args.SeqNum, Op: args.Op, Key: args.Key, Value: args.Value}
	if _, ok := kv.submitAndWait(op); ok {
		reply.WrongLeader = false
	}
}

func (kv *KVServer) Kill() {
	kv.dead.Store(1)
	kv.rf.Kill()
	kv.mu.Lock()
	kv.wakeAllPendingLocked()
	kv.mu.Unlock()
}

// ---- Clerk ----

type Clerk struct {
	servers  []*ClientEnd
	mu       sync.Mutex
	clientId int64
	seqNum   int64
	leader   int
}

func MakeClerk(servers []*ClientEnd) *Clerk {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	id := int64(binary.LittleEndian.Uint64(b[:]) & 0x7fffffffffffffff)
	return &Clerk{servers: servers, clientId: id, seqNum: 0, leader: 0}
}

func (ck *Clerk) nextSeq() int64 {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	ck.seqNum++
	return ck.seqNum
}

func (ck *Clerk) Get(key string) string {
	seq := ck.nextSeq()
	args := KVGetArgs{Key: key, ClientId: ck.clientId, SeqNum: seq}
	for {
		ck.mu.Lock()
		start := ck.leader
		ck.mu.Unlock()
		for k := 0; k < len(ck.servers); k++ {
			i := (start + k) % len(ck.servers)
			var reply KVGetReply
			if ck.servers[i].Call("KVServer.Get", &args, &reply) && !reply.WrongLeader {
				ck.mu.Lock()
				ck.leader = i
				ck.mu.Unlock()
				return reply.Value
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (ck *Clerk) putAppend(key, value, op string) {
	seq := ck.nextSeq()
	args := KVPutAppendArgs{Key: key, Value: value, Op: op, ClientId: ck.clientId, SeqNum: seq}
	for {
		ck.mu.Lock()
		start := ck.leader
		ck.mu.Unlock()
		for k := 0; k < len(ck.servers); k++ {
			i := (start + k) % len(ck.servers)
			var reply KVPutAppendReply
			if ck.servers[i].Call("KVServer.PutAppend", &args, &reply) && !reply.WrongLeader {
				ck.mu.Lock()
				ck.leader = i
				ck.mu.Unlock()
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.putAppend(key, value, "Put")
}

func (ck *Clerk) Append(key, value string) {
	ck.putAppend(key, value, "Append")
}