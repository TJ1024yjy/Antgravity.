package raft

import (
	"bytes"
	"encoding/gob"
	"sync"
	"sync/atomic"
	"time"
)

type KVGetArgs struct {
	ClientId int64
	SeqNum   int
	Key      string
}

type KVGetReply struct {
	WrongLeader bool
	Value       string
}

type KVPutAppendArgs struct {
	ClientId int64
	SeqNum   int
	Key      string
	Value    string
	Op       string
}

type KVPutAppendReply struct {
	WrongLeader bool
}

type KVCommand struct {
	ClientId int64
	SeqNum   int
	Op       string
	Key      string
	Value    string
}

type kvSnapshot struct {
	Data map[string]string
	Seen map[int64]map[int]bool
}

// KVServer is a linearizable, replicated state machine built on Raft.
type KVServer struct {
	mu          sync.Mutex
	appliedCond *sync.Cond
	me          int
	rf          *Raft
	applyCh     chan ApplyMsg
	persister   *Persister
	maxraftstate int
	dead        atomic.Int32
	killCh      chan struct{}
	killOnce    sync.Once

	data        map[string]string
	seen        map[int64]map[int]bool
	lastApplied int
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	gob.Register(KVCommand{})
	applyCh := make(chan ApplyMsg, 256)
	kv := &KVServer{
		me:           me,
		applyCh:      applyCh,
		persister:    persister,
		maxraftstate: maxraftstate,
		killCh:       make(chan struct{}),
		data:         make(map[string]string),
		seen:         make(map[int64]map[int]bool),
	}
	kv.appliedCond = sync.NewCond(&kv.mu)
	kv.rf = Make(servers, me, persister, applyCh)
	kv.restoreSnapshot(persister.ReadSnapshot())
	kv.lastApplied = kv.rf.SnapshotIndex()
	go kv.applyLoop()
	go kv.leadershipWatchLoop()
	return kv
}

// leadershipWatchLoop periodically wakes waitApplied so a client whose leader
// stepped down while waiting can notice and fail over promptly.
func (kv *KVServer) leadershipWatchLoop() {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-kv.killCh:
			return
		case <-ticker.C:
			kv.mu.Lock()
			kv.appliedCond.Broadcast()
			kv.mu.Unlock()
		}
	}
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

func (kv *KVServer) Kill() {
	kv.dead.Store(1)
	kv.killOnce.Do(func() { close(kv.killCh) })
	kv.mu.Lock()
	kv.appliedCond.Broadcast()
	kv.mu.Unlock()
	kv.rf.Kill()
}

func (kv *KVServer) killed() bool {
	return kv.dead.Load() == 1
}

func (kv *KVServer) waitApplied(index int) bool {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	for kv.lastApplied < index && !kv.killed() {
		if _, isLeader := kv.rf.GetState(); !isLeader {
			return false
		}
		kv.appliedCond.Wait()
	}
	return kv.lastApplied >= index && !kv.killed()
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	index, _, isLeader := kv.rf.Start(KVCommand{
		ClientId: args.ClientId, SeqNum: args.SeqNum, Op: "Get", Key: args.Key,
	})
	if !isLeader {
		reply.WrongLeader = true
		return
	}
	if !kv.waitApplied(index) {
		reply.WrongLeader = true
		return
	}
	kv.mu.Lock()
	reply.Value = kv.data[args.Key]
	kv.mu.Unlock()
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	index, _, isLeader := kv.rf.Start(KVCommand{
		ClientId: args.ClientId, SeqNum: args.SeqNum, Op: args.Op,
		Key: args.Key, Value: args.Value,
	})
	if !isLeader {
		reply.WrongLeader = true
		return
	}
	if !kv.waitApplied(index) {
		reply.WrongLeader = true
		return
	}
}

func (kv *KVServer) applyLoop() {
	for {
		select {
		case <-kv.killCh:
			return
		case msg := <-kv.applyCh:
			kv.mu.Lock()
			if msg.SnapshotValid {
				if msg.SnapshotIndex > kv.lastApplied {
					kv.restoreSnapshot(msg.Snapshot)
					kv.lastApplied = msg.SnapshotIndex
					kv.appliedCond.Broadcast()
				}
				kv.mu.Unlock()
				continue
			}
			if !msg.CommandValid || msg.CommandIndex <= kv.lastApplied {
				kv.mu.Unlock()
				continue
			}
			if cmd, ok := msg.Command.(KVCommand); ok {
				if cmd.Op != "Get" {
					if kv.seen[cmd.ClientId] == nil {
						kv.seen[cmd.ClientId] = make(map[int]bool)
					}
					if !kv.seen[cmd.ClientId][cmd.SeqNum] {
						switch cmd.Op {
						case "Put":
							kv.data[cmd.Key] = cmd.Value
						case "Append":
							kv.data[cmd.Key] += cmd.Value
						}
						kv.seen[cmd.ClientId][cmd.SeqNum] = true
					}
				}
			}
			kv.lastApplied = msg.CommandIndex
			if kv.maxraftstate > 0 && kv.persister.RaftStateSize() >= kv.maxraftstate {
				snap := kv.encodeSnapshot()
				kv.rf.Snapshot(msg.CommandIndex, snap)
			}
			kv.appliedCond.Broadcast()
			kv.mu.Unlock()
		}
	}
}

func (kv *KVServer) encodeSnapshot() []byte {
	var buf bytes.Buffer
	snap := kvSnapshot{Data: kv.data, Seen: kv.seen}
	if err := gob.NewEncoder(&buf).Encode(snap); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (kv *KVServer) restoreSnapshot(raw []byte) {
	if len(raw) == 0 {
		return
	}
	var snap kvSnapshot
	if err := gob.NewDecoder(bytes.NewReader(raw)).Decode(&snap); err != nil {
		panic(err)
	}
	kv.data = snap.Data
	kv.seen = snap.Seen
	if kv.data == nil {
		kv.data = make(map[string]string)
	}
	if kv.seen == nil {
		kv.seen = make(map[int64]map[int]bool)
	}
}

// ---------------------------------------------------------------------------
// Clerk
// ---------------------------------------------------------------------------

var clerkIdSeq atomic.Int64

type Clerk struct {
	mu       sync.Mutex
	servers  []*ClientEnd
	clientId int64
	seqNum   int
	leader   int
}

func MakeClerk(servers []*ClientEnd) *Clerk {
	return &Clerk{
		servers:  servers,
		clientId: clerkIdSeq.Add(1),
	}
}

func (ck *Clerk) nextSeq() int {
	ck.seqNum++
	return ck.seqNum
}

func (ck *Clerk) Get(key string) string {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	seq := ck.nextSeq()
	n := len(ck.servers)
	for {
		for t := 0; t < n; t++ {
			i := (ck.leader + t) % n
			var reply KVGetReply
			if ck.servers[i].Call("KVServer.Get", &KVGetArgs{
				ClientId: ck.clientId, SeqNum: seq, Key: key,
			}, &reply) && !reply.WrongLeader {
				ck.leader = i
				return reply.Value
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (ck *Clerk) putAppend(op, key, value string) {
	ck.mu.Lock()
	defer ck.mu.Unlock()
	seq := ck.nextSeq()
	n := len(ck.servers)
	for {
		for t := 0; t < n; t++ {
			i := (ck.leader + t) % n
			var reply KVPutAppendReply
			if ck.servers[i].Call("KVServer.PutAppend", &KVPutAppendArgs{
				ClientId: ck.clientId, SeqNum: seq, Op: op, Key: key, Value: value,
			}, &reply) && !reply.WrongLeader {
				ck.leader = i
				return
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (ck *Clerk) Put(key, value string) {
	ck.putAppend("Put", key, value)
}

func (ck *Clerk) Append(key, value string) {
	ck.putAppend("Append", key, value)
}
