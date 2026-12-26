package raft

import (
	"sync"
	"sync/atomic"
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

type KVPutAppendReply struct {
	WrongLeader bool
}

// KVServer is a naive broken prototype that stores state only on node 0 with no
// consensus replication, no linearizability, no client dedup, and no snapshots.
type KVServer struct {
	mu      sync.Mutex
	me      int
	rf      *Raft
	applyCh chan ApplyMsg
	dead    atomic.Int32
	data    map[string]string
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 128)
	kv := &KVServer{
		me:      me,
		rf:      Make(servers, me, persister, applyCh),
		applyCh: applyCh,
		data:    make(map[string]string),
	}
	return kv
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	_, isLeader := kv.rf.GetState()
	if !isLeader {
		reply.WrongLeader = true
		return
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	reply.Value = kv.data[args.Key]
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	_, isLeader := kv.rf.GetState()
	if !isLeader {
		reply.WrongLeader = true
		return
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if args.Op == "Put" {
		kv.data[args.Key] = args.Value
	} else if args.Op == "Append" {
		kv.data[args.Key] += args.Value
	}
}

func (kv *KVServer) Kill() {
	kv.dead.Store(1)
	kv.rf.Kill()
}

type Clerk struct {
	servers []*ClientEnd
}

func MakeClerk(servers []*ClientEnd) *Clerk {
	return &Clerk{servers: servers}
}

func (ck *Clerk) Get(key string) string {
	for _, s := range ck.servers {
		var reply KVGetReply
		if s.Call("KVServer.Get", &KVGetArgs{Key: key}, &reply) && !reply.WrongLeader {
			return reply.Value
		}
	}
	return ""
}

func (ck *Clerk) Put(key, value string) {
	for _, s := range ck.servers {
		var reply KVPutAppendReply
		if s.Call("KVServer.PutAppend", &KVPutAppendArgs{Key: key, Value: value, Op: "Put"}, &reply) && !reply.WrongLeader {
			return
		}
	}
}

func (ck *Clerk) Append(key, value string) {
	for _, s := range ck.servers {
		var reply KVPutAppendReply
		if s.Call("KVServer.PutAppend", &KVPutAppendArgs{Key: key, Value: value, Op: "Append"}, &reply) && !reply.WrongLeader {
			return
		}
	}
}
