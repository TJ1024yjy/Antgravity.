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

type KVOp struct {
	ReqID    string
	ClientId uint64
	SeqNum   uint64
	Key      string
	Value    string
	Op       string // "Put", "Append", "Get"
}

type kvRPCArgs struct {
	ClientId uint64
	SeqNum   uint64
	Key      string
	Value    string
	Op       string
}

type kvRPCReply struct {
	WrongLeader bool
	Value       string
}

type kvApplyResult struct {
	reqID string
	value string
}

type kvSnapshot struct {
	Data    map[string]string
	LastSeq map[uint64]uint64
}

func init() {
	gob.Register(KVOp{})
}

// KVServer is a linearizable, fault-tolerant key-value service replicated via Raft.
type KVServer struct {
	mu           sync.Mutex
	me           int
	rf           *Raft
	applyCh      chan ApplyMsg
	dead         atomic.Int32
	data         map[string]string
	lastSeq      map[uint64]uint64
	lastApplied  int
	notifyCh     map[int]chan kvApplyResult
	maxraftstate int
	done         chan struct{}
	quitOnce     sync.Once
	directSeq    uint64
}

func StartKVServer(servers []*ClientEnd, me int, persister *Persister, maxraftstate int) *KVServer {
	applyCh := make(chan ApplyMsg, 1024)
	kv := &KVServer{
		me:           me,
		applyCh:      applyCh,
		data:         make(map[string]string),
		lastSeq:      make(map[uint64]uint64),
		notifyCh:     make(map[int]chan kvApplyResult),
		maxraftstate: maxraftstate,
		done:         make(chan struct{}),
	}
	kv.rf = Make(servers, me, persister, applyCh)
	go kv.applierLoop()
	return kv
}

func (kv *KVServer) Raft() *Raft {
	return kv.rf
}

func (kv *KVServer) Kill() {
	if kv.dead.CompareAndSwap(0, 1) {
		kv.quitOnce.Do(func() { close(kv.done) })
	}
	kv.rf.Kill()
}

// HandleOp is the RPC entry point used by Clerk for Get/Put/Append.
func (kv *KVServer) HandleOp(args *kvRPCArgs, reply *kvRPCReply) {
	if kv.dead.Load() == 1 {
		reply.WrongLeader = true
		return
	}
	_, isLeader := kv.rf.GetState()
	if !isLeader {
		reply.WrongLeader = true
		return
	}
	seq := atomic.AddUint64(&kv.directSeq, 1)
	reqID := fmt.Sprintf("s%d-%d-%d", kv.me, time.Now().UnixNano(), seq)
	op := KVOp{
		ReqID:    reqID,
		ClientId: args.ClientId,
		SeqNum:   args.SeqNum,
		Key:      args.Key,
		Value:    args.Value,
		Op:       args.Op,
	}
	value, ok := kv.submitAndWait(op, 900*time.Millisecond)
	if !ok {
		reply.WrongLeader = true
		return
	}
	reply.WrongLeader = false
	reply.Value = value
}

func (kv *KVServer) submitAndWait(op KVOp, timeout time.Duration) (string, bool) {
	index, _, isLeader := kv.rf.Start(op)
	if !isLeader {
		return "", false
	}
	ch := make(chan kvApplyResult, 1)
	kv.mu.Lock()
	if index <= kv.lastApplied {
		kv.mu.Unlock()
		return "", false
	}
	kv.notifyCh[index] = ch
	kv.mu.Unlock()

	defer func() {
		kv.mu.Lock()
		if kv.notifyCh[index] == ch {
			delete(kv.notifyCh, index)
		}
		kv.mu.Unlock()
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-ch:
		if res.reqID == op.ReqID {
			return res.value, true
		}
		return "", false
	case <-timer.C:
		return "", false
	case <-kv.done:
		return "", false
	}
}

func (kv *KVServer) Get(args *KVGetArgs, reply *KVGetReply) {
	var out kvRPCReply
	kv.HandleOp(&kvRPCArgs{Key: args.Key, Op: "Get"}, &out)
	reply.WrongLeader = out.WrongLeader
	reply.Value = out.Value
}

func (kv *KVServer) PutAppend(args *KVPutAppendArgs, reply *KVPutAppendReply) {
	opName := args.Op
	if opName != "Put" && opName != "Append" {
		opName = "Put"
	}
	var out kvRPCReply
	kv.HandleOp(&kvRPCArgs{Key: args.Key, Value: args.Value, Op: opName}, &out)
	reply.WrongLeader = out.WrongLeader
}

func (kv *KVServer) applierLoop() {
	for {
		select {
		case <-kv.done:
			return
		case msg := <-kv.applyCh:
			if msg.SnapshotValid {
				kv.applySnapshot(msg.Snapshot, msg.SnapshotIndex)
				continue
			}
			if !msg.CommandValid {
				continue
			}

			var notify chan kvApplyResult
			var res kvApplyResult
			shouldSnap := false

			kv.mu.Lock()
			if msg.CommandIndex <= kv.lastApplied {
				kv.mu.Unlock()
				continue
			}
			if op, ok := msg.Command.(KVOp); ok {
				val := ""
				if op.Op == "Get" {
					val = kv.data[op.Key]
				} else if op.ClientId != 0 && op.SeqNum <= kv.lastSeq[op.ClientId] {
					val = kv.data[op.Key]
				} else {
					switch op.Op {
					case "Put":
						kv.data[op.Key] = op.Value
					case "Append":
						kv.data[op.Key] += op.Value
					}
					if op.ClientId != 0 {
						kv.lastSeq[op.ClientId] = op.SeqNum
					}
					val = kv.data[op.Key]
				}
				res = kvApplyResult{reqID: op.ReqID, value: val}
			}
			kv.lastApplied = msg.CommandIndex
			if ch, exists := kv.notifyCh[msg.CommandIndex]; exists {
				notify = ch
				delete(kv.notifyCh, msg.CommandIndex)
			}
			if kv.maxraftstate > 0 && kv.rf.persister.RaftStateSize() >= kv.maxraftstate {
				shouldSnap = true
			}
			lastApplied := kv.lastApplied
			kv.mu.Unlock()

			if notify != nil {
				select {
				case notify <- res:
				default:
				}
			}
			if shouldSnap {
				snapBytes := kv.encodeSnapshot()
				if kv.rf.persister.RaftStateSize() >= kv.maxraftstate {
					kv.rf.Snapshot(lastApplied, snapBytes)
				}
			}
		}
	}
}

func (kv *KVServer) encodeSnapshot() []byte {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	snap := kvSnapshot{Data: make(map[string]string, len(kv.data)), LastSeq: make(map[uint64]uint64, len(kv.lastSeq))}
	for k, v := range kv.data {
		snap.Data[k] = v
	}
	for k, v := range kv.lastSeq {
		snap.LastSeq[k] = v
	}
	var buf bytes.Buffer
	_ = gob.NewEncoder(&buf).Encode(&snap)
	return buf.Bytes()
}

func (kv *KVServer) applySnapshot(data []byte, snapIndex int) {
	if len(data) == 0 {
		return
	}
	var snap kvSnapshot
	if err := gob.NewDecoder(bytes.NewBuffer(data)).Decode(&snap); err != nil {
		return
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if snapIndex < kv.lastApplied {
		return
	}
	if snap.Data != nil {
		kv.data = snap.Data
	} else {
		kv.data = make(map[string]string)
	}
	if snap.LastSeq != nil {
		kv.lastSeq = snap.LastSeq
	} else {
		kv.lastSeq = make(map[uint64]uint64)
	}
	kv.lastApplied = snapIndex
	for idx, ch := range kv.notifyCh {
		if idx <= snapIndex {
			delete(kv.notifyCh, idx)
			select {
			case ch <- kvApplyResult{reqID: ""}:
			default:
			}
		}
	}
}

// ---------------------------------------------------------------------------
// Clerk
// ---------------------------------------------------------------------------

var globalClientID atomic.Uint64

func init() {
	globalClientID.Store(uint64(time.Now().UnixNano()))
}

type Clerk struct {
	servers   []*ClientEnd
	clientId  uint64
	seqNum    uint64
	mu        sync.Mutex
	leaderIdx int
}

func MakeClerk(servers []*ClientEnd) *Clerk {
	n := len(servers)
	startIdx := 0
	if n > 0 {
		startIdx = rand.Intn(n)
	}
	return &Clerk{
		servers:   servers,
		clientId:  globalClientID.Add(1),
		leaderIdx: startIdx,
	}
}

func (ck *Clerk) doOp(op, key, value string) string {
	seq := atomic.AddUint64(&ck.seqNum, 1)
	n := len(ck.servers)
	if n == 0 {
		return ""
	}
	attempt := 0
	for {
		ck.mu.Lock()
		start := ck.leaderIdx
		ck.mu.Unlock()

		perm := rand.Perm(n - 1)
		order := make([]int, 0, n)
		order = append(order, start)
		for _, idx := range perm {
			if idx >= start {
				order = append(order, idx+1)
			} else {
				order = append(order, idx)
			}
		}

		for _, i := range order {
			s := ck.servers[i]
			if s == nil {
				continue
			}
			args := &kvRPCArgs{
				ClientId: ck.clientId,
				SeqNum:   seq,
				Key:      key,
				Value:    value,
				Op:       op,
			}
			var reply kvRPCReply
			ok := s.Call("KVServer.HandleOp", args, &reply)
			if ok && !reply.WrongLeader {
				ck.mu.Lock()
				ck.leaderIdx = i
				ck.mu.Unlock()
				return reply.Value
			}
		}
		attempt++
		sleepMs := 10 + attempt
		if sleepMs > 50 {
			sleepMs = 50
		}
		time.Sleep(time.Duration(sleepMs) * time.Millisecond)
	}
}

func (ck *Clerk) Get(key string) string {
	return ck.doOp("Get", key, "")
}

func (ck *Clerk) Put(key, value string) {
	ck.doOp("Put", key, value)
}

func (ck *Clerk) Append(key, value string) {
	ck.doOp("Append", key, value)
}
