package raft

import (
	"bytes"
	crand "crypto/rand"
	"encoding/binary"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type Role int

const (
	StateFollower Role = iota
	StateCandidate
	StateLeader
)

const (
	heartbeatInterval   = 80 * time.Millisecond
	electionTimeoutMin  = 260 * time.Millisecond
	electionTimeoutSpan = 220 * time.Millisecond // [260ms, 480ms]
	electionTickPeriod  = 15 * time.Millisecond
	maxReplicationInFlt = 4
	maxHeartbeatInFlt   = 6
	minResendGap        = 20 * time.Millisecond
	snapResendGap       = 250 * time.Millisecond
)

// LogEntry represents a single entry in the replicated Raft log.
type LogEntry struct {
	Term    int
	Command any
}

// RequestVoteArgs is the RequestVote RPC request payload.
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply is the RequestVote RPC response payload.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs is the AppendEntries RPC request payload.
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply is the AppendEntries RPC response payload,
// including fast conflict rollback metadata.
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
}

// InstallSnapshotArgs is the InstallSnapshot RPC request payload.
type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// InstallSnapshotReply is the InstallSnapshot RPC response payload.
type InstallSnapshotReply struct {
	Term int
}

type persistedState struct {
	T  int
	V  int
	LI int
	LT int
	L  []LogEntry
}

// Raft implements a single Raft consensus peer (Extended Paper + Log Compaction).
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	killCh    chan struct{}

	applyCh   chan ApplyMsg
	applyCond *sync.Cond

	replicateCh chan struct{}
	rng         *rand.Rand

	// Persistent state on all servers
	currentTerm       int
	votedFor          int
	lastIncludedIndex int
	lastIncludedTerm  int
	log               []LogEntry
	snapshot          []byte

	// Volatile state on all servers
	state            Role
	commitIndex      int
	lastApplied      int
	electionDeadline time.Time

	// Pending snapshot received via InstallSnapshot to deliver via applier
	hasPendingSnap   bool
	pendingSnap      []byte
	pendingSnapIndex int
	pendingSnapTerm  int

	// Volatile state on leaders
	nextIndex      []int
	matchIndex     []int
	inFlight       []int
	snapInFlight   []int
	lastSentTime   []time.Time
	lastSentCommit []int
	lastSnapSent   []time.Time
}

func newSeededRand(me int) *rand.Rand {
	var b [8]byte
	var seed int64
	if _, err := crand.Read(b[:]); err == nil {
		seed = int64(binary.LittleEndian.Uint64(b[:]))
	} else {
		seed = time.Now().UnixNano() ^ int64(me+1)*1000003
	}
	return rand.New(rand.NewSource(seed))
}

func cloneBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

// Make initializes and starts a Raft peer.
func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	n := len(peers)
	rf := &Raft{
		peers:          peers,
		persister:      persister,
		me:             me,
		killCh:         make(chan struct{}),
		applyCh:        applyCh,
		replicateCh:    make(chan struct{}, 1),
		rng:            newSeededRand(me),
		currentTerm:    0,
		votedFor:       -1,
		log:            []LogEntry{{Term: 0}},
		state:          StateFollower,
		nextIndex:      make([]int, n),
		matchIndex:     make([]int, n),
		inFlight:       make([]int, n),
		snapInFlight:   make([]int, n),
		lastSentTime:   make([]time.Time, n),
		lastSentCommit: make([]int, n),
		lastSnapSent:   make([]time.Time, n),
	}
	rf.applyCond = sync.NewCond(&rf.mu)

	rf.snapshot = persister.ReadSnapshot()
	rf.readPersist(persister.ReadRaftState())
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
	rf.resetElectionTimerLocked()

	go rf.electionTicker()
	go rf.leaderReplicator()
	go rf.applier()

	return rf
}

func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) lastLogTerm() int {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) logTerm(index int) int {
	return rf.log[index-rf.lastIncludedIndex].Term
}

func (rf *Raft) randomElectionTimeoutLocked() time.Duration {
	extra := time.Duration(rf.rng.Int63n(int64(electionTimeoutSpan)))
	return electionTimeoutMin + extra
}

func (rf *Raft) resetElectionTimerLocked() {
	rf.electionDeadline = time.Now().Add(rf.randomElectionTimeoutLocked())
}

func (rf *Raft) encodeRaftStateLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	ps := persistedState{
		T:  rf.currentTerm,
		V:  rf.votedFor,
		LI: rf.lastIncludedIndex,
		LT: rf.lastIncludedTerm,
		L:  rf.log,
	}
	if err := enc.Encode(ps); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (rf *Raft) persistLocked() {
	data := rf.encodeRaftStateLocked()
	rf.persister.Save(data, rf.snapshot)
}

func (rf *Raft) persistWithSnapshotLocked(snapshot []byte) {
	rf.snapshot = cloneBytes(snapshot)
	data := rf.encodeRaftStateLocked()
	rf.persister.Save(data, rf.snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistedState
	dec := gob.NewDecoder(bytes.NewBuffer(data))
	if err := dec.Decode(&ps); err != nil {
		panic(err)
	}
	rf.currentTerm = ps.T
	rf.votedFor = ps.V
	rf.lastIncludedIndex = ps.LI
	rf.lastIncludedTerm = ps.LT
	if len(ps.L) == 0 {
		rf.log = []LogEntry{{Term: ps.LT}}
	} else {
		rf.log = ps.L
		rf.log[0].Term = ps.LT
	}
}

func (rf *Raft) becomeFollowerLocked(newTerm int) {
	rf.state = StateFollower
	rf.currentTerm = newTerm
	rf.votedFor = -1
	rf.persistLocked()
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = StateLeader
	lastIdx := rf.lastLogIndex()
	for i := range rf.peers {
		rf.nextIndex[i] = lastIdx + 1
		rf.matchIndex[i] = 0
		rf.lastSentTime[i] = time.Time{}
		rf.lastSentCommit[i] = 0
		rf.lastSnapSent[i] = time.Time{}
	}
	rf.matchIndex[rf.me] = lastIdx
	rf.broadcastToPeersLocked(true)
}

func (rf *Raft) signalReplicate() {
	select {
	case rf.replicateCh <- struct{}{}:
	default:
	}
}

func (rf *Raft) isLogUpToDateLocked(candLastIdx, candLastTerm int) bool {
	myLastTerm := rf.lastLogTerm()
	myLastIdx := rf.lastLogIndex()
	if candLastTerm != myLastTerm {
		return candLastTerm > myLastTerm
	}
	return candLastIdx >= myLastIdx
}

func (rf *Raft) lastIncludedIndexSafe() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.lastIncludedIndex
}

// GetState returns the peer's current term and whether it believes it is the leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == StateLeader && !rf.Killed()
}

// Start attempts to start agreement on a new log entry.
func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != StateLeader || rf.Killed() {
		return -1, rf.currentTerm, false
	}

	rf.log = append(rf.log, LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	})
	idx := rf.lastLogIndex()
	term := rf.currentTerm
	rf.matchIndex[rf.me] = idx
	rf.nextIndex[rf.me] = idx + 1
	rf.persistLocked()

	if len(rf.peers) == 1 {
		rf.advanceCommitIndexLocked()
	} else {
		rf.signalReplicate()
	}

	return idx, term, true
}

// Snapshot compacts the Raft log up to and including index and atomically persists state and snapshot.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() || index <= rf.lastIncludedIndex || index > rf.lastLogIndex() {
		return
	}

	offset := index - rf.lastIncludedIndex
	newTerm := rf.log[offset].Term
	remaining := len(rf.log) - offset - 1

	newLog := make([]LogEntry, 1+remaining)
	newLog[0] = LogEntry{Term: newTerm}
	copy(newLog[1:], rf.log[offset+1:])

	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = newTerm
	if rf.commitIndex < index {
		rf.commitIndex = index
	}
	if rf.lastApplied < index {
		rf.lastApplied = index
	}

	rf.persistWithSnapshotLocked(snapshot)
}

// Kill stops this Raft peer and wakes all background goroutines for clean exit.
func (rf *Raft) Kill() {
	if rf.dead.CompareAndSwap(0, 1) {
		close(rf.killCh)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	}
}

// Killed reports whether Kill() has been called on this peer.
func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}

// RequestVote handles incoming RequestVote RPCs.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	needPersist := false
	if args.Term > rf.currentTerm {
		rf.state = StateFollower
		rf.currentTerm = args.Term
		rf.votedFor = -1
		needPersist = true
	}

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) &&
		rf.isLogUpToDateLocked(args.LastLogIndex, args.LastLogTerm) {
		rf.votedFor = args.CandidateId
		needPersist = true
		rf.resetElectionTimerLocked()
		reply.VoteGranted = true
	}

	if needPersist {
		rf.persistLocked()
	}
}

// AppendEntries handles incoming AppendEntries RPCs (heartbeats and log replication).
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	needPersist := false
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		needPersist = true
	}
	rf.state = StateFollower
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	prevIdx := args.PrevLogIndex
	entries := args.Entries

	// Handle RPC whose PrevLogIndex precedes our snapshot boundary.
	if prevIdx < rf.lastIncludedIndex {
		if prevIdx+len(entries) <= rf.lastIncludedIndex {
			if needPersist {
				rf.persistLocked()
			}
			reply.Success = false
			reply.ConflictTerm = -1
			reply.ConflictIndex = rf.lastIncludedIndex + 1
			return
		}
		overlap := rf.lastIncludedIndex - prevIdx
		if entries[overlap-1].Term != rf.lastIncludedTerm {
			if needPersist {
				rf.persistLocked()
			}
			reply.Success = false
			reply.ConflictTerm = -1
			reply.ConflictIndex = rf.lastIncludedIndex + 1
			return
		}
		entries = entries[overlap:]
		prevIdx = rf.lastIncludedIndex
	} else {
		// Follower's log is too short.
		if prevIdx > rf.lastLogIndex() {
			if needPersist {
				rf.persistLocked()
			}
			reply.Success = false
			reply.ConflictTerm = -1
			reply.ConflictIndex = rf.lastLogIndex() + 1
			return
		}
		// Term mismatch at PrevLogIndex: compute ConflictTerm & first ConflictIndex.
		if rf.logTerm(prevIdx) != args.PrevLogTerm {
			conflictTerm := rf.logTerm(prevIdx)
			conflictIdx := prevIdx
			for conflictIdx > rf.lastIncludedIndex+1 && rf.logTerm(conflictIdx-1) == conflictTerm {
				conflictIdx--
			}
			if needPersist {
				rf.persistLocked()
			}
			reply.Success = false
			reply.ConflictTerm = conflictTerm
			reply.ConflictIndex = conflictIdx
			return
		}
	}

	// Merge entries following Figure 2 rules #3 and #4 (never truncate matching suffixes).
	for i, entry := range entries {
		idx := prevIdx + 1 + i
		if idx <= rf.lastLogIndex() {
			if rf.logTerm(idx) != entry.Term {
				// Reallocate truncated slice to drop conflicting suffix cleanly.
				keep := idx - rf.lastIncludedIndex
				newLog := make([]LogEntry, keep+len(entries)-i)
				copy(newLog[:keep], rf.log[:keep])
				copy(newLog[keep:], entries[i:])
				rf.log = newLog
				needPersist = true
				break
			}
		} else {
			rf.log = append(rf.log, entries[i:]...)
			needPersist = true
			break
		}
	}

	if needPersist {
		rf.persistLocked()
	}

	// Advance commitIndex up to min(LeaderCommit, index of last new entry).
	lastNewIndex := prevIdx + len(entries)
	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if lastNewIndex < newCommit {
			newCommit = lastNewIndex
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Signal()
		}
	}

	reply.Success = true
}

// InstallSnapshot handles incoming InstallSnapshot RPCs from the leader.
func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		reply.Term = rf.currentTerm
		return
	}

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}

	needPersist := false
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		needPersist = true
	}
	rf.state = StateFollower
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	// Reject stale or already-committed snapshot so commitIndex and lastApplied never regress.
	if args.LastIncludedIndex <= rf.commitIndex || args.LastIncludedIndex <= rf.lastIncludedIndex {
		if needPersist {
			rf.persistLocked()
		}
		return
	}

	if args.LastIncludedIndex <= rf.lastLogIndex() && rf.logTerm(args.LastIncludedIndex) == args.LastIncludedTerm {
		offset := args.LastIncludedIndex - rf.lastIncludedIndex
		remaining := len(rf.log) - offset - 1
		newLog := make([]LogEntry, 1+remaining)
		newLog[0] = LogEntry{Term: args.LastIncludedTerm}
		copy(newLog[1:], rf.log[offset+1:])
		rf.log = newLog
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}

	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex

	snapCopy := cloneBytes(args.Data)
	rf.persistWithSnapshotLocked(snapCopy)

	rf.hasPendingSnap = true
	rf.pendingSnap = cloneBytes(snapCopy)
	rf.pendingSnapIndex = args.LastIncludedIndex
	rf.pendingSnapTerm = args.LastIncludedTerm
	rf.applyCond.Signal()
}

func (rf *Raft) electionTicker() {
	ticker := time.NewTicker(electionTickPeriod)
	defer ticker.Stop()

	for {
		select {
		case <-rf.killCh:
			return
		case <-ticker.C:
			rf.mu.Lock()
			if rf.Killed() {
				rf.mu.Unlock()
				return
			}
			if rf.state != StateLeader && !time.Now().Before(rf.electionDeadline) {
				rf.startElectionLocked()
			}
			rf.mu.Unlock()
		}
	}
}

func (rf *Raft) startElectionLocked() {
	rf.state = StateCandidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimerLocked()
	rf.persistLocked()

	term := rf.currentTerm
	lastLogIdx := rf.lastLogIndex()
	lastLogTerm := rf.lastLogTerm()
	me := rf.me
	n := len(rf.peers)

	votes := 1
	if votes > n/2 {
		rf.becomeLeaderLocked()
		return
	}

	for peer := 0; peer < n; peer++ {
		if peer == me {
			continue
		}
		go func(server int) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  me,
				LastLogIndex: lastLogIdx,
				LastLogTerm:  lastLogTerm,
			}
			var reply RequestVoteReply
			if !rf.peers[server].Call("Raft.RequestVote", &args, &reply) {
				return
			}

			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.Killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}
			if rf.state != StateCandidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes > n/2 {
					rf.becomeLeaderLocked()
				}
			}
		}(peer)
	}
}

func (rf *Raft) leaderReplicator() {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-rf.killCh:
			return
		case <-rf.replicateCh:
			rf.broadcastToPeers(false)
		case <-ticker.C:
			rf.broadcastToPeers(true)
		}
	}
}

func (rf *Raft) broadcastToPeers(isHeartbeat bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.broadcastToPeersLocked(isHeartbeat)
}

func (rf *Raft) broadcastToPeersLocked(isHeartbeat bool) {
	if rf.state != StateLeader || rf.Killed() {
		return
	}

	now := time.Now()
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		if isHeartbeat && !rf.lastSentTime[peer].IsZero() && now.Sub(rf.lastSentTime[peer]) < heartbeatInterval/2 {
			continue
		}
		rf.dispatchPeerSyncLocked(peer, isHeartbeat, now)
	}
}

func (rf *Raft) dispatchPeerSyncLocked(peer int, isHeartbeat bool, now time.Time) {
	if rf.state != StateLeader || rf.Killed() {
		return
	}

	if rf.nextIndex[peer] > rf.lastLogIndex()+1 {
		rf.nextIndex[peer] = rf.lastLogIndex() + 1
	}

	// If peer lags behind our snapshot boundary, send InstallSnapshot.
	if rf.nextIndex[peer] <= rf.lastIncludedIndex {
		if rf.snapInFlight[peer] > 0 && now.Sub(rf.lastSnapSent[peer]) < snapResendGap {
			return
		}
		if rf.snapInFlight[peer] >= maxReplicationInFlt {
			return
		}
		rf.sendInstallSnapshotLocked(peer, now)
		return
	}

	hasNewEntries := rf.nextIndex[peer] <= rf.lastLogIndex()
	hasNewCommit := rf.commitIndex > rf.lastSentCommit[peer]
	if !isHeartbeat && !hasNewEntries && !hasNewCommit {
		return
	}

	if isHeartbeat {
		if rf.inFlight[peer] >= maxHeartbeatInFlt {
			return
		}
	} else {
		if rf.inFlight[peer] >= maxReplicationInFlt {
			return
		}
		if rf.inFlight[peer] > 0 && now.Sub(rf.lastSentTime[peer]) < minResendGap {
			return
		}
	}

	rf.sendAppendEntriesLocked(peer, now)
}

func (rf *Raft) sendInstallSnapshotLocked(peer int, now time.Time) {
	term := rf.currentTerm
	args := InstallSnapshotArgs{
		Term:              term,
		LeaderId:          rf.me,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Data:              cloneBytes(rf.snapshot),
	}
	rf.snapInFlight[peer]++
	rf.lastSnapSent[peer] = now
	rf.lastSentTime[peer] = now

	go func() {
		var reply InstallSnapshotReply
		ok := rf.peers[peer].Call("Raft.InstallSnapshot", &args, &reply)

		rf.mu.Lock()
		defer rf.mu.Unlock()
		rf.snapInFlight[peer]--

		if !ok || rf.Killed() {
			return
		}
		if reply.Term > rf.currentTerm {
			rf.becomeFollowerLocked(reply.Term)
			return
		}
		if rf.state != StateLeader || rf.currentTerm != term {
			return
		}

		if args.LastIncludedIndex > rf.matchIndex[peer] {
			rf.matchIndex[peer] = args.LastIncludedIndex
		}
		if rf.nextIndex[peer] < rf.matchIndex[peer]+1 {
			rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		}
		rf.advanceCommitIndexLocked()

		if rf.nextIndex[peer] <= rf.lastLogIndex() {
			rf.dispatchPeerSyncLocked(peer, false, time.Now())
		}
	}()
}

func (rf *Raft) sendAppendEntriesLocked(peer int, now time.Time) {
	term := rf.currentTerm
	nextIdx := rf.nextIndex[peer]
	if nextIdx <= rf.lastIncludedIndex {
		rf.sendInstallSnapshotLocked(peer, now)
		return
	}
	if nextIdx > rf.lastLogIndex()+1 {
		nextIdx = rf.lastLogIndex() + 1
		rf.nextIndex[peer] = nextIdx
	}

	prevLogIdx := nextIdx - 1
	prevLogTerm := rf.logTerm(prevLogIdx)

	var entries []LogEntry
	if nextIdx <= rf.lastLogIndex() {
		src := rf.log[nextIdx-rf.lastIncludedIndex:]
		entries = make([]LogEntry, len(src))
		copy(entries, src)
	}

	args := AppendEntriesArgs{
		Term:         term,
		LeaderId:     rf.me,
		PrevLogIndex: prevLogIdx,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	sentLastIdx := prevLogIdx + len(entries)

	rf.inFlight[peer]++
	rf.lastSentTime[peer] = now
	rf.lastSentCommit[peer] = rf.commitIndex

	go func() {
		var reply AppendEntriesReply
		ok := rf.peers[peer].Call("Raft.AppendEntries", &args, &reply)

		rf.mu.Lock()
		defer rf.mu.Unlock()
		rf.inFlight[peer]--

		if !ok || rf.Killed() {
			return
		}
		if reply.Term > rf.currentTerm {
			rf.becomeFollowerLocked(reply.Term)
			return
		}
		if rf.state != StateLeader || rf.currentTerm != term {
			return
		}

		if reply.Success {
			if sentLastIdx > rf.matchIndex[peer] {
				rf.matchIndex[peer] = sentLastIdx
			}
			if rf.nextIndex[peer] < rf.matchIndex[peer]+1 {
				rf.nextIndex[peer] = rf.matchIndex[peer] + 1
			}
			rf.advanceCommitIndexLocked()

			if rf.inFlight[peer] == 0 && (rf.nextIndex[peer] <= rf.lastLogIndex() || rf.commitIndex > rf.lastSentCommit[peer]) {
				rf.dispatchPeerSyncLocked(peer, false, time.Now())
			}
			return
		}

		// Fast conflict rollback: ignore stale rejections if nextIndex already moved.
		if prevLogIdx+1 != rf.nextIndex[peer] {
			return
		}

		if reply.ConflictTerm == -1 {
			rf.nextIndex[peer] = reply.ConflictIndex
		} else {
			searchStart := prevLogIdx - 1
			if searchStart > rf.lastLogIndex() {
				searchStart = rf.lastLogIndex()
			}
			lastIdxOfTerm := -1
			for i := searchStart; i >= rf.lastIncludedIndex; i-- {
				t := rf.logTerm(i)
				if t == reply.ConflictTerm {
					lastIdxOfTerm = i
					break
				}
				if t < reply.ConflictTerm {
					break
				}
			}
			if lastIdxOfTerm != -1 {
				rf.nextIndex[peer] = lastIdxOfTerm + 1
			} else {
				rf.nextIndex[peer] = reply.ConflictIndex
			}
		}

		if rf.nextIndex[peer] < 1 {
			rf.nextIndex[peer] = 1
		}
		if rf.nextIndex[peer] < rf.matchIndex[peer]+1 {
			rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		}
		if rf.nextIndex[peer] > rf.lastLogIndex()+1 {
			rf.nextIndex[peer] = rf.lastLogIndex() + 1
		}

		// Immediately drive next catch-up RTT.
		rf.dispatchPeerSyncLocked(peer, true, time.Now())
	}()
}

// advanceCommitIndexLocked enforces Raft Figure 8 (§5.4.2): only entries from
// rf.currentTerm may be directly committed by majority replication.
func (rf *Raft) advanceCommitIndexLocked() {
	if rf.state != StateLeader {
		return
	}
	n := len(rf.peers)
	for idx := rf.lastLogIndex(); idx > rf.commitIndex; idx-- {
		if rf.logTerm(idx) != rf.currentTerm {
			break
		}
		count := 1
		for peer := 0; peer < n; peer++ {
			if peer != rf.me && rf.matchIndex[peer] >= idx {
				count++
			}
		}
		if count > n/2 {
			rf.commitIndex = idx
			rf.applyCond.Signal()
			rf.signalReplicate()
			break
		}
	}
}

func (rf *Raft) sendApplyMsg(msg ApplyMsg) bool {
	if rf.Killed() {
		return false
	}
	select {
	case rf.applyCh <- msg:
		return true
	case <-rf.killCh:
		return false
	}
}

// applier is the single ordered goroutine delivering committed log entries and
// installed snapshots to applyCh without holding rf.mu during channel sends.
func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		for !rf.Killed() && !rf.hasPendingSnap && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}

		if rf.hasPendingSnap {
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.pendingSnap,
				SnapshotTerm:  rf.pendingSnapTerm,
				SnapshotIndex: rf.pendingSnapIndex,
			}
			rf.hasPendingSnap = false
			rf.pendingSnap = nil
			rf.pendingSnapIndex = 0
			rf.pendingSnapTerm = 0
			rf.mu.Unlock()

			if !rf.sendApplyMsg(msg) {
				return
			}
			continue
		}

		if rf.lastApplied < rf.lastIncludedIndex {
			rf.lastApplied = rf.lastIncludedIndex
		}
		if rf.lastApplied >= rf.commitIndex {
			rf.mu.Unlock()
			continue
		}

		nextIdx := rf.lastApplied + 1
		entry := rf.log[nextIdx-rf.lastIncludedIndex]
		rf.lastApplied = nextIdx
		msg := ApplyMsg{
			CommandValid: true,
			Command:      entry.Command,
			CommandIndex: nextIdx,
		}
		rf.mu.Unlock()

		if !rf.sendApplyMsg(msg) {
			return
		}
	}
}
