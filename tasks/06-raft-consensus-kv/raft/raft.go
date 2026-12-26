package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type peerRole uint8

const (
	roleFollower peerRole = iota
	roleCandidate
	roleLeader
)

const (
	heartbeatInterval  = 80 * time.Millisecond
	minElectionTimeout = 280
	maxElectionTimeout = 460
)

// LogEntry represents a single entry in the Raft replicated log.
// log[0] is always a sentinel entry holding {Term: lastIncludedTerm} at index lastIncludedIndex.
type LogEntry struct {
	Term    int
	Command any
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term    int
	Success bool
	XTerm   int
	XIndex  int
	XLen    int
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	stopOnce  sync.Once
	stopCh    chan struct{}

	applyCh   chan ApplyMsg
	applyCond *sync.Cond

	// Persistent state on all servers
	currentTerm       int
	votedFor          int
	log               []LogEntry
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte

	// Volatile state on all servers
	role             peerRole
	commitIndex      int
	lastApplied      int
	electionDeadline time.Time
	pendingSnapshot  *ApplyMsg

	// Volatile state on leaders
	nextIndex  []int
	matchIndex []int
}

func cloneBytesSlice(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func randomElectionDuration() time.Duration {
	ms := minElectionTimeout + rand.Intn(maxElectionTimeout-minElectionTimeout)
	return time.Duration(ms) * time.Millisecond
}

func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:             peers,
		persister:         persister,
		me:                me,
		stopCh:            make(chan struct{}),
		applyCh:           applyCh,
		currentTerm:       0,
		votedFor:          -1,
		log:               []LogEntry{{Term: 0}},
		lastIncludedIndex: 0,
		lastIncludedTerm:  0,
		role:              roleFollower,
		nextIndex:         make([]int, len(peers)),
		matchIndex:        make([]int, len(peers)),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.resetElectionTimerLocked()

	rf.readPersist(persister.ReadRaftState(), persister.ReadSnapshot())

	go rf.tickerLoop()
	go rf.applierLoop()

	return rf
}

func (rf *Raft) lastLogIndexLocked() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) lastLogTermLocked() int {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) sliceIdxLocked(realIdx int) int {
	return realIdx - rf.lastIncludedIndex
}

func (rf *Raft) termAtLocked(realIdx int) int {
	return rf.log[realIdx-rf.lastIncludedIndex].Term
}

func (rf *Raft) resetElectionTimerLocked() {
	rf.electionDeadline = time.Now().Add(randomElectionDuration())
}

func (rf *Raft) encodeStateLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	_ = enc.Encode(rf.currentTerm)
	_ = enc.Encode(rf.votedFor)
	_ = enc.Encode(rf.lastIncludedIndex)
	_ = enc.Encode(rf.lastIncludedTerm)
	_ = enc.Encode(rf.log)
	return buf.Bytes()
}

func (rf *Raft) persistLocked() {
	rf.persister.Save(rf.encodeStateLocked(), rf.snapshot)
}

func (rf *Raft) readPersist(state []byte, snap []byte) {
	rf.snapshot = cloneBytesSlice(snap)
	if len(state) == 0 {
		return
	}
	dec := gob.NewDecoder(bytes.NewBuffer(state))
	var currentTerm int
	var votedFor int
	var lastIncIdx int
	var lastIncTerm int
	var entries []LogEntry
	if dec.Decode(&currentTerm) != nil ||
		dec.Decode(&votedFor) != nil ||
		dec.Decode(&lastIncIdx) != nil ||
		dec.Decode(&lastIncTerm) != nil ||
		dec.Decode(&entries) != nil {
		return
	}
	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.lastIncludedIndex = lastIncIdx
	rf.lastIncludedTerm = lastIncTerm
	if len(entries) == 0 {
		rf.log = []LogEntry{{Term: lastIncTerm}}
	} else {
		rf.log = entries
	}
	rf.commitIndex = lastIncIdx
	rf.lastApplied = lastIncIdx
}

func (rf *Raft) becomeFollowerLocked(newTerm int) {
	changed := rf.currentTerm != newTerm
	rf.role = roleFollower
	if newTerm > rf.currentTerm {
		rf.currentTerm = newTerm
		rf.votedFor = -1
		changed = true
	}
	if changed {
		rf.persistLocked()
	}
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == roleLeader && !rf.Killed()
}

func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() || rf.role != roleLeader {
		return -1, rf.currentTerm, false
	}

	rf.log = append(rf.log, LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	})
	idx := rf.lastLogIndexLocked()
	term := rf.currentTerm
	rf.matchIndex[rf.me] = idx
	rf.nextIndex[rf.me] = idx + 1
	rf.persistLocked()

	if len(rf.peers) == 1 {
		rf.commitIndex = idx
		rf.applyCond.Broadcast()
	} else {
		rf.broadcastReplicationLocked()
	}
	return idx, term, true
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() || index <= rf.lastIncludedIndex || index > rf.commitIndex || index > rf.lastLogIndexLocked() {
		return
	}

	snapTerm := rf.termAtLocked(index)
	tail := rf.log[rf.sliceIdxLocked(index):]
	newLog := make([]LogEntry, len(tail))
	copy(newLog, tail)
	newLog[0] = LogEntry{Term: snapTerm, Command: nil}

	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = snapTerm
	rf.snapshot = cloneBytesSlice(snapshot)
	if rf.commitIndex < index {
		rf.commitIndex = index
	}
	if rf.lastApplied < index {
		rf.lastApplied = index
	}
	rf.persistLocked()
}

func (rf *Raft) Kill() {
	rf.dead.Store(1)
	rf.stopOnce.Do(func() {
		close(rf.stopCh)
	})
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}

// --- RPC Handlers ---

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	reply.Term = rf.currentTerm

	myLastTerm := rf.lastLogTermLocked()
	myLastIdx := rf.lastLogIndexLocked()
	upToDate := args.LastLogTerm > myLastTerm ||
		(args.LastLogTerm == myLastTerm && args.LastLogIndex >= myLastIdx)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		rf.resetElectionTimerLocked()
		rf.persistLocked()
		reply.VoteGranted = true
		return
	}
	reply.VoteGranted = false
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.role != roleFollower {
		rf.role = roleFollower
	}
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	prevIdx := args.PrevLogIndex
	prevTerm := args.PrevLogTerm
	entries := args.Entries

	// Handle RPC whose PrevLogIndex falls below our compacted snapshot boundary
	if prevIdx < rf.lastIncludedIndex {
		skip := rf.lastIncludedIndex - prevIdx
		if skip > len(entries) {
			// Entire AppendEntries payload is already covered by snapshot
			if args.LeaderCommit > rf.commitIndex {
				newCommit := args.LeaderCommit
				if last := rf.lastLogIndexLocked(); newCommit > last {
					newCommit = last
				}
				if newCommit > rf.commitIndex {
					rf.commitIndex = newCommit
					rf.applyCond.Broadcast()
				}
			}
			reply.Success = true
			return
		}
		if skip > 0 && entries[skip-1].Term != rf.lastIncludedTerm {
			reply.Success = false
			reply.XTerm = -1
			reply.XIndex = -1
			reply.XLen = rf.lastIncludedIndex + 1
			return
		}
		prevIdx = rf.lastIncludedIndex
		prevTerm = rf.lastIncludedTerm
		entries = entries[skip:]
	}

	if prevIdx > rf.lastLogIndexLocked() {
		reply.Success = false
		reply.XTerm = -1
		reply.XIndex = -1
		reply.XLen = rf.lastLogIndexLocked() + 1
		return
	}

	if rf.termAtLocked(prevIdx) != prevTerm {
		xTerm := rf.termAtLocked(prevIdx)
		xIdx := prevIdx
		for xIdx > rf.lastIncludedIndex+1 && rf.termAtLocked(xIdx-1) == xTerm {
			xIdx--
		}
		reply.Success = false
		reply.XTerm = xTerm
		reply.XIndex = xIdx
		reply.XLen = rf.lastLogIndexLocked() + 1
		return
	}

	// Merge entries carefully without truncating a longer matching suffix from a reordered newer RPC
	logChanged := false
	insertStart := prevIdx + 1
	for i, ent := range entries {
		pos := insertStart + i
		if pos <= rf.lastLogIndexLocked() {
			if rf.termAtLocked(pos) != ent.Term {
				cut := rf.sliceIdxLocked(pos)
				newLog := make([]LogEntry, cut+len(entries)-i)
				copy(newLog, rf.log[:cut])
				copy(newLog[cut:], entries[i:])
				rf.log = newLog
				logChanged = true
				break
			}
		} else {
			rf.log = append(rf.log, entries[i:]...)
			logChanged = true
			break
		}
	}

	if logChanged {
		rf.persistLocked()
	}

	lastNewIdx := prevIdx + len(entries)
	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if lastNewIdx < newCommit {
			newCommit = lastNewIdx
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Broadcast()
		}
	}

	reply.Success = true
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.role != roleFollower {
		rf.role = roleFollower
	}
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	// Ignore stale snapshots at or behind our already-committed prefix
	if args.LastIncludedIndex <= rf.commitIndex || args.LastIncludedIndex <= rf.lastIncludedIndex {
		return
	}

	var newLog []LogEntry
	if args.LastIncludedIndex <= rf.lastLogIndexLocked() &&
		rf.termAtLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		tail := rf.log[rf.sliceIdxLocked(args.LastIncludedIndex):]
		newLog = make([]LogEntry, len(tail))
		copy(newLog, tail)
		newLog[0] = LogEntry{Term: args.LastIncludedTerm, Command: nil}
	} else {
		newLog = []LogEntry{{Term: args.LastIncludedTerm, Command: nil}}
	}

	snapCopy := cloneBytesSlice(args.Data)
	rf.log = newLog
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = snapCopy
	rf.commitIndex = args.LastIncludedIndex
	rf.lastApplied = args.LastIncludedIndex
	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      cloneBytesSlice(args.Data),
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.persistLocked()
	rf.applyCond.Broadcast()
}

// --- Election & Replication Loops ---

func (rf *Raft) tickerLoop() {
	var lastHeartbeat time.Time
	for !rf.Killed() {
		rf.mu.Lock()
		now := time.Now()
		switch rf.role {
		case roleLeader:
			if now.Sub(lastHeartbeat) >= heartbeatInterval {
				lastHeartbeat = now
				rf.broadcastReplicationLocked()
			}
		default:
			if !now.Before(rf.electionDeadline) {
				rf.startElectionLocked()
			}
		}
		rf.mu.Unlock()

		select {
		case <-time.After(15 * time.Millisecond):
		case <-rf.stopCh:
			return
		}
	}
}

func (rf *Raft) startElectionLocked() {
	rf.role = roleCandidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimerLocked()
	rf.persistLocked()

	term := rf.currentTerm
	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()
	votes := 1
	quorum := len(rf.peers)/2 + 1

	if votes >= quorum {
		rf.becomeLeaderLocked()
		return
	}

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		args := &RequestVoteArgs{
			Term:         term,
			CandidateId:  rf.me,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		}
		go func(p int, req *RequestVoteArgs) {
			reply := &RequestVoteReply{}
			if !rf.peers[p].Call("Raft.RequestVote", req, reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.Killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.resetElectionTimerLocked()
				return
			}
			if rf.role != roleCandidate || rf.currentTerm != req.Term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes >= quorum && rf.role == roleCandidate {
					rf.becomeLeaderLocked()
				}
			}
		}(peer, args)
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.role = roleLeader
	lastIdx := rf.lastLogIndexLocked()
	for i := range rf.peers {
		rf.nextIndex[i] = lastIdx + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = lastIdx
	rf.broadcastReplicationLocked()
}

func (rf *Raft) broadcastReplicationLocked() {
	if rf.role != roleLeader || rf.Killed() {
		return
	}
	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		rf.replicateToPeerLocked(peer)
	}
}

func (rf *Raft) replicateToPeerLocked(peer int) {
	if rf.role != roleLeader || rf.Killed() {
		return
	}

	if rf.nextIndex[peer] <= rf.lastIncludedIndex {
		args := &InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderId:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              cloneBytesSlice(rf.snapshot),
		}
		go rf.sendInstallSnapshot(peer, args)
		return
	}

	prevIdx := rf.nextIndex[peer] - 1
	prevTerm := rf.termAtLocked(prevIdx)
	tail := rf.log[rf.sliceIdxLocked(prevIdx+1):]
	entries := make([]LogEntry, len(tail))
	copy(entries, tail)

	args := &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	go rf.sendAppendEntries(peer, args)
}

func (rf *Raft) sendInstallSnapshot(peer int, args *InstallSnapshotArgs) {
	reply := &InstallSnapshotReply{}
	if !rf.peers[peer].Call("Raft.InstallSnapshot", args, reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		rf.resetElectionTimerLocked()
		return
	}
	if rf.role != roleLeader || rf.currentTerm != args.Term {
		return
	}
	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
	}
	if args.LastIncludedIndex+1 > rf.nextIndex[peer] {
		rf.nextIndex[peer] = args.LastIncludedIndex + 1
	}
	rf.advanceCommitIndexLocked()
}

func (rf *Raft) sendAppendEntries(peer int, args *AppendEntriesArgs) {
	reply := &AppendEntriesReply{}
	if !rf.peers[peer].Call("Raft.AppendEntries", args, reply) {
		return
	}

	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		rf.resetElectionTimerLocked()
		return
	}
	if rf.role != roleLeader || rf.currentTerm != args.Term {
		return
	}

	if reply.Success {
		matched := args.PrevLogIndex + len(args.Entries)
		if matched > rf.matchIndex[peer] {
			rf.matchIndex[peer] = matched
		}
		if rf.matchIndex[peer]+1 > rf.nextIndex[peer] {
			rf.nextIndex[peer] = rf.matchIndex[peer] + 1
		}
		rf.advanceCommitIndexLocked()
		return
	}

	// Fast conflict backtracking
	if reply.XTerm == -1 {
		next := reply.XLen
		if next < 1 {
			next = 1
		}
		rf.nextIndex[peer] = next
	} else {
		foundIdx := -1
		for idx := rf.lastLogIndexLocked(); idx > rf.lastIncludedIndex; idx-- {
			t := rf.termAtLocked(idx)
			if t == reply.XTerm {
				foundIdx = idx
				break
			}
			if t < reply.XTerm {
				break
			}
		}
		if foundIdx != -1 {
			rf.nextIndex[peer] = foundIdx + 1
		} else {
			next := reply.XIndex
			if next < 1 {
				next = 1
			}
			rf.nextIndex[peer] = next
		}
	}

	// Never let an out-of-order rejection push nextIndex below confirmed matchIndex+1
	if rf.nextIndex[peer] <= rf.matchIndex[peer] {
		rf.nextIndex[peer] = rf.matchIndex[peer] + 1
	}

	// Immediately trigger catch-up round so divergent logs converge in minimal RTTs
	rf.replicateToPeerLocked(peer)
}

func (rf *Raft) advanceCommitIndexLocked() {
	if rf.role != roleLeader {
		return
	}
	rf.matchIndex[rf.me] = rf.lastLogIndexLocked()
	quorum := len(rf.peers)/2 + 1

	for n := rf.lastLogIndexLocked(); n > rf.commitIndex && n > rf.lastIncludedIndex; n-- {
		// Raft Figure 8 Safety: only commit entries from the leader's currentTerm!
		if rf.termAtLocked(n) != rf.currentTerm {
			continue
		}
		count := 0
		for i := range rf.peers {
			if rf.matchIndex[i] >= n {
				count++
			}
		}
		if count >= quorum {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			break
		}
	}
}

func (rf *Raft) applierLoop() {
	for !rf.Killed() {
		rf.mu.Lock()
		for !rf.Killed() && rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}

		if rf.pendingSnapshot != nil {
			snapMsg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			if rf.lastApplied < snapMsg.SnapshotIndex {
				rf.lastApplied = snapMsg.SnapshotIndex
			}
			rf.mu.Unlock()

			select {
			case rf.applyCh <- snapMsg:
			case <-rf.stopCh:
				return
			}
			continue
		}

		if rf.lastApplied < rf.lastIncludedIndex {
			rf.lastApplied = rf.lastIncludedIndex
			rf.mu.Unlock()
			continue
		}

		nextIdx := rf.lastApplied + 1
		if nextIdx > rf.commitIndex || nextIdx > rf.lastLogIndexLocked() {
			rf.mu.Unlock()
			continue
		}

		cmdMsg := ApplyMsg{
			CommandValid: true,
			Command:      rf.log[rf.sliceIdxLocked(nextIdx)].Command,
			CommandIndex: nextIdx,
		}
		rf.lastApplied = nextIdx
		rf.mu.Unlock()

		select {
		case rf.applyCh <- cmdMsg:
		case <-rf.stopCh:
			return
		}
	}
}
