package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

const (
	roleFollower = iota
	roleCandidate
	roleLeader
)

const (
	heartbeatInterval = 50 * time.Millisecond
	electionMin       = 250 * time.Millisecond
	electionMax       = 450 * time.Millisecond
)

type LogEntry struct {
	Index   int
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
	Term          int
	Success       bool
	ConflictTerm  int
	ConflictIndex int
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

type persistentState struct {
	Term              int
	VotedFor          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Log               []LogEntry
}

// Raft is a complete leader-based replicated log implementation.
type Raft struct {
	mu        sync.Mutex
	applyCond *sync.Cond

	peers     []*ClientEnd
	persister *Persister
	me        int
	applyCh   chan ApplyMsg

	dead     atomic.Int32
	done     chan struct{}
	killOnce sync.Once

	currentTerm int
	votedFor    int
	log         []LogEntry

	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte

	commitIndex int
	lastApplied int

	role            int
	leaderId        int
	voteCount       int
	lastElection    time.Time
	electionTimeout time.Duration
	lastHeartbeat   time.Time

	nextIndex  []int
	matchIndex []int

	pendingSnapshot      []byte
	pendingSnapshotIndex int
	pendingSnapshotTerm  int

	random *rand.Rand
}

func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:        peers,
		persister:    persister,
		me:           me,
		applyCh:      applyCh,
		done:         make(chan struct{}),
		votedFor:     -1,
		role:         roleFollower,
		leaderId:     -1,
		nextIndex:    make([]int, len(peers)),
		matchIndex:   make([]int, len(peers)),
		random:       rand.New(rand.NewSource(time.Now().UnixNano() + int64(me)*1000003)),
		lastElection: time.Now(),
	}
	rf.electionTimeout = rf.randomElectionTimeout()
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.restoreLocked()

	go rf.electionLoop()
	go rf.applyLoop()
	return rf
}

func (rf *Raft) randomElectionTimeout() time.Duration {
	return electionMin + time.Duration(rf.random.Int63n(int64(electionMax-electionMin)))
}

func (rf *Raft) restoreLocked() {
	if rf.persister == nil {
		return
	}
	rf.snapshot = rf.persister.ReadSnapshot()
	data := rf.persister.ReadRaftState()
	if len(data) == 0 {
		return
	}

	var state persistentState
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&state); err != nil {
		panic(err)
	}
	rf.currentTerm = state.Term
	rf.votedFor = state.VotedFor
	rf.lastIncludedIndex = state.LastIncludedIndex
	rf.lastIncludedTerm = state.LastIncludedTerm
	rf.log = append([]LogEntry(nil), state.Log...)
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
}

func (rf *Raft) persistLocked() {
	if rf.persister == nil {
		return
	}
	state := persistentState{
		Term:              rf.currentTerm,
		VotedFor:          rf.votedFor,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Log:               append([]LogEntry(nil), rf.log...),
	}
	var buffer bytes.Buffer
	if err := gob.NewEncoder(&buffer).Encode(state); err != nil {
		panic(err)
	}
	rf.persister.Save(buffer.Bytes(), append([]byte(nil), rf.snapshot...))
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

	index := rf.lastLogIndexLocked() + 1
	entry := LogEntry{Index: index, Term: rf.currentTerm, Command: command}
	rf.log = append(rf.log, entry)
	rf.persistLocked()
	rf.advanceCommitLocked()
	rf.wakeReplicationLocked()
	return index, rf.currentTerm, true
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() || index <= rf.lastIncludedIndex {
		return
	}
	if index > rf.lastLogIndexLocked() {
		return
	}

	term, ok := rf.termAtLocked(index)
	if !ok {
		return
	}

	cut := index - rf.lastIncludedIndex
	if cut < len(rf.log) {
		rf.log = append([]LogEntry(nil), rf.log[cut:]...)
	} else {
		rf.log = nil
	}
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.snapshot = append([]byte(nil), snapshot...)
	rf.persistLocked()
	rf.applyCond.Broadcast()
}

func (rf *Raft) Kill() {
	rf.killOnce.Do(func() {
		rf.dead.Store(1)
		close(rf.done)
		rf.mu.Lock()
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	})
}

func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}

func (rf *Raft) lastLogIndexLocked() int {
	return rf.lastIncludedIndex + len(rf.log)
}

func (rf *Raft) lastLogTermLocked() int {
	if len(rf.log) > 0 {
		return rf.log[len(rf.log)-1].Term
	}
	return rf.lastIncludedTerm
}

func (rf *Raft) termAtLocked(index int) (int, bool) {
	if index == rf.lastIncludedIndex {
		return rf.lastIncludedTerm, true
	}
	if index < rf.lastIncludedIndex || index > rf.lastLogIndexLocked() {
		return 0, false
	}
	return rf.log[index-rf.lastIncludedIndex-1].Term, true
}

func (rf *Raft) firstIndexOfTermLocked(term int) int {
	if term == rf.lastIncludedTerm {
		return rf.lastIncludedIndex
	}
	for i, entry := range rf.log {
		if entry.Term == term {
			return rf.lastIncludedIndex + i + 1
		}
	}
	return rf.lastIncludedIndex + 1
}

func (rf *Raft) lastIndexOfTermLocked(term int) int {
	for i := len(rf.log) - 1; i >= 0; i-- {
		if rf.log[i].Term == term {
			return rf.lastIncludedIndex + i + 1
		}
	}
	return 0
}

func (rf *Raft) becomeFollowerLocked(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persistLocked()
	}
	rf.role = roleFollower
	rf.leaderId = -1
	rf.voteCount = 0
	rf.lastElection = time.Now()
	rf.electionTimeout = rf.randomElectionTimeout()
}

func (rf *Raft) electionLoop() {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-rf.done:
			return
		case now := <-ticker.C:
			rf.tick(now)
		}
	}
}

func (rf *Raft) tick(now time.Time) {
	rf.mu.Lock()
	if rf.Killed() {
		rf.mu.Unlock()
		return
	}

	if rf.role == roleLeader {
		if now.Sub(rf.lastHeartbeat) >= heartbeatInterval {
			rf.lastHeartbeat = now
			rf.wakeReplicationLocked()
		}
		rf.mu.Unlock()
		return
	}

	if now.Sub(rf.lastElection) >= rf.electionTimeout {
		rf.startElectionLocked()
	}
	rf.mu.Unlock()
}

func (rf *Raft) startElectionLocked() {
	rf.currentTerm++
	rf.role = roleCandidate
	rf.votedFor = rf.me
	rf.voteCount = 1
	rf.leaderId = -1
	rf.lastElection = time.Now()
	rf.electionTimeout = rf.randomElectionTimeout()
	rf.persistLocked()

	term := rf.currentTerm
	lastIndex := rf.lastLogIndexLocked()
	lastTerm := rf.lastLogTermLocked()

	for peer := range rf.peers {
		if peer == rf.me {
			continue
		}
		go rf.sendRequestVote(peer, term, lastIndex, lastTerm)
	}
}

func (rf *Raft) sendRequestVote(peer, term, lastIndex, lastTerm int) {
	args := &RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: lastIndex,
		LastLogTerm:  lastTerm,
	}
	reply := &RequestVoteReply{}
	if rf.peers[peer].Call("Raft.RequestVote", args, reply) {
		rf.handleVoteReply(term, peer, reply)
	}
}

func (rf *Raft) handleVoteReply(term, peer int, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() || rf.role != roleCandidate || rf.currentTerm != term {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return
	}
	if !reply.VoteGranted {
		return
	}

	rf.voteCount++
	if rf.voteCount*2 > len(rf.peers) {
		rf.role = roleLeader
		rf.leaderId = rf.me
		rf.lastHeartbeat = time.Now()
		lastIndex := rf.lastLogIndexLocked()
		for i := range rf.nextIndex {
			rf.nextIndex[i] = lastIndex + 1
			rf.matchIndex[i] = 0
		}
		rf.wakeReplicationLocked()
	}
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		return
	}
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}

	upToDate := args.LastLogTerm > rf.lastLogTermLocked() ||
		(args.LastLogTerm == rf.lastLogTermLocked() &&
			args.LastLogIndex >= rf.lastLogIndexLocked())

	canVote := rf.votedFor == -1 || rf.votedFor == args.CandidateId
	if canVote && upToDate {
		rf.votedFor = args.CandidateId
		rf.lastElection = time.Now()
		rf.persistLocked()
		reply.VoteGranted = true
	} else {
		reply.VoteGranted = false
	}
	reply.Term = rf.currentTerm
}

func (rf *Raft) wakeReplicationLocked() {
	for peer := range rf.peers {
		if peer != rf.me {
			go rf.replicate(peer)
		}
	}
}

func (rf *Raft) replicate(peer int) {
	rf.mu.Lock()
	if rf.Killed() || rf.role != roleLeader {
		rf.mu.Unlock()
		return
	}

	if rf.nextIndex[peer] <= rf.lastIncludedIndex {
		args := &InstallSnapshotArgs{
			Term:              rf.currentTerm,
			LeaderId:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              append([]byte(nil), rf.snapshot...),
		}
		term := rf.currentTerm
		rf.mu.Unlock()

		reply := &InstallSnapshotReply{}
		if rf.peers[peer].Call("Raft.InstallSnapshot", args, reply) {
			rf.handleInstallSnapshotReply(peer, term, args.LastIncludedIndex, reply)
		}
		return
	}

	prevIndex := rf.nextIndex[peer] - 1
	prevTerm, _ := rf.termAtLocked(prevIndex)
	start := prevIndex - rf.lastIncludedIndex
	var entries []LogEntry
	if start >= 0 && start < len(rf.log) {
		entries = append([]LogEntry(nil), rf.log[start:]...)
	}

	args := &AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevIndex,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	term := rf.currentTerm
	rf.mu.Unlock()

	reply := &AppendEntriesReply{}
	if rf.peers[peer].Call("Raft.AppendEntries", args, reply) {
		rf.handleAppendReply(peer, term, prevIndex, len(entries), reply)
	}
}

func (rf *Raft) handleAppendReply(peer, term, prevIndex, entryCount int, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() || rf.currentTerm != term || rf.role != roleLeader {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return
	}
	if !reply.Success {
		// Ignore a delayed rejection from an older replication request if the
		// peer has already advanced past that request's log suffix.
		if prevIndex+entryCount <= rf.matchIndex[peer] {
			return
		}
		if reply.ConflictTerm > 0 {
			lastIndex := rf.lastIndexOfTermLocked(reply.ConflictTerm)
			if lastIndex > 0 {
				rf.nextIndex[peer] = lastIndex + 1
			} else {
				rf.nextIndex[peer] = maxInt(1, reply.ConflictIndex)
			}
		} else {
			rf.nextIndex[peer] = maxInt(1, reply.ConflictIndex)
		}
		if rf.nextIndex[peer] < 1 {
			rf.nextIndex[peer] = 1
		}
		return
	}

	replicatedIndex := prevIndex + entryCount
	if replicatedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = replicatedIndex
	}
	rf.nextIndex[peer] = rf.matchIndex[peer] + 1
	rf.advanceCommitLocked()
}

func (rf *Raft) advanceCommitLocked() {
	for index := rf.commitIndex + 1; index <= rf.lastLogIndexLocked(); index++ {
		term, ok := rf.termAtLocked(index)
		if !ok || term != rf.currentTerm {
			continue
		}

		replicas := 1
		for peer := range rf.peers {
			if peer != rf.me && rf.matchIndex[peer] >= index {
				replicas++
			}
		}
		if replicas*2 > len(rf.peers) {
			rf.commitIndex = index
			rf.applyCond.Broadcast()
		}
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		return
	}
	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		reply.Success = false
		return
	}

	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else {
		rf.role = roleFollower
		rf.leaderId = args.LeaderId
		rf.lastElection = time.Now()
	}

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.Success = false
		reply.ConflictTerm = rf.lastIncludedTerm
		reply.ConflictIndex = rf.lastIncludedIndex
		return
	}

	prevTerm, ok := rf.termAtLocked(args.PrevLogIndex)
	if !ok || prevTerm != args.PrevLogTerm {
		reply.Success = false
		if args.PrevLogIndex >= rf.lastIncludedIndex &&
			args.PrevLogIndex <= rf.lastLogIndexLocked() {
			conflictTerm, _ := rf.termAtLocked(args.PrevLogIndex)
			reply.ConflictTerm = conflictTerm
			reply.ConflictIndex = rf.firstIndexOfTermLocked(conflictTerm)
		} else if args.PrevLogIndex > rf.lastLogIndexLocked() {
			reply.ConflictIndex = rf.lastLogIndexLocked() + 1
		} else {
			reply.ConflictTerm = rf.lastIncludedTerm
			reply.ConflictIndex = rf.lastIncludedIndex
		}
		return
	}

	// Prev entry matches; append or repair suffix.
	for _, incoming := range args.Entries {
		if incoming.Index <= rf.lastIncludedIndex {
			continue
		}
		localIndex := incoming.Index - rf.lastIncludedIndex - 1
		if localIndex < len(rf.log) {
			if rf.log[localIndex].Term != incoming.Term {
				rf.log = append([]LogEntry(nil), rf.log[:localIndex]...)
				rf.log = append(rf.log, incoming)
			}
		} else {
			rf.log = append(rf.log, incoming)
		}
	}

	rf.persistLocked()

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = minInt(args.LeaderCommit, rf.lastLogIndexLocked())
		rf.applyCond.Broadcast()
	}
	reply.Success = true
}

func (rf *Raft) handleInstallSnapshotReply(peer, term, snapshotIndex int, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() || rf.currentTerm != term || rf.role != roleLeader {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		return
	}
	rf.matchIndex[peer] = maxInt(rf.matchIndex[peer], snapshotIndex)
	rf.nextIndex[peer] = snapshotIndex + 1
	rf.advanceCommitLocked()
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		return
	}
	reply.Term = rf.currentTerm

	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else {
		rf.role = roleFollower
		rf.leaderId = args.LeaderId
		rf.lastElection = time.Now()
	}

	if args.LastIncludedIndex > rf.lastIncludedIndex {
		rf.lastIncludedIndex = args.LastIncludedIndex
		rf.lastIncludedTerm = args.LastIncludedTerm
		rf.snapshot = append([]byte(nil), args.Data...)
		rf.log = nil
		rf.pendingSnapshot = append([]byte(nil), args.Data...)
		rf.pendingSnapshotIndex = args.LastIncludedIndex
		rf.pendingSnapshotTerm = args.LastIncludedTerm
		if rf.commitIndex < args.LastIncludedIndex {
			rf.commitIndex = args.LastIncludedIndex
		}
		rf.persistLocked()
		rf.applyCond.Broadcast()
	}
}

func (rf *Raft) applyLoop() {
	for {
		rf.mu.Lock()
		for !rf.Killed() &&
			rf.pendingSnapshot == nil &&
			rf.lastApplied >= rf.commitIndex &&
			rf.lastApplied >= rf.lastIncludedIndex {
			rf.applyCond.Wait()
		}
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}

		if rf.pendingSnapshot != nil {
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      append([]byte(nil), rf.pendingSnapshot...),
				SnapshotTerm:  rf.pendingSnapshotTerm,
				SnapshotIndex: rf.pendingSnapshotIndex,
			}
			index := rf.pendingSnapshotIndex
			rf.pendingSnapshot = nil
			rf.mu.Unlock()

			if !rf.sendApply(msg) {
				return
			}

			rf.mu.Lock()
			if rf.lastApplied < index {
				rf.lastApplied = index
			}
			rf.applyCond.Broadcast()
			rf.mu.Unlock()
			continue
		}

		if rf.lastApplied < rf.lastIncludedIndex {
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      append([]byte(nil), rf.snapshot...),
				SnapshotTerm:  rf.lastIncludedTerm,
				SnapshotIndex: rf.lastIncludedIndex,
			}
			index := rf.lastIncludedIndex
			rf.mu.Unlock()

			if !rf.sendApply(msg) {
				return
			}
			rf.mu.Lock()
			rf.lastApplied = index
			rf.mu.Unlock()
			continue
		}

		from := rf.lastApplied + 1
		to := rf.commitIndex
		startOffset := from - rf.lastIncludedIndex - 1
		endOffset := to - rf.lastIncludedIndex
		entries := append([]LogEntry(nil), rf.log[startOffset:endOffset]...)
		rf.mu.Unlock()

		for _, entry := range entries {
			msg := ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: entry.Index,
			}
			if !rf.sendApply(msg) {
				return
			}
		}

		rf.mu.Lock()
		if rf.lastApplied < to {
			rf.lastApplied = to
		}
		rf.applyCond.Broadcast()
		rf.mu.Unlock()
	}
}

func (rf *Raft) sendApply(msg ApplyMsg) bool {
	select {
	case rf.applyCh <- msg:
		return true
	case <-rf.done:
		return false
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
