package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// LogEntry is one persisted log record.
type LogEntry struct {
	Term    int
	Command any
}

// AppendEntriesArgs / Reply implement the AppendEntries RPC.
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
	ConflictIndex int
	ConflictTerm  int
}

// RequestVoteArgs / Reply implement the RequestVote RPC.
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

// InstallSnapshotArgs / Reply implement the InstallSnapshot RPC (§7).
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

const (
	roleFollower  = 0
	roleCandidate = 1
	roleLeader    = 2

	heartbeatInterval = 80 * time.Millisecond
	electionMin       = 300 * time.Millisecond
	electionSpread    = 300 * time.Millisecond
	maxBatchEntries   = 256
)

// Raft implements the consensus algorithm from the extended Raft paper,
// including conflict-accelerated log backtracking, Figure 8 commit safety,
// persistence and log compaction via snapshots.
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	applyCh   chan ApplyMsg

	currentTerm int
	votedFor    int
	log         []LogEntry // log[0] is a sentinel: Term = lastIncludedTerm
	snapIndex   int        // lastIncludedIndex
	role        int

	commitIndex int
	lastApplied int

	nextIndex  []int
	matchIndex []int

	lastHeartbeat   time.Time
	electionTimeout time.Duration

	pendingSnapshot *ApplyMsg // installed snapshot awaiting delivery to applyCh
}

func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:     peers,
		persister: persister,
		me:        me,
		applyCh:   applyCh,
		votedFor:  -1,
		log:       []LogEntry{{Term: 0}},
		role:      roleFollower,
	}
	rf.readPersist(persister.ReadRaftState(), persister.ReadSnapshot())
	rf.lastHeartbeat = time.Now()
	rf.electionTimeout = rf.randomTimeout()
	go rf.ticker()
	go rf.applier()
	return rf
}

func (rf *Raft) randomTimeout() time.Duration {
	return electionMin + time.Duration(rand.Int63n(int64(electionSpread)))
}

// ---- log helpers (caller holds rf.mu) ----

func (rf *Raft) lastIncludedIndex() int { return rf.snapIndex }
func (rf *Raft) lastIncludedTerm() int  { return rf.log[0].Term }

func (rf *Raft) lastIndex() int { return rf.snapIndex + len(rf.log) - 1 }
func (rf *Raft) lastTerm() int  { return rf.log[len(rf.log)-1].Term }

func (rf *Raft) sliceIndex(realIndex int) int { return realIndex - rf.lastIncludedIndex() }

func (rf *Raft) logTerm(realIndex int) int {
	if realIndex == rf.lastIncludedIndex() {
		return rf.lastIncludedTerm()
	}
	si := rf.sliceIndex(realIndex)
	if si < 0 || si >= len(rf.log) {
		return -1
	}
	return rf.log[si].Term
}

func (rf *Raft) hasEntry(realIndex int) bool {
	return realIndex > rf.lastIncludedIndex() && realIndex <= rf.lastIndex()
}

// ---- persistence ----

type persistState struct {
	CurrentTerm       int
	VotedFor          int
	Log               []LogEntry
	LastIncludedIndex int
	LastIncludedTerm  int
}

func (rf *Raft) persist() {
	st := persistState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		Log:               rf.log,
		LastIncludedIndex: rf.lastIncludedIndex(),
		LastIncludedTerm:  rf.lastIncludedTerm(),
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(st); err != nil {
		panic(err)
	}
	rf.persister.Save(buf.Bytes(), rf.persister.ReadSnapshot())
}

func (rf *Raft) readPersist(raftstate, snapshot []byte) {
	if len(raftstate) == 0 {
		return
	}
	var st persistState
	if err := gob.NewDecoder(bytes.NewBuffer(raftstate)).Decode(&st); err != nil {
		return
	}
	rf.currentTerm = st.CurrentTerm
	rf.votedFor = st.VotedFor
	rf.log = st.Log
	if len(rf.log) == 0 {
		rf.log = []LogEntry{{Term: st.LastIncludedTerm}}
	}
	rf.log[0] = LogEntry{Term: st.LastIncludedTerm}
	rf.snapIndex = st.LastIncludedIndex
	rf.commitIndex = st.LastIncludedIndex
	rf.lastApplied = st.LastIncludedIndex
	_ = snapshot
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.role == roleLeader
}

// ---- election ----

func (rf *Raft) ticker() {
	for !rf.Killed() {
		rf.mu.Lock()
		role := rf.role
		elapsed := time.Since(rf.lastHeartbeat)
		timeout := rf.electionTimeout
		isLeader := role == roleLeader
		lastBeat := rf.lastHeartbeat
		rf.mu.Unlock()

		if isLeader {
			if time.Since(lastBeat) >= heartbeatInterval {
				rf.mu.Lock()
				if rf.role == roleLeader {
					rf.lastHeartbeat = time.Now()
					rf.broadcastAppendEntries()
				}
				rf.mu.Unlock()
			}
		} else if elapsed >= timeout {
			rf.startElection()
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func (rf *Raft) resetElectionTimer() {
	rf.lastHeartbeat = time.Now()
	rf.electionTimeout = rf.randomTimeout()
}

func (rf *Raft) becomeFollower(term int) {
	rf.role = roleFollower
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
	}
}

func (rf *Raft) startElection() {
	rf.mu.Lock()
	if rf.role == roleLeader {
		rf.mu.Unlock()
		return
	}
	rf.role = roleCandidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimer()
	rf.persist()
	term := rf.currentTerm
	lastIdx := rf.lastIndex()
	lastTerm := rf.lastTerm()
	rf.mu.Unlock()

	votes := 1
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(server int) {
			args := RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			var reply RequestVoteReply
			if !rf.peers[server].Call("Raft.RequestVote", args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.Killed() || rf.role != roleCandidate || rf.currentTerm != term {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				rf.persist()
				return
			}
			if reply.VoteGranted {
				votes++
				if votes > len(rf.peers)/2 && rf.role == roleCandidate {
					rf.becomeLeader()
				}
			}
		}(i)
	}
}

func (rf *Raft) becomeLeader() {
	rf.role = roleLeader
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for i := range rf.peers {
		rf.nextIndex[i] = rf.lastIndex() + 1
		rf.matchIndex[i] = 0
	}
	rf.lastHeartbeat = time.Now()
	rf.broadcastAppendEntries()
}

// RequestVote RPC handler.
func (rf *Raft) RequestVote(args RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() {
		reply.Term = rf.currentTerm
		reply.VoteGranted = false
		return
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		rf.persist()
	}
	upToDate := args.LastLogTerm > rf.lastTerm() ||
		(args.LastLogTerm == rf.lastTerm() && args.LastLogIndex >= rf.lastIndex())
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		rf.persist()
		rf.resetElectionTimer()
		reply.VoteGranted = true
	}
	reply.Term = rf.currentTerm
}

// ---- replication ----

func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() || rf.role != roleLeader {
		return -1, rf.currentTerm, false
	}
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	idx := rf.lastIndex()
	rf.persist()
	rf.broadcastAppendEntries()
	return idx, rf.currentTerm, true
}

func (rf *Raft) broadcastAppendEntries() {
	for i := range rf.peers {
		if i != rf.me {
			rf.sendAppendEntries(i)
		}
	}
}

func (rf *Raft) sendAppendEntries(server int) {
	if rf.nextIndex[server] <= rf.lastIncludedIndex() {
		rf.sendInstallSnapshot(server)
		return
	}
	prevIdx := rf.nextIndex[server] - 1
	prevTerm := rf.logTerm(prevIdx)
	entries := make([]LogEntry, 0)
	start := rf.sliceIndex(rf.nextIndex[server])
	if start < 1 {
		start = 1
	}
	for i := start; i < len(rf.log) && i < start+maxBatchEntries; i++ {
		entries = append(entries, rf.log[i])
	}
	args := AppendEntriesArgs{
		Term:         rf.currentTerm,
		LeaderId:     rf.me,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	go func(server int, args AppendEntriesArgs) {
		var reply AppendEntriesReply
		if !rf.peers[server].Call("Raft.AppendEntries", args, &reply) {
			return
		}
		rf.mu.Lock()
		defer rf.mu.Unlock()
		if rf.Killed() || rf.role != roleLeader || rf.currentTerm != args.Term {
			return
		}
		if reply.Term > rf.currentTerm {
			rf.becomeFollower(reply.Term)
			rf.persist()
			return
		}
		if reply.Success {
			newMatch := args.PrevLogIndex + len(args.Entries)
			if newMatch > rf.matchIndex[server] {
				rf.matchIndex[server] = newMatch
			}
			rf.nextIndex[server] = rf.matchIndex[server] + 1
			rf.advanceCommitIndex()
		} else if reply.ConflictTerm == -1 {
			// Follower log shorter than PrevLogIndex: jump straight to its end.
			rf.nextIndex[server] = reply.ConflictIndex
			if rf.nextIndex[server] < 1 {
				rf.nextIndex[server] = 1
			}
		} else {
			// Accelerated backtrack: find leader's last entry of ConflictTerm.
			idx := rf.lastIndex()
			for idx > rf.lastIncludedIndex() && rf.logTerm(idx) > reply.ConflictTerm {
				idx--
			}
			if idx > rf.lastIncludedIndex() && rf.logTerm(idx) == reply.ConflictTerm {
				rf.nextIndex[server] = idx + 1
			} else {
				rf.nextIndex[server] = reply.ConflictIndex
			}
			if rf.nextIndex[server] < 1 {
				rf.nextIndex[server] = 1
			}
		}
	}(server, args)
}

func (rf *Raft) advanceCommitIndex() {
	last := rf.lastIndex()
	for n := last; n > rf.commitIndex; n-- {
		if rf.logTerm(n) != rf.currentTerm {
			continue // Figure 8: only current-term entries count replicas directly
		}
		replicas := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				replicas++
			}
		}
		if replicas > len(rf.peers)/2 {
			rf.commitIndex = n
			return
		}
	}
}

// AppendEntries RPC handler.
func (rf *Raft) AppendEntries(args AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Success = false
	reply.ConflictIndex = -1
	reply.ConflictTerm = -1
	if rf.Killed() {
		reply.Term = rf.currentTerm
		return
	}
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		rf.persist()
	} else if rf.role == roleCandidate {
		rf.role = roleFollower
	}
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	if args.PrevLogIndex < rf.lastIncludedIndex() {
		reply.ConflictIndex = rf.lastIncludedIndex() + 1
		reply.ConflictTerm = -1
		return
	}
	if args.PrevLogIndex > rf.lastIndex() {
		reply.ConflictIndex = rf.lastIndex() + 1
		reply.ConflictTerm = -1
		return
	}
	if rf.logTerm(args.PrevLogIndex) != args.PrevLogTerm {
		conflictTerm := rf.logTerm(args.PrevLogIndex)
		reply.ConflictTerm = conflictTerm
		idx := args.PrevLogIndex
		for idx > rf.lastIncludedIndex() && rf.logTerm(idx-1) == conflictTerm {
			idx--
		}
		reply.ConflictIndex = idx
		return
	}

	// Append / truncate conflicts.
	for i, e := range args.Entries {
		realIdx := args.PrevLogIndex + 1 + i
		if realIdx <= rf.lastIncludedIndex() {
			continue
		}
		si := rf.sliceIndex(realIdx)
		if si < len(rf.log) {
			if rf.log[si].Term == e.Term {
				continue
			}
			if realIdx <= rf.commitIndex {
				// Never truncate committed state (protocol invariant guard).
				return
			}
			rf.log = rf.log[:si]
		}
		rf.log = append(rf.log, args.Entries[i:]...)
		rf.persist()
		break
	}
	if args.LeaderCommit > rf.commitIndex {
		lastNew := args.PrevLogIndex + len(args.Entries)
		newCommit := args.LeaderCommit
		if lastNew < newCommit {
			newCommit = lastNew
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
		}
	}
	reply.Success = true
}

// ---- snapshots ----

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() || index <= rf.lastIncludedIndex() || index > rf.lastIndex() {
		return
	}
	term := rf.logTerm(index)
	si := rf.sliceIndex(index)
	newLog := make([]LogEntry, 1, len(rf.log)-si)
	newLog[0] = LogEntry{Term: term}
	newLog = append(newLog, rf.log[si+1:]...)
	rf.log = newLog
	rf.snapIndex = index
	if rf.commitIndex < index {
		rf.commitIndex = index
	}
	if rf.lastApplied < index {
		rf.lastApplied = index
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(persistState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		Log:               rf.log,
		LastIncludedIndex: index,
		LastIncludedTerm:  term,
	}); err != nil {
		panic(err)
	}
	rf.persister.Save(buf.Bytes(), snapshot)
}

func (rf *Raft) sendInstallSnapshot(server int) {
	args := InstallSnapshotArgs{
		Term:              rf.currentTerm,
		LeaderId:          rf.me,
		LastIncludedIndex: rf.lastIncludedIndex(),
		LastIncludedTerm:  rf.lastIncludedTerm(),
		Data:              rf.persister.ReadSnapshot(),
	}
	go func(server int, args InstallSnapshotArgs) {
		var reply InstallSnapshotReply
		if !rf.peers[server].Call("Raft.InstallSnapshot", args, &reply) {
			return
		}
		rf.mu.Lock()
		defer rf.mu.Unlock()
		if rf.Killed() || rf.role != roleLeader || rf.currentTerm != args.Term {
			return
		}
		if reply.Term > rf.currentTerm {
			rf.becomeFollower(reply.Term)
			rf.persist()
			return
		}
		if rf.matchIndex[server] < args.LastIncludedIndex {
			rf.matchIndex[server] = args.LastIncludedIndex
		}
		if rf.nextIndex[server] < args.LastIncludedIndex+1 {
			rf.nextIndex[server] = args.LastIncludedIndex + 1
		}
	}(server, args)
}

// InstallSnapshot RPC handler.
func (rf *Raft) InstallSnapshot(args InstallSnapshotArgs, reply *InstallSnapshotReply) {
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
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
		rf.persist()
	}
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm
	if args.LastIncludedIndex <= rf.lastIncludedIndex() {
		return
	}
	// Discard covered log; keep nothing beyond (leader re-replicates suffix).
	rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	rf.snapIndex = args.LastIncludedIndex
	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	if rf.lastApplied < args.LastIncludedIndex {
		rf.lastApplied = args.LastIncludedIndex
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(persistState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		Log:               rf.log,
		LastIncludedIndex: args.LastIncludedIndex,
		LastIncludedTerm:  args.LastIncludedTerm,
	}); err != nil {
		panic(err)
	}
	rf.persister.Save(buf.Bytes(), args.Data)
	msg := ApplyMsg{
		SnapshotValid: true,
		Snapshot:      args.Data,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.pendingSnapshot = &msg
}

// ---- applier ----

func (rf *Raft) applier() {
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.pendingSnapshot != nil {
			msg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			rf.mu.Unlock()
			rf.applyCh <- msg
			continue
		}
		if rf.commitIndex > rf.lastApplied {
			idx := rf.lastApplied + 1
			if idx <= rf.lastIncludedIndex() {
				rf.lastApplied = rf.lastIncludedIndex()
				rf.mu.Unlock()
				continue
			}
			si := rf.sliceIndex(idx)
			if si >= 1 && si < len(rf.log) {
				entry := rf.log[si]
				rf.mu.Unlock()
				rf.applyCh <- ApplyMsg{
					CommandValid: true,
					Command:      entry.Command,
					CommandIndex: idx,
				}
				rf.mu.Lock()
				if rf.lastApplied < idx {
					rf.lastApplied = idx
				}
				rf.mu.Unlock()
				continue
			}
		}
		rf.mu.Unlock()
		time.Sleep(2 * time.Millisecond)
	}
}

func (rf *Raft) Kill() {
	rf.dead.Store(1)
}

func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}