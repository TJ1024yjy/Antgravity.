package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"reflect"
	"sync"
	"sync/atomic"
	"time"
)

// ---------------------------------------------------------------------------
// RPC argument / reply types (standard Raft naming for compatibility)
// ---------------------------------------------------------------------------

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

type raftPersistent struct {
	CurrentTerm       int
	VotedFor          int
	Logs              []LogEntry
	LastIncludedIndex int
	LastIncludedTerm  int
}

const (
	follower = iota
	candidate
	leader
)

const (
	heartbeatInterval  = 80 * time.Millisecond
	minElectionTimeout = 280 * time.Millisecond
	maxElectionTimeout = 480 * time.Millisecond
	tickInterval       = 10 * time.Millisecond
)

func registerCommand(cmd any) {
	if cmd == nil {
		return
	}
	defer func() { _ = recover() }()
	t := reflect.TypeOf(cmd)
	gob.Register(reflect.New(t).Elem().Interface())
}

// Raft implements the Raft consensus algorithm with log compaction snapshots.
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	applyCh   chan ApplyMsg
	killCh    chan struct{}
	killOnce  sync.Once

	applyCond *sync.Cond

	// persistent state
	currentTerm       int
	votedFor          int
	logs              []LogEntry // index = lastIncludedIndex + 1 + slicePos
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte

	// volatile state
	role          int
	commitIndex   int
	lastApplied   int
	nextIndex     []int
	matchIndex    []int
	votesReceived int

	electionDeadline time.Time
	lastHeartbeat    time.Time
	pendingSnapshot  *ApplyMsg
}

func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:     peers,
		persister: persister,
		me:        me,
		applyCh:   applyCh,
		killCh:    make(chan struct{}),
		votedFor:  -1,
		role:      follower,
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.restore()
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	for i := range peers {
		rf.nextIndex[i] = rf.lastLogIndex() + 1
	}
	rf.resetElectionDeadline()
	rf.lastHeartbeat = time.Now()
	go rf.tickerLoop()
	go rf.applyLoop()
	return rf
}

func (rf *Raft) killed() bool {
	return rf.dead.Load() == 1
}

func (rf *Raft) Killed() bool {
	return rf.killed()
}

func (rf *Raft) Kill() {
	rf.dead.Store(1)
	rf.killOnce.Do(func() { close(rf.killCh) })
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, !rf.killed() && rf.role == leader
}

// SnapshotIndex returns the last log index covered by the local snapshot.
func (rf *Raft) SnapshotIndex() int {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.lastIncludedIndex
}

// ---------------------------------------------------------------------------
// Persistence & log index helpers
// ---------------------------------------------------------------------------

func (rf *Raft) saveState() {
	var buf bytes.Buffer
	state := raftPersistent{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		Logs:              rf.logs,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
	}
	if err := gob.NewEncoder(&buf).Encode(state); err != nil {
		panic(err)
	}
	snap := rf.snapshot
	if snap == nil {
		snap = rf.persister.ReadSnapshot()
	}
	rf.persister.Save(buf.Bytes(), snap)
}

func (rf *Raft) restore() {
	data := rf.persister.ReadRaftState()
	if len(data) == 0 {
		return
	}
	var state raftPersistent
	if err := gob.NewDecoder(bytes.NewReader(data)).Decode(&state); err != nil {
		panic(err)
	}
	rf.currentTerm = state.CurrentTerm
	rf.votedFor = state.VotedFor
	rf.logs = state.Logs
	rf.lastIncludedIndex = state.LastIncludedIndex
	rf.lastIncludedTerm = state.LastIncludedTerm
	rf.snapshot = rf.persister.ReadSnapshot()
}

func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.logs)
}

func (rf *Raft) lastLogTerm() int {
	if len(rf.logs) == 0 {
		return rf.lastIncludedTerm
	}
	return rf.logs[len(rf.logs)-1].Term
}

func (rf *Raft) termAt(index int) int {
	if index == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	if index < rf.lastIncludedIndex || index > rf.lastLogIndex() {
		return -1
	}
	return rf.logs[index-rf.lastIncludedIndex-1].Term
}

func (rf *Raft) entryAt(index int) LogEntry {
	return rf.logs[index-rf.lastIncludedIndex-1]
}

func (rf *Raft) sliceFrom(index int) []LogEntry {
	if index > rf.lastLogIndex() {
		return nil
	}
	start := index - rf.lastIncludedIndex - 1
	out := make([]LogEntry, len(rf.logs)-start)
	copy(out, rf.logs[start:])
	return out
}

func (rf *Raft) truncateFrom(index int) {
	if index <= rf.lastIncludedIndex {
		rf.logs = nil
		return
	}
	start := index - rf.lastIncludedIndex - 1
	if start >= len(rf.logs) {
		return
	}
	rf.logs = append([]LogEntry(nil), rf.logs[:start]...)
}

func (rf *Raft) resetElectionDeadline() {
	ms := rand.Int63n(int64(maxElectionTimeout - minElectionTimeout))
	rf.electionDeadline = time.Now().Add(minElectionTimeout + time.Duration(ms))
}

func (rf *Raft) becomeFollower(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.saveState()
	}
	rf.role = follower
	rf.resetElectionDeadline()
}

func (rf *Raft) majority() int {
	return len(rf.peers)/2 + 1
}

// ---------------------------------------------------------------------------
// Background loops
// ---------------------------------------------------------------------------

func (rf *Raft) tickerLoop() {
	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-rf.killCh:
			return
		case <-ticker.C:
			rf.mu.Lock()
			if rf.killed() {
				rf.mu.Unlock()
				return
			}
			now := time.Now()
			if rf.role == leader {
				if now.Sub(rf.lastHeartbeat) >= heartbeatInterval {
					rf.lastHeartbeat = now
					term := rf.currentTerm
					rf.mu.Unlock()
					rf.broadcastAppend(term)
					continue
				}
			} else if now.After(rf.electionDeadline) {
				rf.startElection()
			}
			rf.mu.Unlock()
		}
	}
}

func (rf *Raft) applyLoop() {
	for {
		rf.mu.Lock()
		for !rf.killed() && rf.commitIndex <= rf.lastApplied && rf.pendingSnapshot == nil {
			rf.applyCond.Wait()
		}
		if rf.killed() {
			rf.mu.Unlock()
			return
		}
		if rf.pendingSnapshot != nil {
			msg := *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			if msg.SnapshotIndex > rf.lastApplied {
				rf.lastApplied = msg.SnapshotIndex
			}
			rf.mu.Unlock()
			select {
			case rf.applyCh <- msg:
			case <-rf.killCh:
				return
			}
			continue
		}
		idx := rf.lastApplied + 1
		if idx > rf.commitIndex {
			rf.mu.Unlock()
			continue
		}
		entry := rf.entryAt(idx)
		msg := ApplyMsg{
			CommandValid: true,
			Command:      entry.Command,
			CommandIndex: idx,
		}
		rf.lastApplied = idx
		rf.mu.Unlock()
		select {
		case rf.applyCh <- msg:
		case <-rf.killCh:
			return
		}
	}
}

// ---------------------------------------------------------------------------
// Client API
// ---------------------------------------------------------------------------

func (rf *Raft) Start(command any) (int, int, bool) {
	registerCommand(command)
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.role != leader || rf.killed() {
		return -1, rf.currentTerm, false
	}
	idx := rf.lastLogIndex() + 1
	rf.logs = append(rf.logs, LogEntry{Term: rf.currentTerm, Command: command})
	rf.saveState()
	rf.matchIndex[rf.me] = idx
	rf.nextIndex[rf.me] = idx + 1
	term := rf.currentTerm
	go rf.broadcastAppend(term)
	return idx, term, true
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastIncludedIndex || index > rf.lastLogIndex() || index > rf.commitIndex {
		return
	}
	offset := index - rf.lastIncludedIndex - 1
	rf.lastIncludedTerm = rf.termAt(index)
	rf.lastIncludedIndex = index
	rf.logs = append([]LogEntry(nil), rf.logs[offset:]...)
	rf.snapshot = append([]byte(nil), snapshot...)
	rf.saveState()
}

// ---------------------------------------------------------------------------
// Elections
// ---------------------------------------------------------------------------

func (rf *Raft) startElection() {
	rf.role = candidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.votesReceived = 1
	rf.resetElectionDeadline()
	rf.saveState()
	args := RequestVoteArgs{
		Term:         rf.currentTerm,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndex(),
		LastLogTerm:  rf.lastLogTerm(),
	}
	term := rf.currentTerm
	n := len(rf.peers)
	rf.mu.Unlock()
	for i := 0; i < n; i++ {
		if i == rf.me {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			if !rf.peers[peer].Call("Raft.RequestVote", &args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.killed() || rf.currentTerm != term || rf.role != candidate {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				return
			}
			if reply.Term == rf.currentTerm && reply.VoteGranted {
				rf.votesReceived++
				if rf.votesReceived >= rf.majority() {
					rf.role = leader
					rf.lastHeartbeat = time.Now()
					for j := range rf.peers {
						rf.nextIndex[j] = rf.lastLogIndex() + 1
						rf.matchIndex[j] = 0
					}
					// Commit a no-op entry in the new term so that all previously
					// replicated entries from older terms become committed safely
					// (Raft §5.4.2 / Figure 8), including after crash restart.
					noopIdx := rf.lastLogIndex() + 1
					rf.logs = append(rf.logs, LogEntry{Term: rf.currentTerm, Command: nil})
					rf.saveState()
					rf.matchIndex[rf.me] = noopIdx
					rf.nextIndex[rf.me] = noopIdx + 1
					go rf.broadcastAppend(rf.currentTerm)
				}
			}
		}(i)
	}
	rf.mu.Lock()
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	}
	reply.Term = rf.currentTerm
	upToDate := args.LastLogTerm > rf.lastLogTerm() ||
		(args.LastLogTerm == rf.lastLogTerm() && args.LastLogIndex >= rf.lastLogIndex())
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		rf.resetElectionDeadline()
		rf.saveState()
		reply.VoteGranted = true
	}
}

// ---------------------------------------------------------------------------
// Log replication
// ---------------------------------------------------------------------------

func (rf *Raft) broadcastAppend(term int) {
	rf.mu.Lock()
	if rf.killed() || rf.currentTerm != term || rf.role != leader {
		rf.mu.Unlock()
		return
	}
	n := len(rf.peers)
	rf.mu.Unlock()
	for i := 0; i < n; i++ {
		if i == rf.me {
			continue
		}
		go rf.replicatePeer(i, term)
	}
}

func (rf *Raft) replicatePeer(peer int, term int) {
	for {
		rf.mu.Lock()
		if rf.killed() || rf.currentTerm != term || rf.role != leader {
			rf.mu.Unlock()
			return
		}
		next := rf.nextIndex[peer]
		if next <= rf.lastIncludedIndex {
			args := InstallSnapshotArgs{
				Term:              term,
				LeaderId:          rf.me,
				LastIncludedIndex: rf.lastIncludedIndex,
				LastIncludedTerm:  rf.lastIncludedTerm,
				Data:              append([]byte(nil), rf.snapshot...),
			}
			rf.mu.Unlock()
			var reply InstallSnapshotReply
			if !rf.peers[peer].Call("Raft.InstallSnapshot", &args, &reply) {
				return
			}
			rf.mu.Lock()
			if rf.killed() || rf.currentTerm != term || rf.role != leader {
				rf.mu.Unlock()
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollower(reply.Term)
				rf.mu.Unlock()
				return
			}
			if args.LastIncludedIndex > rf.matchIndex[peer] {
				rf.matchIndex[peer] = args.LastIncludedIndex
			}
			if args.LastIncludedIndex+1 > rf.nextIndex[peer] {
				rf.nextIndex[peer] = args.LastIncludedIndex + 1
			}
			rf.advanceCommitIndex()
			rf.mu.Unlock()
			continue
		}

		prevLogIndex := next - 1
		prevLogTerm := rf.termAt(prevLogIndex)
		if prevLogTerm == -1 {
			prevLogIndex = rf.lastLogIndex()
			prevLogTerm = rf.lastLogTerm()
			rf.nextIndex[peer] = prevLogIndex + 1
		}
		args := AppendEntriesArgs{
			Term:         term,
			LeaderId:     rf.me,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      rf.sliceFrom(prevLogIndex + 1),
			LeaderCommit: rf.commitIndex,
		}
		rf.mu.Unlock()

		var reply AppendEntriesReply
		if !rf.peers[peer].Call("Raft.AppendEntries", &args, &reply) {
			return
		}
		rf.mu.Lock()
		if rf.killed() || rf.currentTerm != term || rf.role != leader {
			rf.mu.Unlock()
			return
		}
		if reply.Term > rf.currentTerm {
			rf.becomeFollower(reply.Term)
			rf.mu.Unlock()
			return
		}
		if reply.Success {
			match := args.PrevLogIndex + len(args.Entries)
			if match > rf.matchIndex[peer] {
				rf.matchIndex[peer] = match
			}
			if match+1 > rf.nextIndex[peer] {
				rf.nextIndex[peer] = match + 1
			}
			rf.advanceCommitIndex()
			hasMore := rf.lastLogIndex() > rf.matchIndex[peer]
			rf.mu.Unlock()
			if hasMore {
				continue
			}
			return
		}
		// Conflict acceleration (ConflictTerm / ConflictIndex).
		if reply.ConflictTerm != -1 {
			found := -1
			for i := rf.lastLogIndex(); i > rf.lastIncludedIndex; i-- {
				if rf.termAt(i) == reply.ConflictTerm {
					found = i
					break
				}
			}
			if found != -1 {
				rf.nextIndex[peer] = found + 1
			} else {
				rf.nextIndex[peer] = reply.ConflictIndex
			}
		} else {
			rf.nextIndex[peer] = reply.ConflictIndex
		}
		if rf.nextIndex[peer] <= rf.lastIncludedIndex {
			rf.nextIndex[peer] = rf.lastIncludedIndex + 1
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) advanceCommitIndex() {
	// Figure 8 rule: only commit entries from the current term by replica count;
	// preceding terms are then committed implicitly.
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		if rf.termAt(n) != rf.currentTerm {
			continue
		}
		count := 0
		for i := range rf.peers {
			if rf.matchIndex[i] >= n {
				count++
			}
		}
		if count >= rf.majority() {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			return
		}
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		reply.ConflictIndex = rf.lastLogIndex() + 1
		reply.ConflictTerm = -1
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	} else {
		rf.role = follower
		rf.resetElectionDeadline()
	}
	reply.Term = rf.currentTerm

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.Success = false
		reply.ConflictTerm = -1
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		return
	}
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.Success = false
		reply.ConflictTerm = -1
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return
	}
	prevTerm := rf.termAt(args.PrevLogIndex)
	if prevTerm != args.PrevLogTerm {
		reply.Success = false
		reply.ConflictTerm = prevTerm
		idx := args.PrevLogIndex
		for idx > rf.lastIncludedIndex && rf.termAt(idx-1) == prevTerm {
			idx--
		}
		reply.ConflictIndex = idx
		return
	}

	changed := false
	for i, entry := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx <= rf.lastLogIndex() {
			if rf.termAt(idx) == entry.Term {
				continue
			}
			rf.truncateFrom(idx)
		}
		rf.logs = append(rf.logs, entry)
		changed = true
	}
	if changed {
		rf.saveState()
	}
	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = args.LeaderCommit
		if rf.commitIndex > rf.lastLogIndex() {
			rf.commitIndex = rf.lastLogIndex()
		}
		rf.applyCond.Broadcast()
	}
	reply.Success = true
}

// ---------------------------------------------------------------------------
// Snapshot installation
// ---------------------------------------------------------------------------

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if args.Term < rf.currentTerm {
		reply.Term = rf.currentTerm
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollower(args.Term)
	} else {
		rf.role = follower
		rf.resetElectionDeadline()
	}
	reply.Term = rf.currentTerm
	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		return
	}

	if args.LastIncludedIndex <= rf.lastLogIndex() &&
		rf.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		rf.logs = append([]LogEntry(nil),
			rf.logs[args.LastIncludedIndex-rf.lastIncludedIndex:]...)
	} else {
		rf.logs = nil
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = append([]byte(nil), args.Data...)
	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	if args.LastIncludedIndex > rf.lastApplied {
		rf.pendingSnapshot = &ApplyMsg{
			SnapshotValid: true,
			Snapshot:      append([]byte(nil), args.Data...),
			SnapshotTerm:  args.LastIncludedTerm,
			SnapshotIndex: args.LastIncludedIndex,
		}
	}
	rf.saveState()
	rf.applyCond.Broadcast()
}
