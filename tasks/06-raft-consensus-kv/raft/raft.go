package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type raftRole int

const (
	roleFollower raftRole = iota
	roleCandidate
	roleLeader
)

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

type persistState struct {
	CurrentTerm       int
	VotedFor          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Log               []LogEntry // log[0] is sentinel for LastIncludedIndex/Term
}

// Raft is an implementation of the Raft consensus protocol (Extended Version)
// with fast log-conflict backoff, persistence, Figure-8 commit safety and
// log compaction / InstallSnapshot.
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	applyCh   chan ApplyMsg

	state       raftRole
	currentTerm int
	votedFor    int
	log         []LogEntry // log[0] is sentinel {Term: lastIncludedTerm}
	snapshot    []byte

	lastIncludedIndex int
	lastIncludedTerm  int

	commitIndex int
	lastSentIdx int // highest index sent to applyCh by the applier goroutine

	nextIndex  []int
	matchIndex []int

	votes          int
	lastContact    time.Time
	electionTimout time.Duration

	applyNotify  chan struct{}
	peerTrigger  []chan struct{}
	quitCh       chan struct{}
	quitOnce     sync.Once
	pendingSnap  []byte
	hasPendingSn bool
	pendingTerm  int
	pendingIdx   int
}

func randomElectionTimeout() time.Duration {
	return time.Duration(300+rand.Intn(200)) * time.Millisecond
}

func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:          peers,
		persister:      persister,
		me:             me,
		applyCh:        applyCh,
		state:          roleFollower,
		votedFor:       -1,
		log:            []LogEntry{{Term: 0}},
		lastContact:    time.Now(),
		electionTimout: randomElectionTimeout(),
		applyNotify:    make(chan struct{}, 1),
		peerTrigger:    make([]chan struct{}, len(peers)),
		quitCh:         make(chan struct{}),
	}
	for i := range peers {
		rf.peerTrigger[i] = make(chan struct{}, 1)
	}
	rf.readPersist()

	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))
	for i := range peers {
		rf.nextIndex[i] = rf.lastLogIndex() + 1
	}

	if data := persister.ReadSnapshot(); len(data) > 0 && rf.lastIncludedIndex > 0 {
		rf.pendingSnap = data
		rf.hasPendingSn = true
		rf.pendingTerm = rf.lastIncludedTerm
		rf.pendingIdx = rf.lastIncludedIndex
		rf.lastSentIdx = rf.lastIncludedIndex
		rf.commitIndex = rf.lastIncludedIndex
	}

	go rf.tickerLoop()
	go rf.applierLoop()
	for i := range peers {
		if i != me {
			go rf.peerLoop(i)
		}
	}
	return rf
}

// ---------------------------------------------------------------------------
// Persistence helpers (caller holds rf.mu)
// ---------------------------------------------------------------------------

func (rf *Raft) persist() {
	rf.persistWithSnapshot(rf.snapshot)
}

func (rf *Raft) persistWithSnapshot(snapshot []byte) {
	ps := persistState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Log:               rf.log,
	}
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	_ = enc.Encode(&ps)
	rf.persister.Save(buf.Bytes(), snapshot)
}

func (rf *Raft) readPersist() {
	data := rf.persister.ReadRaftState()
	if len(data) == 0 {
		return
	}
	var ps persistState
	dec := gob.NewDecoder(bytes.NewBuffer(data))
	if err := dec.Decode(&ps); err != nil {
		return
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.lastIncludedIndex = ps.LastIncludedIndex
	rf.lastIncludedTerm = ps.LastIncludedTerm
	if len(ps.Log) > 0 {
		rf.log = ps.Log
	} else {
		rf.log = []LogEntry{{Term: rf.lastIncludedTerm}}
	}
	rf.snapshot = rf.persister.ReadSnapshot()
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastSentIdx = rf.lastIncludedIndex
}

// ---------------------------------------------------------------------------
// Log indexing helpers (caller holds rf.mu)
// ---------------------------------------------------------------------------

func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) lastLogTerm() int {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) termAt(index int) int {
	return rf.log[index-rf.lastIncludedIndex].Term
}

func (rf *Raft) resetTimer() {
	rf.lastContact = time.Now()
	rf.electionTimout = randomElectionTimeout()
}

func (rf *Raft) stepDownLocked(term int) {
	rf.state = roleFollower
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
	}
	rf.resetTimer()
	rf.persist()
}

func (rf *Raft) signalApply() {
	select {
	case rf.applyNotify <- struct{}{}:
	default:
	}
}

func (rf *Raft) signalAllPeers() {
	for i := range rf.peerTrigger {
		select {
		case rf.peerTrigger[i] <- struct{}{}:
		default:
		}
	}
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == roleLeader && !rf.Killed()
}

func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != roleLeader || rf.Killed() {
		return -1, rf.currentTerm, false
	}
	idx := rf.lastLogIndex() + 1
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.matchIndex[rf.me] = idx
	rf.persist()
	rf.signalAllPeers()
	return idx, rf.currentTerm, true
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if index <= rf.lastIncludedIndex || index > rf.lastLogIndex() {
		return
	}
	term := rf.termAt(index)
	newLog := make([]LogEntry, 1, len(rf.log)-(index-rf.lastIncludedIndex))
	newLog[0] = LogEntry{Term: term}
	newLog = append(newLog, rf.log[index-rf.lastIncludedIndex+1:]...)
	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.snapshot = append([]byte(nil), snapshot...)
	if rf.commitIndex < index {
		rf.commitIndex = index
	}
	if rf.lastSentIdx < index {
		rf.lastSentIdx = index
	}
	rf.persistWithSnapshot(rf.snapshot)
}

func (rf *Raft) Kill() {
	if rf.dead.CompareAndSwap(0, 1) {
		rf.quitOnce.Do(func() { close(rf.quitCh) })
		rf.signalApply()
		rf.signalAllPeers()
	}
}

func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}

// ---------------------------------------------------------------------------
// Background loops
// ---------------------------------------------------------------------------

func (rf *Raft) tickerLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-rf.quitCh:
			return
		case <-ticker.C:
			rf.mu.Lock()
			if rf.state != roleLeader && time.Since(rf.lastContact) >= rf.electionTimout {
				rf.startElectionLocked()
			}
			rf.mu.Unlock()
		}
	}
}

func (rf *Raft) startElectionLocked() {
	rf.state = roleCandidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.votes = 1
	rf.resetTimer()
	rf.persist()
	term := rf.currentTerm
	lastLogIdx := rf.lastLogIndex()
	lastLogTm := rf.lastLogTerm()

	if len(rf.peers) == 1 {
		rf.becomeLeaderLocked()
		return
	}

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go rf.sendRequestVote(i, term, lastLogIdx, lastLogTm)
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = roleLeader
	rf.votes = 0
	last := rf.lastLogIndex() + 1
	for i := range rf.peers {
		rf.nextIndex[i] = last
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = rf.lastLogIndex()
	rf.persist()
	rf.resetTimer()
	rf.signalAllPeers()
}

func (rf *Raft) sendRequestVote(peer int, term int, lastLogIdx int, lastLogTm int) {
	args := &RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: lastLogIdx,
		LastLogTerm:  lastLogTm,
	}
	var reply RequestVoteReply
	ok := rf.peers[peer].Call("Raft.RequestVote", args, &reply)
	if !ok {
		return
	}
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.stepDownLocked(reply.Term)
		return
	}
	if rf.state == roleCandidate && rf.currentTerm == term && reply.Term == term && reply.VoteGranted {
		rf.votes++
		if rf.votes*2 > len(rf.peers) && rf.state == roleCandidate {
			rf.becomeLeaderLocked()
		}
	}
}

func (rf *Raft) peerLoop(i int) {
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.state != roleLeader {
			rf.mu.Unlock()
			select {
			case <-rf.quitCh:
				return
			case <-rf.peerTrigger[i]:
			case <-time.After(25 * time.Millisecond):
			}
			continue
		}
		nextIdx := rf.nextIndex[i]
		if nextIdx < 1 {
			nextIdx = 1
			rf.nextIndex[i] = 1
		}

		if nextIdx <= rf.lastIncludedIndex {
			term := rf.currentTerm
			lastIncIdx := rf.lastIncludedIndex
			lastIncTm := rf.lastIncludedTerm
			data := append([]byte(nil), rf.snapshot...)
			rf.mu.Unlock()

			args := &InstallSnapshotArgs{
				Term:              term,
				LeaderId:          rf.me,
				LastIncludedIndex: lastIncIdx,
				LastIncludedTerm:  lastIncTm,
				Data:              data,
			}
			var reply InstallSnapshotReply
			ok := rf.peers[i].Call("Raft.InstallSnapshot", args, &reply)
			rf.mu.Lock()
			if ok && rf.state == roleLeader && rf.currentTerm == term && !rf.Killed() {
				if reply.Term > rf.currentTerm {
					rf.stepDownLocked(reply.Term)
				} else {
					if lastIncIdx > rf.matchIndex[i] {
						rf.matchIndex[i] = lastIncIdx
					}
					if rf.nextIndex[i] < lastIncIdx+1 {
						rf.nextIndex[i] = lastIncIdx + 1
					}
					if rf.commitIndex < lastIncIdx {
						rf.commitIndex = lastIncIdx
						rf.signalApply()
					}
				}
			}
			rf.mu.Unlock()
			select {
			case <-rf.quitCh:
				return
			case <-rf.peerTrigger[i]:
			case <-time.After(30 * time.Millisecond):
			}
			continue
		}

		prevLogIndex := nextIdx - 1
		prevLogTerm := rf.termAt(prevLogIndex)
		entries := make([]LogEntry, len(rf.log[nextIdx-rf.lastIncludedIndex:]))
		copy(entries, rf.log[nextIdx-rf.lastIncludedIndex:])
		term := rf.currentTerm
		leaderCommit := rf.commitIndex
		rf.mu.Unlock()

		args := &AppendEntriesArgs{
			Term:         term,
			LeaderId:     rf.me,
			PrevLogIndex: prevLogIndex,
			PrevLogTerm:  prevLogTerm,
			Entries:      entries,
			LeaderCommit: leaderCommit,
		}
		var reply AppendEntriesReply
		ok := rf.peers[i].Call("Raft.AppendEntries", args, &reply)

		followUp := false
		rf.mu.Lock()
		if ok && rf.state == roleLeader && rf.currentTerm == term && !rf.Killed() {
			if reply.Term > rf.currentTerm {
				rf.stepDownLocked(reply.Term)
			} else if reply.Success {
				newMatch := args.PrevLogIndex + len(args.Entries)
				if newMatch > rf.matchIndex[i] {
					rf.matchIndex[i] = newMatch
				}
				if rf.nextIndex[i] < rf.matchIndex[i]+1 {
					rf.nextIndex[i] = rf.matchIndex[i] + 1
				}
				rf.advanceCommitIndexLocked()
				if rf.nextIndex[i] < rf.lastLogIndex()+1 {
					followUp = true // more entries pending; send again immediately
				}
			} else {
				if args.PrevLogIndex+len(args.Entries) >= rf.matchIndex[i] {
					newNext := rf.computeNextIndexFromConflictLocked(i, &reply)
					if newNext < rf.matchIndex[i]+1 {
						newNext = rf.matchIndex[i] + 1
					}
					if newNext < 1 {
						newNext = 1
					}
					if newNext != rf.nextIndex[i] {
						rf.nextIndex[i] = newNext
						followUp = true
					}
				}
			}
		}
		rf.mu.Unlock()

		if followUp {
			continue
		}
		select {
		case <-rf.quitCh:
			return
		case <-rf.peerTrigger[i]:
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (rf *Raft) computeNextIndexFromConflictLocked(i int, reply *AppendEntriesReply) int {
	if reply.ConflictTerm == -1 {
		return reply.ConflictIndex
	}
	last := rf.lastLogIndex()
	for idx := last; idx >= rf.lastIncludedIndex+1; idx-- {
		if rf.termAt(idx) == reply.ConflictTerm {
			return idx + 1
		}
	}
	if rf.lastIncludedIndex > 0 && rf.lastIncludedTerm == reply.ConflictTerm {
		return rf.lastIncludedIndex + 1
	}
	return reply.ConflictIndex
}

func (rf *Raft) advanceCommitIndexLocked() {
	// Figure 8: only advance commitIndex using entries from the leader's CURRENT term.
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
		if count*2 > len(rf.peers) {
			rf.commitIndex = n
			rf.signalApply()
			break
		}
	}
}

// ---------------------------------------------------------------------------
// RPC handlers
// ---------------------------------------------------------------------------

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	if args.Term < rf.currentTerm {
		return
	}
	termChanged := false
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
		rf.state = roleFollower
		termChanged = true
	}
	reply.Term = rf.currentTerm
	lastTerm := rf.lastLogTerm()
	upToDate := args.LastLogTerm > lastTerm || (args.LastLogTerm == lastTerm && args.LastLogIndex >= rf.lastLogIndex())
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.resetTimer()
		rf.persist()
	} else if termChanged {
		rf.persist()
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictTerm = -1
	reply.ConflictIndex = 0

	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	if rf.state != roleFollower {
		rf.state = roleFollower
	}
	reply.Term = rf.currentTerm
	rf.resetTimer()
	rf.persist()

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.ConflictTerm = -1
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		return
	}
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictTerm = -1
		reply.ConflictIndex = rf.lastLogIndex() + 1
		return
	}
	if rf.termAt(args.PrevLogIndex) != args.PrevLogTerm {
		ct := rf.termAt(args.PrevLogIndex)
		reply.ConflictTerm = ct
		first := args.PrevLogIndex
		for first > rf.lastIncludedIndex+1 && rf.termAt(first-1) == ct {
			first--
		}
		reply.ConflictIndex = first
		return
	}

	changed := false
	for i := 0; i < len(args.Entries); i++ {
		idx := args.PrevLogIndex + 1 + i
		if idx <= rf.lastIncludedIndex {
			continue
		}
		if idx <= rf.lastLogIndex() {
			if rf.termAt(idx) != args.Entries[i].Term {
				rf.log = rf.log[:idx-rf.lastIncludedIndex]
				rf.log = append(rf.log, args.Entries[i:]...)
				changed = true
				break
			}
		} else {
			rf.log = append(rf.log, args.Entries[i:]...)
			changed = true
			break
		}
	}
	if changed {
		rf.persist()
	}

	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if newCommit > rf.lastLogIndex() {
			newCommit = rf.lastLogIndex()
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.signalApply()
		}
	}
	reply.Success = true
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.currentTerm = args.Term
		rf.votedFor = -1
	}
	if rf.state != roleFollower {
		rf.state = roleFollower
	}
	reply.Term = rf.currentTerm
	rf.resetTimer()
	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		rf.persist()
		return
	}

	if args.LastIncludedIndex <= rf.lastLogIndex() && rf.termAt(args.LastIncludedIndex) == args.LastIncludedTerm {
		rf.log = append([]LogEntry(nil), rf.log[args.LastIncludedIndex-rf.lastIncludedIndex:]...)
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	if rf.commitIndex < rf.lastIncludedIndex {
		rf.commitIndex = rf.lastIncludedIndex
	}
	rf.snapshot = append([]byte(nil), args.Data...)

	rf.pendingSnap = append([]byte(nil), args.Data...)
	rf.hasPendingSn = true
	rf.pendingTerm = args.LastIncludedTerm
	rf.pendingIdx = args.LastIncludedIndex
	rf.lastSentIdx = args.LastIncludedIndex
	rf.persist()
	rf.signalApply()
}

// ---------------------------------------------------------------------------
// State machine delivery loop
// ---------------------------------------------------------------------------

func (rf *Raft) applierLoop() {
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.hasPendingSn {
			snap := rf.pendingSnap
			sterm, sidx := rf.pendingTerm, rf.pendingIdx
			rf.hasPendingSn = false
			rf.pendingSnap = nil
			rf.mu.Unlock()
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      snap,
				SnapshotTerm:  sterm,
				SnapshotIndex: sidx,
			}
			select {
			case rf.applyCh <- msg:
			case <-rf.quitCh:
				return
			}
			continue
		}
		if rf.commitIndex > rf.lastSentIdx {
			nextIdx := rf.lastSentIdx + 1
			if nextIdx <= rf.lastLogIndex() && nextIdx > rf.lastIncludedIndex {
				entry := rf.log[nextIdx-rf.lastIncludedIndex]
				rf.lastSentIdx = nextIdx
				rf.mu.Unlock()
				msg := ApplyMsg{
					CommandValid: true,
					Command:      entry.Command,
					CommandIndex: nextIdx,
				}
				select {
				case rf.applyCh <- msg:
				case <-rf.quitCh:
					return
				}
				continue
			}
		}
		rf.mu.Unlock()
		select {
		case <-rf.applyNotify:
		case <-rf.quitCh:
			return
		}
	}
}
