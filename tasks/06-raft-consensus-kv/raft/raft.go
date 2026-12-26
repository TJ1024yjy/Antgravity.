package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type peerState int

const (
	stateFollower peerState = iota
	stateCandidate
	stateLeader
)

const (
	heartbeatInterval = 70 * time.Millisecond
	electionMinMs     = 260
	electionRandMs    = 200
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

type persistedRaftState struct {
	CurrentTerm       int
	VotedFor          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Log               []LogEntry
}

// Raft implements the Extended Raft consensus protocol with log compaction snapshots.
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	applyCh   chan ApplyMsg

	stopCh    chan struct{}
	stopOnce  sync.Once
	applyCond *sync.Cond

	// Persistent state
	currentTerm       int
	votedFor          int
	lastIncludedIndex int
	lastIncludedTerm  int
	log               []LogEntry // log[0] is sentinel with Term == lastIncludedTerm

	// Volatile state
	commitIndex     int
	lastApplied     int
	state           peerState
	lastHeartbeat   time.Time
	electionTimeout time.Duration

	// Leader volatile state
	nextIndex  []int
	matchIndex []int

	// Pending snapshot to deliver on applyCh
	hasPendingSnapshot   bool
	pendingSnapshot      []byte
	pendingSnapshotTerm  int
	pendingSnapshotIndex int
}

func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:     peers,
		persister: persister,
		me:        me,
		applyCh:   applyCh,
		stopCh:    make(chan struct{}),
		votedFor:  -1,
		log:       []LogEntry{{Term: 0}},
		state:     stateFollower,
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.readPersist(persister.ReadRaftState())
	rf.commitIndex = max(rf.commitIndex, rf.lastIncludedIndex)
	rf.lastApplied = max(rf.lastApplied, rf.lastIncludedIndex)
	rf.resetElectionTimer()

	go rf.ticker()
	go rf.applier()
	return rf
}

func cloneLog(src []LogEntry) []LogEntry {
	out := make([]LogEntry, len(src))
	copy(out, src)
	return out
}

func cloneSnapBytes(src []byte) []byte {
	out := make([]byte, len(src))
	copy(out, src)
	return out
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

func (rf *Raft) resetElectionTimer() {
	rf.lastHeartbeat = time.Now()
	rf.electionTimeout = time.Duration(electionMinMs+rand.Intn(electionRandMs)) * time.Millisecond
}

func (rf *Raft) encodeStateLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	ps := persistedRaftState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Log:               rf.log,
	}
	if err := enc.Encode(ps); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func (rf *Raft) persist() {
	state := rf.encodeStateLocked()
	rf.persister.Save(state, rf.persister.ReadSnapshot())
}

func (rf *Raft) persistWithSnapshot(snapshot []byte) {
	state := rf.encodeStateLocked()
	rf.persister.Save(state, snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	var ps persistedRaftState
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
		rf.log = []LogEntry{{Term: ps.LastIncludedTerm}}
	}
}

func (rf *Raft) becomeFollowerLocked(term int) {
	changed := false
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		changed = true
	}
	rf.state = stateFollower
	if changed {
		rf.persist()
	}
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == stateLeader && !rf.Killed()
}

func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	if rf.state != stateLeader || rf.Killed() {
		term := rf.currentTerm
		rf.mu.Unlock()
		return -1, term, false
	}
	term := rf.currentTerm
	idx := rf.lastLogIndex() + 1
	rf.log = append(rf.log, LogEntry{Term: term, Command: command})
	rf.persist()
	rf.matchIndex[rf.me] = idx
	rf.nextIndex[rf.me] = idx + 1
	rf.advanceCommitIndexLocked()
	rf.broadcastLocked()
	rf.mu.Unlock()
	return idx, term, true
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() || index <= rf.lastIncludedIndex || index > rf.lastLogIndex() {
		return
	}
	newTerm := rf.logTerm(index)
	suffix := rf.log[index-rf.lastIncludedIndex+1:]
	newLog := make([]LogEntry, 1+len(suffix))
	newLog[0] = LogEntry{Term: newTerm}
	copy(newLog[1:], suffix)

	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = newTerm
	if rf.commitIndex < index {
		rf.commitIndex = index
	}
	if rf.lastApplied < index {
		rf.lastApplied = index
	}
	rf.persistWithSnapshot(cloneSnapBytes(snapshot))
}

func (rf *Raft) Kill() {
	rf.dead.Store(1)
	rf.stopOnce.Do(func() {
		close(rf.stopCh)
	})
	rf.applyCond.Broadcast()
}

func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.VoteGranted = false

	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	reply.Term = rf.currentTerm

	lastIdx := rf.lastLogIndex()
	lastTerm := rf.lastLogTerm()
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		rf.resetElectionTimer()
		rf.persist()
		reply.VoteGranted = true
	}
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	reply.Term = rf.currentTerm
	reply.Success = false
	reply.XTerm = -1
	reply.XIndex = -1
	reply.XLen = rf.lastLogIndex() + 1

	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm || rf.state != stateFollower {
		rf.becomeFollowerLocked(args.Term)
	}
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	var entries []LogEntry
	var prevIdx int

	if args.PrevLogIndex < rf.lastIncludedIndex {
		skip := rf.lastIncludedIndex - args.PrevLogIndex
		if skip > len(args.Entries) {
			// Entire batch is already covered by our snapshot.
			if args.LeaderCommit > rf.commitIndex {
				newCommit := min(args.LeaderCommit, rf.lastLogIndex())
				if newCommit > rf.commitIndex {
					rf.commitIndex = newCommit
					rf.applyCond.Broadcast()
				}
			}
			reply.Success = true
			return
		}
		if args.Entries[skip-1].Term != rf.lastIncludedTerm {
			reply.XLen = rf.lastIncludedIndex + 1
			return
		}
		prevIdx = rf.lastIncludedIndex
		entries = args.Entries[skip:]
	} else {
		if args.PrevLogIndex > rf.lastLogIndex() {
			reply.XLen = rf.lastLogIndex() + 1
			reply.XTerm = -1
			return
		}
		if rf.logTerm(args.PrevLogIndex) != args.PrevLogTerm {
			xTerm := rf.logTerm(args.PrevLogIndex)
			xIdx := args.PrevLogIndex
			for xIdx > rf.lastIncludedIndex && rf.logTerm(xIdx-1) == xTerm {
				xIdx--
			}
			reply.XTerm = xTerm
			reply.XIndex = xIdx
			reply.XLen = rf.lastLogIndex() + 1
			return
		}
		prevIdx = args.PrevLogIndex
		entries = args.Entries
	}

	modified := false
	for i, entry := range entries {
		idx := prevIdx + 1 + i
		if idx > rf.lastLogIndex() {
			rf.log = append(rf.log, entries[i:]...)
			modified = true
			break
		}
		if rf.logTerm(idx) != entry.Term {
			rf.log = append(rf.log[:idx-rf.lastIncludedIndex], entries[i:]...)
			modified = true
			break
		}
	}
	if modified {
		rf.persist()
	}

	if args.LeaderCommit > rf.commitIndex {
		newCommit := min(args.LeaderCommit, rf.lastLogIndex())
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

	reply.Term = rf.currentTerm
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm || rf.state != stateFollower {
		rf.becomeFollowerLocked(args.Term)
	}
	rf.resetElectionTimer()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.lastIncludedIndex || args.LastIncludedIndex <= rf.commitIndex {
		return
	}

	var newLog []LogEntry
	if args.LastIncludedIndex <= rf.lastLogIndex() && rf.logTerm(args.LastIncludedIndex) == args.LastIncludedTerm {
		suffix := cloneLog(rf.log[args.LastIncludedIndex-rf.lastIncludedIndex+1:])
		newLog = append([]LogEntry{{Term: args.LastIncludedTerm}}, suffix...)
	} else {
		newLog = []LogEntry{{Term: args.LastIncludedTerm}}
	}

	rf.log = newLog
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}

	snapCopy := cloneSnapBytes(args.Data)
	rf.hasPendingSnapshot = true
	rf.pendingSnapshot = snapCopy
	rf.pendingSnapshotIndex = args.LastIncludedIndex
	rf.pendingSnapshotTerm = args.LastIncludedTerm

	rf.persistWithSnapshot(snapCopy)
	rf.applyCond.Broadcast()
}

// advanceCommitIndexLocked enforces Figure 8 (§5.4.2): leader only advances
// commitIndex to an entry from rf.currentTerm replicated on a majority.
func (rf *Raft) advanceCommitIndexLocked() {
	if rf.state != stateLeader {
		return
	}
	lastIdx := rf.lastLogIndex()
	majority := len(rf.peers)/2 + 1
	for n := lastIdx; n > rf.commitIndex && n > rf.lastIncludedIndex; n-- {
		if rf.logTerm(n) != rf.currentTerm {
			continue
		}
		count := 0
		for i := range rf.peers {
			if i == rf.me || rf.matchIndex[i] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			break
		}
	}
}

func (rf *Raft) startElectionLocked() {
	rf.state = stateCandidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimer()
	rf.persist()

	term := rf.currentTerm
	lastIdx := rf.lastLogIndex()
	lastTerm := rf.lastLogTerm()
	votes := 1
	needed := len(rf.peers)/2 + 1
	me := rf.me

	if votes >= needed {
		rf.becomeLeaderLocked()
		return
	}

	for i := range rf.peers {
		if i == me {
			continue
		}
		peer := i
		args := &RequestVoteArgs{
			Term:         term,
			CandidateId:  me,
			LastLogIndex: lastIdx,
			LastLogTerm:  lastTerm,
		}
		go func() {
			var reply RequestVoteReply
			if !rf.peers[peer].Call("Raft.RequestVote", args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.Killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.resetElectionTimer()
				return
			}
			if rf.state != stateCandidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes >= needed {
					rf.becomeLeaderLocked()
				}
			}
		}()
	}
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = stateLeader
	lastIdx := rf.lastLogIndex()
	rf.nextIndex = make([]int, len(rf.peers))
	rf.matchIndex = make([]int, len(rf.peers))
	for i := range rf.peers {
		rf.nextIndex[i] = lastIdx + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = lastIdx
	rf.broadcastLocked()
}

func (rf *Raft) broadcastLocked() {
	if rf.state != stateLeader || rf.Killed() {
		return
	}
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		rf.sendToPeerLocked(i)
	}
}

func (rf *Raft) sendToPeerLocked(peer int) {
	term := rf.currentTerm
	me := rf.me
	nextIdx := rf.nextIndex[peer]

	if nextIdx <= rf.lastIncludedIndex {
		args := &InstallSnapshotArgs{
			Term:              term,
			LeaderId:          me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              rf.persister.ReadSnapshot(),
		}
		go func() {
			var reply InstallSnapshotReply
			if !rf.peers[peer].Call("Raft.InstallSnapshot", args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.Killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.resetElectionTimer()
				return
			}
			if rf.state != stateLeader || rf.currentTerm != term {
				return
			}
			if args.LastIncludedIndex > rf.matchIndex[peer] {
				rf.matchIndex[peer] = args.LastIncludedIndex
			}
			if args.LastIncludedIndex+1 > rf.nextIndex[peer] {
				rf.nextIndex[peer] = args.LastIncludedIndex + 1
			}
			rf.advanceCommitIndexLocked()
			if rf.lastLogIndex() >= rf.nextIndex[peer] {
				rf.sendToPeerLocked(peer)
			}
		}()
		return
	}

	prevIdx := nextIdx - 1
	prevTerm := rf.logTerm(prevIdx)
	entries := cloneLog(rf.log[nextIdx-rf.lastIncludedIndex:])
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderId:     me,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}

	go func() {
		var reply AppendEntriesReply
		if !rf.peers[peer].Call("Raft.AppendEntries", args, &reply) {
			return
		}
		rf.mu.Lock()
		defer rf.mu.Unlock()
		if rf.Killed() {
			return
		}
		if reply.Term > rf.currentTerm {
			rf.becomeFollowerLocked(reply.Term)
			rf.resetElectionTimer()
			return
		}
		if rf.state != stateLeader || rf.currentTerm != term {
			return
		}
		if reply.Success {
			newMatch := args.PrevLogIndex + len(args.Entries)
			if newMatch > rf.matchIndex[peer] {
				rf.matchIndex[peer] = newMatch
				rf.nextIndex[peer] = newMatch + 1
			}
			rf.advanceCommitIndexLocked()
		} else {
			oldNext := rf.nextIndex[peer]
			var computed int
			if reply.XTerm == -1 {
				computed = reply.XLen
			} else {
				found := -1
				for i := rf.lastLogIndex(); i > rf.lastIncludedIndex; i-- {
					if rf.logTerm(i) == reply.XTerm {
						found = i
						break
					}
					if rf.logTerm(i) < reply.XTerm {
						break
					}
				}
				if found >= 0 {
					computed = found + 1
				} else {
					computed = reply.XIndex
				}
			}
			if computed < 1 {
				computed = 1
			}
			if computed < oldNext {
				rf.nextIndex[peer] = computed
				rf.sendToPeerLocked(peer)
			}
		}
	}()
}

func (rf *Raft) ticker() {
	lastBeat := time.Now()
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.state == stateLeader {
			if time.Since(lastBeat) >= heartbeatInterval {
				rf.broadcastLocked()
				lastBeat = time.Now()
			}
		} else if time.Since(rf.lastHeartbeat) >= rf.electionTimeout {
			rf.startElectionLocked()
			lastBeat = time.Now()
		}
		rf.mu.Unlock()

		select {
		case <-rf.stopCh:
			return
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func (rf *Raft) applier() {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	for {
		for !rf.Killed() && !rf.hasPendingSnapshot && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.Killed() {
			return
		}

		if rf.hasPendingSnapshot {
			msg := ApplyMsg{
				SnapshotValid: true,
				Snapshot:      rf.pendingSnapshot,
				SnapshotTerm:  rf.pendingSnapshotTerm,
				SnapshotIndex: rf.pendingSnapshotIndex,
			}
			rf.hasPendingSnapshot = false
			rf.pendingSnapshot = nil
			if rf.lastApplied < msg.SnapshotIndex {
				rf.lastApplied = msg.SnapshotIndex
			}
			rf.mu.Unlock()
			select {
			case rf.applyCh <- msg:
			case <-rf.stopCh:
				rf.mu.Lock()
				return
			}
			rf.mu.Lock()
			continue
		}

		if rf.lastApplied < rf.lastIncludedIndex {
			rf.lastApplied = rf.lastIncludedIndex
		}
		if rf.lastApplied >= rf.commitIndex {
			continue
		}

		idx := rf.lastApplied + 1
		cmd := rf.log[idx-rf.lastIncludedIndex].Command
		rf.lastApplied = idx
		msg := ApplyMsg{
			CommandValid: true,
			Command:      cmd,
			CommandIndex: idx,
		}
		rf.mu.Unlock()
		select {
		case rf.applyCh <- msg:
		case <-rf.stopCh:
			rf.mu.Lock()
			return
		}
		rf.mu.Lock()
	}
}
