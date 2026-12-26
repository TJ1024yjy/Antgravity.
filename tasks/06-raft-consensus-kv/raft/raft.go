package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

// Roles
const (
	roleFollower  = "Follower"
	roleCandidate = "Candidate"
	roleLeader    = "Leader"
)

const (
	heartbeatIntervalMs = 70
	minElectionTimeoutMs = 250
	maxElectionTimeoutMs = 450
	tickerPollMs         = 5
	applierPollMs        = 5
)

// LogEntry is one replicated command. Index 0 of rf.log is a sentinel
// standing for the snapshot boundary (lastIncludedIndex/Term).
type LogEntry struct {
	Command any
	Term    int
}

type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term         int
	VoteGranted  bool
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
	ConflictIndex int
	ConflictTerm  int
}

type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term    int
	Success bool
}

// persistedState is the gob-encoded durable Raft state.
type persistedState struct {
	CurrentTerm       int
	VotedFor          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Entries           []LogEntry
}

// Raft implements the Raft consensus algorithm (Extended Raft with
// log compaction / snapshots) on top of the simulated unreliable network.
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	applyCh   chan ApplyMsg

	// persistent state
	currentTerm       int
	votedFor          int
	log               []LogEntry // log[0] = sentinel {Term: lastIncludedTerm}
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshotData      []byte

	// volatile state
	state       string
	commitIndex int
	lastApplied int
	nextIndex   []int
	matchIndex  []int

	votesReceived     int
	lastElectionReset time.Time
	electionTimeout   time.Duration
	lastBroadcast     time.Time
	pendingSnap       *ApplyMsg
}

func (rf *Raft) killed() bool {
	return rf.dead.Load() == 1
}

// ---- log helpers (callers must hold rf.mu) ----

func (rf *Raft) lastLogIndex() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) entryTerm(index int) int {
	if index < rf.lastIncludedIndex || index > rf.lastLogIndex() {
		return -1
	}
	if index == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	return rf.log[index-rf.lastIncludedIndex].Term
}

func (rf *Raft) resetElectionTimerLocked() {
	rf.lastElectionReset = time.Now()
	rf.electionTimeout = time.Duration(minElectionTimeoutMs+rand.Intn(maxElectionTimeoutMs-minElectionTimeoutMs)) * time.Millisecond
}

func (rf *Raft) persistLocked() {
	ps := persistedState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
		Entries:           rf.log[1:],
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&ps); err != nil {
		panic(err)
	}
	rf.persister.Save(buf.Bytes(), rf.snapshotData)
}

func (rf *Raft) restoreLocked() {
	data := rf.persister.ReadRaftState()
	rf.snapshotData = rf.persister.ReadSnapshot()
	if len(data) == 0 {
		rf.votedFor = -1
		rf.currentTerm = 0
		rf.lastIncludedIndex = 0
		rf.lastIncludedTerm = 0
		rf.log = []LogEntry{{}}
		return
	}
	var ps persistedState
	r := bytes.NewBuffer(data)
	if err := gob.NewDecoder(r).Decode(&ps); err != nil {
		// Corrupt state: start from a fresh sentinel (best effort).
		rf.votedFor = -1
		rf.log = []LogEntry{{}}
		return
	}
	rf.currentTerm = ps.CurrentTerm
	rf.votedFor = ps.VotedFor
	rf.lastIncludedIndex = ps.LastIncludedIndex
	rf.lastIncludedTerm = ps.LastIncludedTerm
	rf.log = append([]LogEntry{{Term: ps.LastIncludedTerm}}, ps.Entries...)
}

// ---- role transitions (callers must hold rf.mu) ----

func (rf *Raft) becomeFollowerLocked(term int) {
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		rf.persistLocked()
	}
	rf.state = roleFollower
	rf.resetElectionTimerLocked()
}

func (rf *Raft) becomeLeaderLocked() {
	rf.state = roleLeader
	last := rf.lastLogIndex()
	for i := range rf.peers {
		rf.nextIndex[i] = last + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = last
	rf.lastBroadcast = time.Now()
	rf.broadcastOnce(rf.currentTerm)
}

func (rf *Raft) startElectionLocked() {
	rf.state = roleCandidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.votesReceived = 1
	rf.resetElectionTimerLocked()
	rf.persistLocked()

	term := rf.currentTerm
	lastIdx := rf.lastLogIndex()
	lastTerm := rf.entryTerm(lastIdx)

	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(peer int) {
			args := &RequestVoteArgs{
				Term:         term,
				CandidateId:  rf.me,
				LastLogIndex: lastIdx,
				LastLogTerm:  lastTerm,
			}
			reply := &RequestVoteReply{}
			if !rf.peers[peer].Call("Raft.RequestVote", args, reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.killed() || term != rf.currentTerm || rf.state != roleCandidate {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}
			if reply.VoteGranted {
				rf.votesReceived++
				if rf.votesReceived > len(rf.peers)/2 {
					rf.becomeLeaderLocked()
				}
			}
		}(i)
	}
}

// advanceCommitLocked applies the Figure 8 rule: commitIndex may only be
// advanced to entry N (or beyond) when a CURRENT-TERM entry at N has been
// replicated to a majority.
func (rf *Raft) advanceCommitLocked() {
	if rf.state != roleLeader {
		return
	}
	for n := rf.lastLogIndex(); n > rf.commitIndex; n-- {
		if rf.entryTerm(n) != rf.currentTerm {
			continue
		}
		count := 1
		for i := range rf.peers {
			if i != rf.me && rf.matchIndex[i] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			break
		}
	}
}

// broadcastOnce sends one round of AppendEntries / InstallSnapshot to
// every peer. Callers may or may not hold rf.mu (it re-locks internally).
func (rf *Raft) broadcastOnce(term int) {
	for i := range rf.peers {
		if i == rf.me {
			continue
		}
		go func(peer int) {
			rf.mu.Lock()
			if rf.killed() || rf.state != roleLeader || rf.currentTerm != term {
				rf.mu.Unlock()
				return
			}
			ni := rf.nextIndex[peer]
			if ni <= rf.lastIncludedIndex {
				args := &InstallSnapshotArgs{
					Term:              rf.currentTerm,
					LeaderId:          rf.me,
					LastIncludedIndex: rf.lastIncludedIndex,
					LastIncludedTerm:  rf.lastIncludedTerm,
					Data:              rf.snapshotData,
				}
				rf.mu.Unlock()

				reply := &InstallSnapshotReply{}
				if !rf.peers[peer].Call("Raft.InstallSnapshot", args, reply) {
					return
				}
				rf.mu.Lock()
				defer rf.mu.Unlock()
				if rf.killed() || rf.currentTerm != term || rf.state != roleLeader {
					return
				}
				if reply.Term > rf.currentTerm {
					rf.becomeFollowerLocked(reply.Term)
					return
				}
				if reply.Success {
					if args.LastIncludedIndex > rf.matchIndex[peer] {
						rf.matchIndex[peer] = args.LastIncludedIndex
					}
					rf.nextIndex[peer] = args.LastIncludedIndex + 1
					rf.advanceCommitLocked()
				}
				return
			}

			prevIdx := ni - 1
			prevTerm := rf.entryTerm(prevIdx)
			var entries []LogEntry
			if ni <= rf.lastLogIndex() {
				entries = make([]LogEntry, rf.lastLogIndex()-ni+1)
				copy(entries, rf.log[ni-rf.lastIncludedIndex:])
			}
			args := &AppendEntriesArgs{
				Term:         rf.currentTerm,
				LeaderId:     rf.me,
				PrevLogIndex: prevIdx,
				PrevLogTerm:  prevTerm,
				Entries:      entries,
				LeaderCommit: rf.commitIndex,
			}
			rf.mu.Unlock()

			reply := &AppendEntriesReply{}
			if !rf.peers[peer].Call("Raft.AppendEntries", args, reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()
			if rf.killed() || rf.currentTerm != term || rf.state != roleLeader {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				return
			}
			if reply.Success {
				m := args.PrevLogIndex + len(args.Entries)
				if m > rf.matchIndex[peer] {
					rf.matchIndex[peer] = m
				}
				rf.nextIndex[peer] = m + 1
				rf.advanceCommitLocked()
				return
			}
			// Conflict acceleration backoff.
			newNext := reply.ConflictIndex
			if reply.ConflictTerm > 0 {
				found := -1
				for j := rf.lastLogIndex(); j > rf.lastIncludedIndex; j-- {
					t := rf.entryTerm(j)
					if t == reply.ConflictTerm {
						found = j
						break
					}
					if t < reply.ConflictTerm {
						break
					}
				}
				if found > 0 {
					newNext = found + 1
				}
			}
			if newNext < 1 {
				newNext = 1
			}
			if newNext < rf.nextIndex[peer] {
				rf.nextIndex[peer] = newNext
			}
		}(i)
	}
}

// ---- RPC handlers ----

func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	if rf.killed() {
		return
	}
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	lastIdx := rf.lastLogIndex()
	lastTerm := rf.entryTerm(lastIdx)
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		reply.VoteGranted = true
		rf.resetElectionTimerLocked()
		rf.persistLocked()
	}
	reply.Term = rf.currentTerm
}

func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.Success = false
	if rf.killed() {
		return
	}
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.state == roleCandidate {
		rf.state = roleFollower
	}
	rf.resetElectionTimerLocked()

	// Log matching check.
	if args.PrevLogIndex > rf.lastLogIndex() {
		reply.ConflictIndex = rf.lastLogIndex() + 1
		reply.ConflictTerm = rf.entryTerm(rf.lastLogIndex())
		reply.Term = rf.currentTerm
		return
	}
	if args.PrevLogIndex < rf.lastIncludedIndex {
		// Leader is behind our snapshot boundary: it must send a snapshot.
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		reply.ConflictTerm = -1
		reply.Term = rf.currentTerm
		return
	}
	prevTerm := rf.entryTerm(args.PrevLogIndex)
	if prevTerm != args.PrevLogTerm {
		reply.ConflictTerm = prevTerm
		idx := args.PrevLogIndex
		for idx > rf.lastIncludedIndex && rf.entryTerm(idx-1) == prevTerm {
			idx--
		}
		reply.ConflictIndex = idx
		reply.Term = rf.currentTerm
		return
	}

	// Append / truncate conflicting suffix.
	changed := false
	conflictAt := -1
	for i, e := range args.Entries {
		idx := args.PrevLogIndex + 1 + i
		if idx > rf.lastLogIndex() || rf.entryTerm(idx) != e.Term {
			conflictAt = idx
			break
		}
	}
	if conflictAt > 0 {
		if conflictAt <= rf.lastIncludedIndex {
			// Conflict inside snapshot range: cannot happen with a correct
			// leader; refuse defensively.
			reply.Term = rf.currentTerm
			return
		}
		rf.log = rf.log[:conflictAt-rf.lastIncludedIndex]
		rf.log = append(rf.log, args.Entries[conflictAt-args.PrevLogIndex-1:]...)
		changed = true
	}

	if args.LeaderCommit > rf.commitIndex {
		rf.commitIndex = args.LeaderCommit
		if rf.commitIndex > rf.lastLogIndex() {
			rf.commitIndex = rf.lastLogIndex()
		}
	}
	if changed {
		rf.persistLocked()
	}
	reply.Success = true
	reply.Term = rf.currentTerm
}

func (rf *Raft) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	reply.Term = rf.currentTerm
	reply.Success = false
	if rf.killed() {
		return
	}
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else {
		rf.resetElectionTimerLocked()
		if rf.state == roleCandidate {
			rf.state = roleFollower
		}
	}
	reply.Success = true
	reply.Term = rf.currentTerm
	if args.LastIncludedIndex <= rf.lastIncludedIndex {
		return // stale snapshot
	}

	oldLastIncluded := rf.lastIncludedIndex
	oldLast := rf.lastLogIndex()
	if args.LastIncludedIndex >= oldLast {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	} else {
		// retain the suffix beyond the snapshot point
		start := args.LastIncludedIndex + 1 - oldLastIncluded
		if start < len(rf.log) {
			rf.log = append([]LogEntry{{Term: args.LastIncludedTerm}}, rf.log[start:]...)
		} else {
			rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
		}
	}
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshotData = make([]byte, len(args.Data))
	copy(rf.snapshotData, args.Data)
	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	rf.persistLocked()
	rf.pendingSnap = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      rf.snapshotData,
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
}

// ---- public API ----

func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:     peers,
		persister: persister,
		me:        me,
		applyCh:   applyCh,
		state:     roleFollower,
	}
	rf.nextIndex = make([]int, len(peers))
	rf.matchIndex = make([]int, len(peers))

	rf.mu.Lock()
	rf.restoreLocked()
	rf.resetElectionTimerLocked()
	rf.lastApplied = rf.lastIncludedIndex
	rf.commitIndex = rf.lastIncludedIndex
	rf.mu.Unlock()

	go rf.ticker()
	go rf.applier()
	return rf
}

func (rf *Raft) ticker() {
	for {
		if rf.killed() {
			return
		}
		time.Sleep(tickerPollMs * time.Millisecond)
		rf.mu.Lock()
		if rf.killed() {
			rf.mu.Unlock()
			return
		}
		now := time.Now()
		if rf.state == roleLeader {
			if now.Sub(rf.lastBroadcast) >= heartbeatIntervalMs*time.Millisecond {
				rf.lastBroadcast = now
				term := rf.currentTerm
				rf.mu.Unlock()
				rf.broadcastOnce(term)
				continue
			}
		} else if now.Sub(rf.lastElectionReset) >= rf.electionTimeout {
			rf.startElectionLocked()
		}
		rf.mu.Unlock()
	}
}

func (rf *Raft) applier() {
	for {
		if rf.killed() {
			return
		}
		rf.mu.Lock()
		var msg *ApplyMsg
		if rf.pendingSnap != nil {
			msg = rf.pendingSnap
			rf.pendingSnap = nil
			rf.lastApplied = msg.SnapshotIndex
			if rf.commitIndex < msg.SnapshotIndex {
				rf.commitIndex = msg.SnapshotIndex
			}
		} else if rf.lastApplied < rf.commitIndex {
			i := rf.lastApplied + 1
			entry := rf.log[i-rf.lastIncludedIndex]
			rf.lastApplied = i
			msg = &ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: i,
			}
		}
		rf.mu.Unlock()
		if msg == nil {
			time.Sleep(applierPollMs * time.Millisecond)
			continue
		}
		if rf.killed() {
			return
		}
		rf.applyCh <- *msg
	}
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == roleLeader && !rf.killed()
}

func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() || rf.state != roleLeader {
		return -1, rf.currentTerm, false
	}
	idx := rf.lastLogIndex() + 1
	rf.log = append(rf.log, LogEntry{Command: command, Term: rf.currentTerm})
	rf.persistLocked()
	// Trigger an immediate replication round.
	rf.lastBroadcast = time.Time{}
	return idx, rf.currentTerm, true
}

// Snapshot truncates the log through index and durably stores the
// service-provided snapshot alongside the Raft state.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.killed() || index <= rf.lastIncludedIndex || index > rf.commitIndex {
		return
	}
	newLastTerm := rf.entryTerm(index)
	if newLastTerm < 0 {
		return
	}
	if index < rf.lastLogIndex() {
		keep := make([]LogEntry, rf.lastLogIndex()-index)
		copy(keep, rf.log[index-rf.lastIncludedIndex+1:])
		rf.log = append([]LogEntry{{Term: newLastTerm}}, keep...)
	} else {
		rf.log = []LogEntry{{Term: newLastTerm}}
	}
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = newLastTerm
	rf.snapshotData = make([]byte, len(snapshot))
	copy(rf.snapshotData, snapshot)
	rf.persistLocked()
}

func (rf *Raft) Kill() {
	rf.dead.Store(1)
}

func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}
