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

type role int

const (
	Follower role = iota
	Candidate
	Leader
)

const (
	heartbeatInterval    = 60 * time.Millisecond
	electionTimeoutMinMs = 250
	electionTimeoutMaxMs = 500
	maxAppendEntries     = 200
)

// LogEntry is one entry of the replicated log.
type LogEntry struct {
	Term    int
	Command any
}

// RequestVoteArgs is sent by candidates to gather votes.
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply is the response to RequestVote.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs is sent by the leader to replicate log entries / heartbeat.
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply is the response to AppendEntries.
type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int
	ConflictTerm  int
}

// InstallSnapshotArgs is sent by the leader to bring a lagging follower up to date.
type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// InstallSnapshotReply is the response to InstallSnapshot.
type InstallSnapshotReply struct {
	Term int
}

type persistedState struct {
	CurrentTerm       int
	VotedFor          int
	Log               []LogEntry
	LastIncludedIndex int
	LastIncludedTerm  int
}

// Raft implements the Raft consensus algorithm (paper Extended Version).
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	killOnce  sync.Once
	done      chan struct{}
	applyCh   chan ApplyMsg

	// Persistent state (saved via persister before replying).
	currentTerm       int
	votedFor          int
	log               []LogEntry // log[0] is a dummy entry at lastIncludedIndex
	lastIncludedIndex int
	lastIncludedTerm  int
	snapshot          []byte

	// Volatile state.
	commitIndex int
	lastApplied int
	state       role
	leaderId    int

	electionDeadline time.Time
	votes            int

	nextIndex  []int
	matchIndex []int
	notify     []chan struct{}

	applyCond   *sync.Cond
	pendingSnap *ApplyMsg
}

var (
	gobRegMu sync.Mutex
	gobSeen  = make(map[reflect.Type]bool)
)

func ensureGobType(v any) {
	if v == nil {
		return
	}
	t := reflect.TypeOf(v)
	switch t.Kind() {
	case reflect.Bool,
		reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr,
		reflect.Float32, reflect.Float64,
		reflect.Complex64, reflect.Complex128,
		reflect.String:
		return
	}
	if t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Uint8 {
		return
	}
	gobRegMu.Lock()
	defer gobRegMu.Unlock()
	if gobSeen[t] {
		return
	}
	gobSeen[t] = true
	name := "antgravity/task06/" + t.PkgPath() + "/" + t.String()
	func() {
		defer func() { _ = recover() }()
		gob.RegisterName(name, reflect.Zero(t).Interface())
	}()
}

// Make creates a new Raft peer and restores persistent state if present.
func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:            peers,
		persister:        persister,
		me:               me,
		done:             make(chan struct{}),
		applyCh:          applyCh,
		votedFor:         -1,
		log:              []LogEntry{{Term: 0}},
		leaderId:         -1,
		nextIndex:        make([]int, len(peers)),
		matchIndex:       make([]int, len(peers)),
		notify:           make([]chan struct{}, len(peers)),
		electionDeadline: time.Now().Add(time.Duration(electionTimeoutMinMs+rand.Intn(electionTimeoutMaxMs-electionTimeoutMinMs+1)) * time.Millisecond),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	for i := range rf.notify {
		rf.notify[i] = make(chan struct{}, 1)
	}

	rf.mu.Lock()
	rf.restoreLocked()
	rf.mu.Unlock()

	go rf.ticker()
	go rf.applier()
	for p := range peers {
		if p != me {
			go rf.replicator(p)
		}
	}
	return rf
}

func (rf *Raft) restoreLocked() {
	stateBytes := rf.persister.ReadRaftState()
	rf.snapshot = rf.persister.ReadSnapshot()
	if len(stateBytes) > 0 {
		var st persistedState
		if err := gob.NewDecoder(bytes.NewReader(stateBytes)).Decode(&st); err == nil {
			rf.currentTerm = st.CurrentTerm
			rf.votedFor = st.VotedFor
			rf.log = st.Log
			rf.lastIncludedIndex = st.LastIncludedIndex
			rf.lastIncludedTerm = st.LastIncludedTerm
		}
	}
	if len(rf.log) == 0 {
		rf.log = []LogEntry{{Term: rf.lastIncludedTerm}}
	}
	rf.log[0] = LogEntry{Term: rf.lastIncludedTerm}
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex
	if rf.lastIncludedIndex > 0 {
		rf.pendingSnap = &ApplyMsg{
			SnapshotValid: true,
			Snapshot:      append([]byte(nil), rf.snapshot...),
			SnapshotTerm:  rf.lastIncludedTerm,
			SnapshotIndex: rf.lastIncludedIndex,
		}
	}
}

func (rf *Raft) persistLocked() {
	for i := 1; i < len(rf.log); i++ {
		ensureGobType(rf.log[i].Command)
	}
	st := persistedState{
		CurrentTerm:       rf.currentTerm,
		VotedFor:          rf.votedFor,
		Log:               rf.log,
		LastIncludedIndex: rf.lastIncludedIndex,
		LastIncludedTerm:  rf.lastIncludedTerm,
	}
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(&st); err != nil {
		return
	}
	rf.persister.Save(buf.Bytes(), rf.snapshot)
}

func (rf *Raft) lastLogIndexLocked() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) termAtLocked(index int) int {
	if index == rf.lastIncludedIndex {
		return rf.lastIncludedTerm
	}
	off := index - rf.lastIncludedIndex
	if off <= 0 || off >= len(rf.log) {
		return -1
	}
	return rf.log[off].Term
}

func (rf *Raft) lastIndexWithTermLocked(term int) int {
	for i := len(rf.log) - 1; i >= 0; i-- {
		if rf.log[i].Term == term {
			return rf.lastIncludedIndex + i
		}
	}
	return -1
}

func (rf *Raft) resetElectionTimerLocked() {
	d := time.Duration(electionTimeoutMinMs+rand.Intn(electionTimeoutMaxMs-electionTimeoutMinMs+1)) * time.Millisecond
	rf.electionDeadline = time.Now().Add(d)
}

func (rf *Raft) notifyAllLocked() {
	for p := range rf.peers {
		if p == rf.me {
			continue
		}
		select {
		case rf.notify[p] <- struct{}{}:
		default:
		}
	}
}

// GetState returns the current term and whether this peer believes it is leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == Leader && !rf.Killed()
}

// Start proposes a command to the Raft cluster.
func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.state != Leader || rf.Killed() {
		return -1, rf.currentTerm, false
	}
	ensureGobType(command)
	index := rf.lastLogIndexLocked() + 1
	rf.log = append(rf.log, LogEntry{Term: rf.currentTerm, Command: command})
	rf.persistLocked()
	if len(rf.peers) == 1 {
		rf.advanceCommitIndexLocked()
	}
	rf.notifyAllLocked()
	return index, rf.currentTerm, true
}

// Snapshot discards log entries up to and including index and saves snapshot.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() {
		return
	}
	if index <= rf.lastIncludedIndex {
		return
	}
	if index > rf.commitIndex {
		return
	}
	if index > rf.lastLogIndexLocked() {
		return
	}
	term := rf.termAtLocked(index)
	newLog := []LogEntry{{Term: term}}
	off := index - rf.lastIncludedIndex
	if off+1 < len(rf.log) {
		newLog = append(newLog, append([]LogEntry(nil), rf.log[off+1:]...)...)
	}
	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = term
	rf.snapshot = append([]byte(nil), snapshot...)
	if index > rf.lastApplied {
		rf.lastApplied = index
	}
	rf.persistLocked()
	if rf.state == Leader {
		rf.notifyAllLocked()
	}
}

// Kill stops all background activity.
func (rf *Raft) Kill() {
	rf.dead.Store(1)
	rf.killOnce.Do(func() { close(rf.done) })
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

// Killed reports whether Kill has been called.
func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}

func (rf *Raft) becomeFollowerLocked(term int) {
	changed := false
	if term > rf.currentTerm {
		rf.currentTerm = term
		rf.votedFor = -1
		changed = true
	}
	rf.state = Follower
	rf.leaderId = -1
	rf.resetElectionTimerLocked()
	if changed {
		rf.persistLocked()
	}
}

func (rf *Raft) becomeLeaderLocked() {
	if rf.state != Candidate {
		return
	}
	rf.state = Leader
	rf.leaderId = rf.me
	last := rf.lastLogIndexLocked()
	for i := range rf.peers {
		rf.nextIndex[i] = last + 1
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = last
	rf.notifyAllLocked()
}

// RequestVote RPC handler.
func (rf *Raft) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() {
		return
	}
	reply.Term = rf.currentTerm
	reply.VoteGranted = false
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	}
	lastIdx := rf.lastLogIndexLocked()
	lastTerm := rf.termAtLocked(lastIdx)
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)
	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) && upToDate {
		rf.votedFor = args.CandidateId
		rf.state = Follower
		rf.resetElectionTimerLocked()
		rf.persistLocked()
		reply.VoteGranted = true
	}
	reply.Term = rf.currentTerm
}

// AppendEntries RPC handler.
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.Killed() {
		return
	}
	reply.Term = rf.currentTerm
	reply.Success = false
	reply.ConflictIndex = 0
	reply.ConflictTerm = -1
	if args.Term < rf.currentTerm {
		return
	}
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
	} else if rf.state != Follower {
		rf.state = Follower
		rf.leaderId = args.LeaderId
		rf.resetElectionTimerLocked()
	}
	rf.leaderId = args.LeaderId
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	if args.PrevLogIndex < rf.lastIncludedIndex {
		reply.ConflictIndex = rf.lastIncludedIndex + 1
		reply.ConflictTerm = -1
		return
	}
	lastIdx := rf.lastLogIndexLocked()
	if args.PrevLogIndex > lastIdx {
		reply.ConflictIndex = lastIdx + 1
		reply.ConflictTerm = -1
		return
	}
	prevTerm := rf.termAtLocked(args.PrevLogIndex)
	if prevTerm != args.PrevLogTerm {
		reply.ConflictTerm = prevTerm
		first := args.PrevLogIndex
		off := args.PrevLogIndex - rf.lastIncludedIndex
		if off == 0 {
			first = rf.lastIncludedIndex
		} else {
			for first > rf.lastIncludedIndex && rf.log[first-rf.lastIncludedIndex-1].Term == prevTerm {
				first--
			}
		}
		reply.ConflictIndex = first
		return
	}

	changed := false
	if len(args.Entries) > 0 {
		startIdx := args.PrevLogIndex + 1
		for i, e := range args.Entries {
			idx := startIdx + i
			off := idx - rf.lastIncludedIndex
			if off <= 0 {
				continue
			}
			if off < len(rf.log) {
				if rf.log[off].Term == e.Term {
					continue
				}
				rf.log = rf.log[:off]
			}
			if off > len(rf.log) {
				break
			}
			rf.log = append(rf.log, e)
			changed = true
		}
	}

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
	if changed {
		rf.persistLocked()
	}
	reply.Success = true
	reply.Term = rf.currentTerm
}

// InstallSnapshot RPC handler.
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
	} else if rf.state != Follower {
		rf.state = Follower
		rf.leaderId = args.LeaderId
		rf.resetElectionTimerLocked()
	}
	rf.leaderId = args.LeaderId
	rf.resetElectionTimerLocked()
	reply.Term = rf.currentTerm

	if args.LastIncludedIndex <= rf.lastIncludedIndex ||
		args.LastIncludedIndex <= rf.commitIndex ||
		args.LastIncludedIndex <= rf.lastApplied {
		return
	}

	newLog := []LogEntry{{Term: args.LastIncludedTerm}}
	if args.LastIncludedIndex <= rf.lastLogIndexLocked() &&
		rf.termAtLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		off := args.LastIncludedIndex - rf.lastIncludedIndex
		if off+1 < len(rf.log) {
			newLog = append(newLog, append([]LogEntry(nil), rf.log[off+1:]...)...)
		}
	}
	rf.log = newLog
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = append([]byte(nil), args.Data...)
	if rf.commitIndex < args.LastIncludedIndex {
		rf.commitIndex = args.LastIncludedIndex
	}
	rf.lastApplied = args.LastIncludedIndex
	rf.pendingSnap = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      append([]byte(nil), args.Data...),
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.persistLocked()
	rf.applyCond.Broadcast()
	reply.Term = rf.currentTerm
}

func (rf *Raft) ticker() {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-rf.done:
			return
		case <-t.C:
			rf.mu.Lock()
			if rf.Killed() {
				rf.mu.Unlock()
				return
			}
			if rf.state != Leader && !time.Now().Before(rf.electionDeadline) {
				rf.startElectionLocked()
			}
			rf.mu.Unlock()
		}
	}
}

func (rf *Raft) startElectionLocked() {
	rf.currentTerm++
	rf.state = Candidate
	rf.votedFor = rf.me
	rf.leaderId = -1
	rf.resetElectionTimerLocked()
	rf.votes = 1
	rf.persistLocked()
	term := rf.currentTerm
	lastIdx := rf.lastLogIndexLocked()
	args := &RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: lastIdx,
		LastLogTerm:  rf.termAtLocked(lastIdx),
	}
	needed := len(rf.peers)/2 + 1
	if rf.votes >= needed {
		rf.becomeLeaderLocked()
		return
	}
	for p := range rf.peers {
		if p == rf.me {
			continue
		}
		go rf.requestVoteFrom(p, term, args)
	}
}

func (rf *Raft) requestVoteFrom(peer int, term int, args *RequestVoteArgs) {
	var reply RequestVoteReply
	ok := rf.peers[peer].Call("Raft.RequestVote", args, &reply)
	if !ok || rf.Killed() {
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
	if rf.state != Candidate || rf.currentTerm != term || reply.Term != term || !reply.VoteGranted {
		return
	}
	rf.votes++
	if rf.votes >= len(rf.peers)/2+1 {
		rf.becomeLeaderLocked()
	}
}

func (rf *Raft) replicator(peer int) {
	timer := time.NewTimer(heartbeatInterval)
	defer timer.Stop()
	for {
		select {
		case <-rf.done:
			return
		case <-rf.notify[peer]:
		case <-timer.C:
		}
		if rf.Killed() {
			return
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(heartbeatInterval)

		for {
			if rf.Killed() {
				return
			}
			rf.mu.Lock()
			if rf.state != Leader {
				rf.mu.Unlock()
				break
			}
			term := rf.currentTerm
			next := rf.nextIndex[peer]
			if next <= rf.lastIncludedIndex {
				args := &InstallSnapshotArgs{
					Term:              term,
					LeaderId:          rf.me,
					LastIncludedIndex: rf.lastIncludedIndex,
					LastIncludedTerm:  rf.lastIncludedTerm,
					Data:              append([]byte(nil), rf.snapshot...),
				}
				rf.mu.Unlock()
				var reply InstallSnapshotReply
				ok := rf.peers[peer].Call("Raft.InstallSnapshot", args, &reply)
				if rf.Killed() {
					return
				}
				rf.mu.Lock()
				if rf.state != Leader || rf.currentTerm != term {
					rf.mu.Unlock()
					break
				}
				if ok {
					if reply.Term > rf.currentTerm {
						rf.becomeFollowerLocked(reply.Term)
						rf.mu.Unlock()
						break
					}
					if args.LastIncludedIndex > rf.matchIndex[peer] {
						rf.matchIndex[peer] = args.LastIncludedIndex
					}
					if rf.nextIndex[peer] < args.LastIncludedIndex+1 {
						rf.nextIndex[peer] = args.LastIncludedIndex + 1
					}
					rf.mu.Unlock()
					continue
				}
				rf.mu.Unlock()
				break
			}

			lastIdx := rf.lastLogIndexLocked()
			prevIndex := next - 1
			prevTerm := rf.termAtLocked(prevIndex)
			var entries []LogEntry
			if next <= lastIdx {
				end := lastIdx
				if end-next+1 > maxAppendEntries {
					end = next + maxAppendEntries - 1
				}
				entries = append(entries, rf.log[next-rf.lastIncludedIndex:end-rf.lastIncludedIndex+1]...)
			}
			args := &AppendEntriesArgs{
				Term:         term,
				LeaderId:     rf.me,
				PrevLogIndex: prevIndex,
				PrevLogTerm:  prevTerm,
				Entries:      entries,
				LeaderCommit: rf.commitIndex,
			}
			rf.mu.Unlock()

			var reply AppendEntriesReply
			ok := rf.peers[peer].Call("Raft.AppendEntries", args, &reply)
			if rf.Killed() {
				return
			}
			rf.mu.Lock()
			if rf.state != Leader || rf.currentTerm != term {
				rf.mu.Unlock()
				break
			}
			if !ok {
				rf.mu.Unlock()
				break
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.mu.Unlock()
				break
			}
			if reply.Success {
				newMatch := args.PrevLogIndex + len(args.Entries)
				if newMatch > rf.matchIndex[peer] {
					rf.matchIndex[peer] = newMatch
				}
				if rf.nextIndex[peer] < rf.matchIndex[peer]+1 {
					rf.nextIndex[peer] = rf.matchIndex[peer] + 1
				}
				rf.advanceCommitIndexLocked()
				more := rf.nextIndex[peer] <= rf.lastLogIndexLocked()
				rf.mu.Unlock()
				if more {
					continue
				}
				break
			}
			newNext := reply.ConflictIndex
			if reply.ConflictTerm >= 0 {
				if idx := rf.lastIndexWithTermLocked(reply.ConflictTerm); idx >= 0 {
					newNext = idx + 1
				}
			}
			if newNext < 1 {
				newNext = 1
			}
			if newNext <= rf.matchIndex[peer] {
				newNext = rf.matchIndex[peer] + 1
			}
			if last := rf.lastLogIndexLocked(); newNext > last+1 {
				newNext = last + 1
			}
			if newNext >= rf.nextIndex[peer] && rf.nextIndex[peer] > rf.matchIndex[peer]+1 {
				newNext = rf.nextIndex[peer] - 1
				if newNext <= rf.matchIndex[peer] {
					newNext = rf.matchIndex[peer] + 1
				}
			}
			if newNext < 1 {
				newNext = 1
			}
			progress := newNext != rf.nextIndex[peer]
			rf.nextIndex[peer] = newNext
			rf.mu.Unlock()
			if progress {
				continue
			}
			break
		}
	}
}

func (rf *Raft) advanceCommitIndexLocked() {
	last := rf.lastLogIndexLocked()
	for n := last; n > rf.commitIndex; n-- {
		if rf.termAtLocked(n) != rf.currentTerm {
			continue
		}
		count := 1 // leader itself
		for p := range rf.peers {
			if p == rf.me {
				continue
			}
			if rf.matchIndex[p] >= n {
				count++
			}
		}
		if count > len(rf.peers)/2 {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			return
		}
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

func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		for !rf.Killed() && rf.pendingSnap == nil && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}
		if rf.pendingSnap != nil {
			msg := *rf.pendingSnap
			rf.pendingSnap = nil
			rf.mu.Unlock()
			if !rf.sendApply(msg) {
				return
			}
			continue
		}
		from := rf.lastApplied + 1
		if from <= rf.lastIncludedIndex {
			from = rf.lastIncludedIndex + 1
		}
		to := rf.commitIndex
		if from > to {
			rf.mu.Unlock()
			continue
		}
		msgs := make([]ApplyMsg, 0, to-from+1)
		for idx := from; idx <= to; idx++ {
			off := idx - rf.lastIncludedIndex
			if off <= 0 || off >= len(rf.log) {
				break
			}
			msgs = append(msgs, ApplyMsg{
				CommandValid: true,
				Command:      rf.log[off].Command,
				CommandIndex: idx,
			})
		}
		if len(msgs) == 0 {
			// Should not happen: avoid spinning.
			rf.lastApplied = to
			rf.mu.Unlock()
			continue
		}
		rf.lastApplied = msgs[len(msgs)-1].CommandIndex
		rf.mu.Unlock()
		for _, m := range msgs {
			if !rf.sendApply(m) {
				return
			}
		}
	}
}
