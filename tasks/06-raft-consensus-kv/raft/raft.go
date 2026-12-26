package raft

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"
)

type role int

const (
	roleFollower role = iota
	roleCandidate
	roleLeader
)

const (
	heartbeatInterval    = 100 * time.Millisecond
	electionTimeoutMinMs = 300
	electionTimeoutSpan  = 200 // [300ms, 500ms)
	maxInFlightPerPeer   = 8
)

// LogEntry represents a single entry in the Raft replicated log.
type LogEntry struct {
	Term    int
	Command any
}

// RequestVoteArgs holds RPC arguments for RequestVote.
type RequestVoteArgs struct {
	Term         int
	CandidateId  int
	LastLogIndex int
	LastLogTerm  int
}

// RequestVoteReply holds RPC reply fields for RequestVote.
type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntriesArgs holds RPC arguments for AppendEntries.
type AppendEntriesArgs struct {
	Term         int
	LeaderId     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int
}

// AppendEntriesReply holds RPC reply fields for AppendEntries, including
// fast conflict-backoff metadata (XTerm, XIndex, XLen).
type AppendEntriesReply struct {
	Term    int
	Success bool
	XTerm   int // term in conflicting entry on follower, or 0 if log too short
	XIndex  int // first index with XTerm on follower (valid when XTerm > 0)
	XLen    int // follower log length (lastLogIndex + 1)
}

// InstallSnapshotArgs holds RPC arguments for InstallSnapshot.
type InstallSnapshotArgs struct {
	Term              int
	LeaderId          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

// InstallSnapshotReply holds RPC reply fields for InstallSnapshot.
type InstallSnapshotReply struct {
	Term int
}

// Raft implements the Extended Raft consensus algorithm with persistence,
// conflict fast backup, and log compaction via InstallSnapshot.
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	applyCh   chan ApplyMsg

	// Persistent state on all servers.
	currentTerm       int
	votedFor          int
	lastIncludedIndex int
	lastIncludedTerm  int
	log               []LogEntry // log[0] is a sentinel at lastIncludedIndex
	snapshot          []byte     // mirrors persisted snapshot bytes

	// Volatile state on all servers.
	commitIndex     int
	lastApplied     int
	pendingSnapshot *ApplyMsg
	state           role

	// Volatile state on leaders (reinitialized after election).
	nextIndex  []int
	matchIndex []int
	inFlight   []int

	// Timing & lifecycle coordination.
	lastHeartbeat   time.Time
	electionTimeout time.Duration
	lastBroadcast   time.Time
	leaderNotifyCh  chan struct{}
	stopCh          chan struct{}
	stopOnce        sync.Once
	applyCond       *sync.Cond
}

// Make creates a Raft peer and starts its background election/replication and
// applier goroutines.
func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	rf := &Raft{
		peers:          peers,
		persister:      persister,
		me:             me,
		applyCh:        applyCh,
		votedFor:       -1,
		log:            []LogEntry{{Term: 0}},
		state:          roleFollower,
		nextIndex:      make([]int, len(peers)),
		matchIndex:     make([]int, len(peers)),
		inFlight:       make([]int, len(peers)),
		leaderNotifyCh: make(chan struct{}, 1),
		stopCh:         make(chan struct{}),
	}
	rf.applyCond = sync.NewCond(&rf.mu)
	rf.resetElectionTimerLocked()

	// Restore persisted state and snapshot before starting goroutines.
	rf.readPersist(persister.ReadRaftState())
	rf.snapshot = cloneBytes(persister.ReadSnapshot())
	rf.commitIndex = rf.lastIncludedIndex
	rf.lastApplied = rf.lastIncludedIndex

	go rf.ticker()
	go rf.applier()
	return rf
}

func cloneBytes(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func (rf *Raft) lastLogIndexLocked() int {
	return rf.lastIncludedIndex + len(rf.log) - 1
}

func (rf *Raft) lastLogTermLocked() int {
	return rf.log[len(rf.log)-1].Term
}

func (rf *Raft) sliceIdxLocked(logIndex int) int {
	return logIndex - rf.lastIncludedIndex
}

func (rf *Raft) logTermLocked(logIndex int) int {
	return rf.log[logIndex-rf.lastIncludedIndex].Term
}

func (rf *Raft) isLogUpToDateLocked(candLastIndex, candLastTerm int) bool {
	myLastTerm := rf.lastLogTermLocked()
	if candLastTerm != myLastTerm {
		return candLastTerm > myLastTerm
	}
	return candLastIndex >= rf.lastLogIndexLocked()
}

func (rf *Raft) resetElectionTimerLocked() {
	rf.lastHeartbeat = time.Now()
	ms := electionTimeoutMinMs + rand.Intn(electionTimeoutSpan)
	rf.electionTimeout = time.Duration(ms) * time.Millisecond
}

func (rf *Raft) notifyLeaderLoop() {
	select {
	case rf.leaderNotifyCh <- struct{}{}:
	default:
	}
}

func (rf *Raft) encodeStateLocked() []byte {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(rf.currentTerm); err != nil {
		panic(err)
	}
	if err := enc.Encode(rf.votedFor); err != nil {
		panic(err)
	}
	if err := enc.Encode(rf.lastIncludedIndex); err != nil {
		panic(err)
	}
	if err := enc.Encode(rf.lastIncludedTerm); err != nil {
		panic(err)
	}
	if err := enc.Encode(rf.log); err != nil {
		panic(err)
	}
	return buf.Bytes()
}

// persistLocked atomically persists Raft metadata, log, and current snapshot.
// Caller must hold rf.mu.
func (rf *Raft) persistLocked() {
	rf.persister.Save(rf.encodeStateLocked(), rf.snapshot)
}

func (rf *Raft) readPersist(data []byte) {
	if len(data) == 0 {
		return
	}
	buf := bytes.NewBuffer(data)
	dec := gob.NewDecoder(buf)

	var currentTerm, votedFor, lastIncludedIndex, lastIncludedTerm int
	var entries []LogEntry
	if err := dec.Decode(&currentTerm); err != nil {
		panic(err)
	}
	if err := dec.Decode(&votedFor); err != nil {
		panic(err)
	}
	if err := dec.Decode(&lastIncludedIndex); err != nil {
		panic(err)
	}
	if err := dec.Decode(&lastIncludedTerm); err != nil {
		panic(err)
	}
	if err := dec.Decode(&entries); err != nil {
		panic(err)
	}
	if len(entries) == 0 {
		entries = []LogEntry{{Term: lastIncludedTerm}}
	}
	rf.currentTerm = currentTerm
	rf.votedFor = votedFor
	rf.lastIncludedIndex = lastIncludedIndex
	rf.lastIncludedTerm = lastIncludedTerm
	rf.log = entries
}

// GetState returns the peer's current term and whether it believes it is leader.
func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return rf.currentTerm, rf.state == roleLeader && !rf.Killed()
}

// Start begins agreement on command if this peer believes it is leader.
func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() || rf.state != roleLeader {
		return -1, rf.currentTerm, false
	}
	entry := LogEntry{
		Term:    rf.currentTerm,
		Command: command,
	}
	rf.log = append(rf.log, entry)
	index := rf.lastLogIndexLocked()
	term := rf.currentTerm
	rf.matchIndex[rf.me] = index
	rf.persistLocked()

	if len(rf.peers) == 1 {
		rf.updateCommitIndexLocked()
	} else {
		rf.notifyLeaderLoop()
	}
	return index, term, true
}

// Snapshot discards log entries through index and atomically persists the new
// Raft state alongside snapshot.
func (rf *Raft) Snapshot(index int, snapshot []byte) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() || index <= rf.lastIncludedIndex || index > rf.commitIndex {
		return
	}
	newLastTerm := rf.logTermLocked(index)
	tail := rf.log[rf.sliceIdxLocked(index)+1:]
	newLog := make([]LogEntry, 1+len(tail))
	newLog[0] = LogEntry{Term: newLastTerm}
	copy(newLog[1:], tail)

	rf.log = newLog
	rf.lastIncludedIndex = index
	rf.lastIncludedTerm = newLastTerm
	rf.snapshot = cloneBytes(snapshot)
	if rf.lastApplied < index {
		rf.lastApplied = index
	}
	rf.persistLocked()
}

// Kill marks this peer dead and wakes all background loops so they exit promptly.
func (rf *Raft) Kill() {
	rf.dead.Store(1)
	rf.stopOnce.Do(func() {
		close(rf.stopCh)
	})
	rf.mu.Lock()
	rf.applyCond.Broadcast()
	rf.mu.Unlock()
}

// Killed reports whether Kill has been called.
func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}

func (rf *Raft) becomeFollowerLocked(newTerm int) {
	wasLeader := rf.state == roleLeader
	rf.currentTerm = newTerm
	rf.state = roleFollower
	rf.votedFor = -1
	if wasLeader {
		// Prevent an immediately deposed leader from timing out with a stale timer.
		rf.resetElectionTimerLocked()
	}
}

func (rf *Raft) becomeLeaderLocked() {
	if rf.state != roleCandidate || rf.Killed() {
		return
	}
	rf.state = roleLeader
	nextIdx := rf.lastLogIndexLocked() + 1
	for i := range rf.peers {
		rf.nextIndex[i] = nextIdx
		rf.matchIndex[i] = 0
	}
	rf.matchIndex[rf.me] = rf.lastLogIndexLocked()
	rf.broadcastAppendEntriesLocked()
	rf.notifyLeaderLoop()
}

// updateCommitIndexLocked advances commitIndex only for entries from the
// leader's current term (Raft paper Figure 8 safety rule).
func (rf *Raft) updateCommitIndexLocked() {
	if rf.state != roleLeader {
		return
	}
	lastIdx := rf.lastLogIndexLocked()
	majority := len(rf.peers)/2 + 1
	for n := lastIdx; n > rf.commitIndex; n-- {
		if rf.logTermLocked(n) != rf.currentTerm {
			continue
		}
		count := 1
		for p := range rf.peers {
			if p != rf.me && rf.matchIndex[p] >= n {
				count++
			}
		}
		if count >= majority {
			rf.commitIndex = n
			rf.applyCond.Broadcast()
			return
		}
	}
}

// RequestVote handles incoming RequestVote RPCs.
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

	needPersist := false
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
		needPersist = true
		reply.Term = rf.currentTerm
	}

	if (rf.votedFor == -1 || rf.votedFor == args.CandidateId) &&
		rf.isLogUpToDateLocked(args.LastLogIndex, args.LastLogTerm) {
		rf.votedFor = args.CandidateId
		needPersist = true
		reply.VoteGranted = true
		rf.resetElectionTimerLocked()
	}

	if needPersist {
		rf.persistLocked()
	}
}

// AppendEntries handles incoming AppendEntries RPCs (heartbeats and replication).
func (rf *Raft) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	rf.mu.Lock()
	defer rf.mu.Unlock()

	if rf.Killed() {
		return
	}
	reply.Term = rf.currentTerm
	reply.Success = false

	if args.Term < rf.currentTerm {
		return
	}

	needPersist := false
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
		needPersist = true
		reply.Term = rf.currentTerm
	} else if rf.state == roleCandidate {
		rf.state = roleFollower
	}

	// Valid leader contact in current term resets election timer.
	rf.resetElectionTimerLocked()

	prevIdx := args.PrevLogIndex
	entries := args.Entries

	if prevIdx < rf.lastIncludedIndex {
		lastNew := prevIdx + len(entries)
		if lastNew < rf.lastIncludedIndex {
			reply.XTerm = 0
			reply.XLen = rf.lastIncludedIndex + 1
			if needPersist {
				rf.persistLocked()
			}
			return
		}
		offset := rf.lastIncludedIndex - prevIdx
		if offset > 0 && entries[offset-1].Term != rf.lastIncludedTerm {
			reply.XTerm = 0
			reply.XLen = rf.lastIncludedIndex + 1
			if needPersist {
				rf.persistLocked()
			}
			return
		}
		entries = entries[offset:]
		prevIdx = rf.lastIncludedIndex
	} else {
		lastIdx := rf.lastLogIndexLocked()
		if prevIdx > lastIdx {
			reply.XTerm = 0
			reply.XLen = lastIdx + 1
			if needPersist {
				rf.persistLocked()
			}
			return
		}
		if rf.logTermLocked(prevIdx) != args.PrevLogTerm {
			conflictTerm := rf.logTermLocked(prevIdx)
			xIdx := prevIdx
			minIdx := rf.lastIncludedIndex + 1
			if prevIdx == rf.lastIncludedIndex {
				minIdx = rf.lastIncludedIndex
			}
			for xIdx > minIdx && rf.logTermLocked(xIdx-1) == conflictTerm {
				xIdx--
			}
			reply.XTerm = conflictTerm
			reply.XIndex = xIdx
			reply.XLen = lastIdx + 1
			if needPersist {
				rf.persistLocked()
			}
			return
		}
	}

	// Append any new entries and truncate only on a term mismatch so delayed
	// shorter RPCs never erase already-replicated suffix entries.
	for i, entry := range entries {
		idx := prevIdx + 1 + i
		if idx <= rf.lastLogIndexLocked() {
			if rf.logTermLocked(idx) != entry.Term {
				rf.log = rf.log[:rf.sliceIdxLocked(idx)]
				rf.log = append(rf.log, entries[i:]...)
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

	lastNewEntryIndex := prevIdx + len(entries)
	if args.LeaderCommit > rf.commitIndex {
		newCommit := args.LeaderCommit
		if lastNewEntryIndex < newCommit {
			newCommit = lastNewEntryIndex
		}
		if newCommit > rf.commitIndex {
			rf.commitIndex = newCommit
			rf.applyCond.Broadcast()
		}
	}
	reply.Success = true
}

// InstallSnapshot handles incoming InstallSnapshot RPCs from the leader.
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

	needPersist := false
	if args.Term > rf.currentTerm {
		rf.becomeFollowerLocked(args.Term)
		needPersist = true
		reply.Term = rf.currentTerm
	} else if rf.state == roleCandidate {
		rf.state = roleFollower
	}

	rf.resetElectionTimerLocked()

	// Ignore stale snapshots that would rewind committed or compacted state.
	if args.LastIncludedIndex <= rf.lastIncludedIndex || args.LastIncludedIndex <= rf.commitIndex {
		if needPersist {
			rf.persistLocked()
		}
		return
	}

	if args.LastIncludedIndex <= rf.lastLogIndexLocked() &&
		rf.logTermLocked(args.LastIncludedIndex) == args.LastIncludedTerm {
		tail := rf.log[rf.sliceIdxLocked(args.LastIncludedIndex)+1:]
		newLog := make([]LogEntry, 1+len(tail))
		newLog[0] = LogEntry{Term: args.LastIncludedTerm}
		copy(newLog[1:], tail)
		rf.log = newLog
	} else {
		rf.log = []LogEntry{{Term: args.LastIncludedTerm}}
	}

	snapCopy := cloneBytes(args.Data)
	rf.lastIncludedIndex = args.LastIncludedIndex
	rf.lastIncludedTerm = args.LastIncludedTerm
	rf.snapshot = snapCopy
	rf.commitIndex = args.LastIncludedIndex
	if rf.lastApplied < args.LastIncludedIndex {
		rf.lastApplied = args.LastIncludedIndex
	}
	rf.pendingSnapshot = &ApplyMsg{
		SnapshotValid: true,
		Snapshot:      cloneBytes(snapCopy),
		SnapshotTerm:  args.LastIncludedTerm,
		SnapshotIndex: args.LastIncludedIndex,
	}
	rf.persistLocked()
	rf.applyCond.Broadcast()
}

func (rf *Raft) startElectionLocked() {
	rf.state = roleCandidate
	rf.currentTerm++
	rf.votedFor = rf.me
	rf.resetElectionTimerLocked()
	rf.persistLocked()

	if len(rf.peers) == 1 {
		rf.becomeLeaderLocked()
		return
	}

	term := rf.currentTerm
	args := &RequestVoteArgs{
		Term:         term,
		CandidateId:  rf.me,
		LastLogIndex: rf.lastLogIndexLocked(),
		LastLogTerm:  rf.lastLogTermLocked(),
	}
	majority := len(rf.peers)/2 + 1
	votes := 1

	for p := range rf.peers {
		if p == rf.me {
			continue
		}
		go func(peer int) {
			var reply RequestVoteReply
			if !rf.peers[peer].Call("Raft.RequestVote", args, &reply) {
				return
			}
			rf.mu.Lock()
			defer rf.mu.Unlock()

			if reply.Term == 0 || rf.Killed() {
				return
			}
			if reply.Term > rf.currentTerm {
				rf.becomeFollowerLocked(reply.Term)
				rf.persistLocked()
				return
			}
			if rf.state != roleCandidate || rf.currentTerm != term {
				return
			}
			if reply.VoteGranted {
				votes++
				if votes >= majority {
					rf.becomeLeaderLocked()
				}
			}
		}(p)
	}
}

func (rf *Raft) broadcastAppendEntriesLocked() {
	if rf.state != roleLeader || rf.Killed() {
		return
	}
	rf.lastBroadcast = time.Now()
	term := rf.currentTerm
	for p := range rf.peers {
		if p == rf.me {
			continue
		}
		rf.dispatchToPeerLocked(p, term)
	}
}

func (rf *Raft) dispatchToPeerLocked(peer int, term int) {
	if rf.state != roleLeader || rf.currentTerm != term || rf.Killed() {
		return
	}
	if rf.inFlight[peer] >= maxInFlightPerPeer {
		return
	}
	if rf.nextIndex[peer] <= rf.lastIncludedIndex {
		args := &InstallSnapshotArgs{
			Term:              term,
			LeaderId:          rf.me,
			LastIncludedIndex: rf.lastIncludedIndex,
			LastIncludedTerm:  rf.lastIncludedTerm,
			Data:              cloneBytes(rf.snapshot),
		}
		rf.inFlight[peer]++
		go rf.sendInstallSnapshot(peer, args)
		return
	}

	prevIdx := rf.nextIndex[peer] - 1
	prevTerm := rf.logTermLocked(prevIdx)
	tail := rf.log[rf.sliceIdxLocked(prevIdx)+1:]
	entries := make([]LogEntry, len(tail))
	copy(entries, tail)
	args := &AppendEntriesArgs{
		Term:         term,
		LeaderId:     rf.me,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		Entries:      entries,
		LeaderCommit: rf.commitIndex,
	}
	rf.inFlight[peer]++
	go rf.sendAppendEntries(peer, args)
}

func (rf *Raft) sendAppendEntries(peer int, args *AppendEntriesArgs) {
	var reply AppendEntriesReply
	ok := rf.peers[peer].Call("Raft.AppendEntries", args, &reply)

	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.inFlight[peer]--

	if !ok || reply.Term == 0 || rf.Killed() {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		rf.persistLocked()
		return
	}
	if rf.state != roleLeader || rf.currentTerm != args.Term {
		return
	}

	if reply.Success {
		newMatch := args.PrevLogIndex + len(args.Entries)
		if newMatch > rf.matchIndex[peer] {
			rf.matchIndex[peer] = newMatch
			rf.nextIndex[peer] = newMatch + 1
			rf.updateCommitIndexLocked()
		}
		return
	}

	// Ignore stale failed replies whose PrevLogIndex no longer matches nextIndex.
	if args.PrevLogIndex+1 != rf.nextIndex[peer] {
		return
	}

	oldNext := rf.nextIndex[peer]
	newNext := oldNext
	if reply.XTerm == 0 {
		newNext = reply.XLen
	} else {
		lastIdxOfXTerm := -1
		for idx := rf.lastLogIndexLocked(); idx >= rf.lastIncludedIndex; idx-- {
			t := rf.logTermLocked(idx)
			if t == reply.XTerm {
				lastIdxOfXTerm = idx
				break
			}
			if t < reply.XTerm {
				break
			}
		}
		if lastIdxOfXTerm != -1 {
			newNext = lastIdxOfXTerm + 1
		} else {
			newNext = reply.XIndex
		}
	}

	minAllowed := rf.matchIndex[peer] + 1
	if minAllowed < 1 {
		minAllowed = 1
	}
	if newNext < minAllowed {
		newNext = minAllowed
	}
	maxAllowed := rf.lastLogIndexLocked() + 1
	if newNext > maxAllowed {
		newNext = maxAllowed
	}
	rf.nextIndex[peer] = newNext

	if newNext != oldNext || newNext <= rf.lastIncludedIndex {
		rf.dispatchToPeerLocked(peer, args.Term)
	}
}

func (rf *Raft) sendInstallSnapshot(peer int, args *InstallSnapshotArgs) {
	var reply InstallSnapshotReply
	ok := rf.peers[peer].Call("Raft.InstallSnapshot", args, &reply)

	rf.mu.Lock()
	defer rf.mu.Unlock()
	rf.inFlight[peer]--

	if !ok || reply.Term == 0 || rf.Killed() {
		return
	}
	if reply.Term > rf.currentTerm {
		rf.becomeFollowerLocked(reply.Term)
		rf.persistLocked()
		return
	}
	if rf.state != roleLeader || rf.currentTerm != args.Term {
		return
	}

	if args.LastIncludedIndex > rf.matchIndex[peer] {
		rf.matchIndex[peer] = args.LastIncludedIndex
		rf.nextIndex[peer] = args.LastIncludedIndex + 1
		rf.updateCommitIndexLocked()
	}
	if rf.lastLogIndexLocked() >= rf.nextIndex[peer] {
		rf.dispatchToPeerLocked(peer, args.Term)
	}
}

func (rf *Raft) ticker() {
	for !rf.Killed() {
		rf.mu.Lock()
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}
		if rf.state == roleLeader {
			wait := heartbeatInterval - time.Since(rf.lastBroadcast)
			if wait <= 0 {
				rf.broadcastAppendEntriesLocked()
				wait = heartbeatInterval
			}
			rf.mu.Unlock()

			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-rf.leaderNotifyCh:
				timer.Stop()
				rf.mu.Lock()
				if rf.state == roleLeader && !rf.Killed() {
					rf.broadcastAppendEntriesLocked()
				}
				rf.mu.Unlock()
			case <-rf.stopCh:
				timer.Stop()
				return
			}
			continue
		}

		wait := rf.electionTimeout - time.Since(rf.lastHeartbeat)
		if wait <= 0 {
			rf.startElectionLocked()
			wait = rf.electionTimeout
		}
		rf.mu.Unlock()

		timer := time.NewTimer(wait)
		select {
		case <-timer.C:
		case <-rf.leaderNotifyCh:
			timer.Stop()
		case <-rf.stopCh:
			timer.Stop()
			return
		}
	}
}

// applier delivers committed entries and installed snapshots strictly in order
// on applyCh without ever holding rf.mu across channel sends.
func (rf *Raft) applier() {
	for {
		rf.mu.Lock()
		for !rf.Killed() && rf.pendingSnapshot == nil && rf.lastApplied >= rf.commitIndex {
			rf.applyCond.Wait()
		}
		if rf.Killed() {
			rf.mu.Unlock()
			return
		}

		var msg ApplyMsg
		if rf.pendingSnapshot != nil {
			msg = *rf.pendingSnapshot
			rf.pendingSnapshot = nil
			if rf.lastApplied < msg.SnapshotIndex {
				rf.lastApplied = msg.SnapshotIndex
			}
		} else {
			if rf.lastApplied < rf.lastIncludedIndex {
				rf.lastApplied = rf.lastIncludedIndex
			}
			nextIdx := rf.lastApplied + 1
			if nextIdx > rf.commitIndex || nextIdx > rf.lastLogIndexLocked() {
				rf.mu.Unlock()
				continue
			}
			entry := rf.log[rf.sliceIdxLocked(nextIdx)]
			rf.lastApplied = nextIdx
			msg = ApplyMsg{
				CommandValid: true,
				Command:      entry.Command,
				CommandIndex: nextIdx,
			}
		}
		rf.mu.Unlock()

		select {
		case rf.applyCh <- msg:
		case <-rf.stopCh:
			return
		}
	}
}
