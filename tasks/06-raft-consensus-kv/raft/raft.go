package raft

import (
	"sync"
	"sync/atomic"
)

// Raft is a minimal broken prototype: it hardcodes peer 0 as leader, performs
// no RPC replication, no persistence, no election, and no snapshotting.
type Raft struct {
	mu        sync.Mutex
	peers     []*ClientEnd
	persister *Persister
	me        int
	dead      atomic.Int32
	applyCh   chan ApplyMsg
	nextIndex int
}

func Make(peers []*ClientEnd, me int, persister *Persister, applyCh chan ApplyMsg) *Raft {
	return &Raft{
		peers:     peers,
		persister: persister,
		me:        me,
		applyCh:   applyCh,
		nextIndex: 1,
	}
}

func (rf *Raft) GetState() (int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	return 1, rf.me == 0 && !rf.Killed()
}

func (rf *Raft) Start(command any) (int, int, bool) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.me != 0 || rf.Killed() {
		return -1, 1, false
	}
	idx := rf.nextIndex
	rf.nextIndex++
	go func(i int, cmd any) {
		if rf.Killed() {
			return
		}
		rf.applyCh <- ApplyMsg{
			CommandValid: true,
			Command:      cmd,
			CommandIndex: i,
		}
	}(idx, command)
	return idx, 1, true
}

func (rf *Raft) Snapshot(index int, snapshot []byte) {
	// Not implemented in prototype
}

func (rf *Raft) Kill() {
	rf.dead.Store(1)
}

func (rf *Raft) Killed() bool {
	return rf.dead.Load() == 1
}
