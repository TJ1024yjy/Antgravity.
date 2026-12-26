package raft

// ApplyMsg is sent on applyCh whenever a Raft peer commits a log entry or installs a snapshot.
type ApplyMsg struct {
	CommandValid bool
	Command      any
	CommandIndex int

	SnapshotValid bool
	Snapshot      []byte
	SnapshotTerm  int
	SnapshotIndex int
}
