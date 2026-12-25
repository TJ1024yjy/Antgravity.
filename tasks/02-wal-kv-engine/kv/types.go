package kv

import "time"

// Options configures a Store instance.
type Options struct {
	SyncWrites bool
	Now        func() time.Time
}

// OpType defines the kind of operation in a Batch.
type OpType uint8

const (
	OpPut OpType = iota + 1
	OpDelete
)

// BatchOp represents a single mutation inside a Batch.
type BatchOp struct {
	Type  OpType
	Key   []byte
	Value []byte
	TTL   time.Duration // 0 means no expiration; >0 sets TTL for OpPut.
}

// KV represents a key-value pair returned by Scan.
type KV struct {
	Key   []byte
	Value []byte
}
