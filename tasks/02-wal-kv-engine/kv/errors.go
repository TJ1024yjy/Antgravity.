package kv

import "errors"

var (
	ErrNotFound     = errors.New("kv: key not found")
	ErrClosed       = errors.New("kv: store closed")
	ErrCorruptedWAL = errors.New("kv: corrupted wal")
	ErrEmptyKey     = errors.New("kv: empty key")
	ErrInvalidTTL   = errors.New("kv: invalid ttl")
	ErrDirLocked    = errors.New("kv: directory already locked")
)
