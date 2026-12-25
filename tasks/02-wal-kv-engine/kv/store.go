package kv

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// Store is a crash-safe, concurrency-safe embedded key-value store backed by a
// CRC32-protected binary write-ahead log.
type Store struct {
	mu        sync.RWMutex
	dir       string
	walPath   string
	opts      Options
	file      *os.File
	lockFile  *os.File
	data      map[string]storedValue
	walOffset int64
	closed    bool
}

var (
	activeDirsMu sync.Mutex
	activeDirs   = make(map[string]struct{})
)

func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(absDir, 0o755); err != nil {
		return nil, err
	}

	activeDirsMu.Lock()
	if _, exists := activeDirs[absDir]; exists {
		activeDirsMu.Unlock()
		return nil, ErrDirLocked
	}
	lockFile, err := os.OpenFile(filepath.Join(absDir, "kv.lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		activeDirsMu.Unlock()
		return nil, err
	}
	if err := flockFile(lockFile); err != nil {
		_ = lockFile.Close()
		activeDirsMu.Unlock()
		return nil, ErrDirLocked
	}
	activeDirs[absDir] = struct{}{}
	activeDirsMu.Unlock()

	walPath := filepath.Join(absDir, "wal.log")
	s := &Store{
		dir:      absDir,
		walPath:  walPath,
		opts:     opts,
		lockFile: lockFile,
		data:     make(map[string]storedValue),
	}
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		s.releaseLock()
		return nil, err
	}
	s.file = f
	if err := s.replayWAL(); err != nil {
		_ = f.Close()
		s.releaseLock()
		return nil, err
	}
	return s, nil
}

func (s *Store) releaseLock() {
	absDir := s.dir
	activeDirsMu.Lock()
	delete(activeDirs, absDir)
	activeDirsMu.Unlock()
	if s.lockFile != nil {
		_ = funlockFile(s.lockFile)
		_ = s.lockFile.Close()
		s.lockFile = nil
	}
}

func (s *Store) Put(key, value []byte) error {
	return s.putTTL(key, value, 0, false)
}

func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	return s.putTTL(key, value, ttl, true)
}

func (s *Store) putTTL(key, value []byte, ttl time.Duration, withTTL bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	var expireAt int64
	if withTTL {
		expireAt = s.opts.Now().Add(ttl).UnixNano()
	}
	entry := walEntry{
		key:      append([]byte(nil), key...),
		value:    append([]byte(nil), value...),
		expireAt: expireAt,
	}
	frame := encodeFrame(framePut, []walEntry{entry})
	if err := s.appendFrame(frame); err != nil {
		return err
	}
	s.applyEntry(entry)
	return nil
}

func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	item, ok := s.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	if item.expireAt > 0 && s.opts.Now().UnixNano() >= item.expireAt {
		delete(s.data, string(key))
		return nil, ErrNotFound
	}
	return append([]byte(nil), item.value...), nil
}

func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	entry := walEntry{key: append([]byte(nil), key...), delete: true}
	frame := encodeFrame(frameDelete, []walEntry{entry})
	if err := s.appendFrame(frame); err != nil {
		return err
	}
	s.applyEntry(entry)
	return nil
}

func (s *Store) Batch(ops []BatchOp) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(ops) == 0 {
		return nil
	}
	// Validate the entire batch before touching WAL or memory.
	entries := make([]walEntry, 0, len(ops))
	for _, op := range ops {
		switch op.Type {
		case OpPut:
			if len(op.Key) == 0 {
				return ErrEmptyKey
			}
			if op.TTL < 0 {
				return ErrInvalidTTL
			}
			var expireAt int64
			if op.TTL > 0 {
				expireAt = s.opts.Now().Add(op.TTL).UnixNano()
			}
			entries = append(entries, walEntry{
				key:      append([]byte(nil), op.Key...),
				value:    append([]byte(nil), op.Value...),
				expireAt: expireAt,
			})
		case OpDelete:
			if len(op.Key) == 0 {
				return ErrEmptyKey
			}
			entries = append(entries, walEntry{
				key:    append([]byte(nil), op.Key...),
				delete: true,
			})
		default:
			return fmt.Errorf("kv: invalid batch op type %d", op.Type)
		}
	}
	frame := encodeFrame(frameBatch, entries)
	if err := s.appendFrame(frame); err != nil {
		return err
	}
	for _, entry := range entries {
		s.applyEntry(entry)
	}
	return nil
}

func (s *Store) Scan(prefix []byte) ([]KV, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	nowNano := s.opts.Now().UnixNano()
	out := make([]KV, 0)
	for k, item := range s.data {
		if item.expireAt > 0 && nowNano >= item.expireAt {
			delete(s.data, k)
			continue
		}
		if bytes.HasPrefix([]byte(k), prefix) {
			out = append(out, KV{
				Key:   []byte(k),
				Value: append([]byte(nil), item.value...),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

func (s *Store) Compact() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	snapshot := s.snapshotFrames(s.opts.Now().UnixNano())
	cutoff := s.walOffset
	tmpPath := filepath.Join(s.dir, fmt.Sprintf("wal.compact.%d.%d.tmp", os.Getpid(), time.Now().UnixNano()))
	s.mu.Unlock()

	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	if _, err := tmp.Write(snapshot); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}

	// Catch up all frames appended while the snapshot was being written.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		cleanup()
		return ErrClosed
	}
	if cutoff < s.walOffset {
		tail := make([]byte, s.walOffset-cutoff)
		readFile, err := os.Open(s.walPath)
		if err != nil {
			cleanup()
			return err
		}
		_, err = readFile.ReadAt(tail, cutoff)
		_ = readFile.Close()
		if err != nil {
			cleanup()
			return err
		}
		if _, err := tmp.Write(tail); err != nil {
			cleanup()
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := s.file.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, s.walPath); err != nil {
		return err
	}
	f, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.file = f
	info, err := f.Stat()
	if err != nil {
		return err
	}
	s.walOffset = info.Size()
	if s.opts.SyncWrites {
		if err := f.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	err := s.file.Close()
	s.releaseLock()
	return err
}
