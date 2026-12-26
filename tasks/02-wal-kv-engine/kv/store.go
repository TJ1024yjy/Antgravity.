package kv

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	walFileName    = "wal.log"
	lockFileName   = "LOCK"
	compactTmpName = "wal.compact.tmp"
)

var (
	minUnixNanoTime = time.Unix(0, math.MinInt64)
	maxUnixNanoTime = time.Unix(0, math.MaxInt64)
)

type entry struct {
	value    []byte
	hasTTL   bool
	expireAt int64
}

type snapshotEntry struct {
	key      string
	value    []byte
	hasTTL   bool
	expireAt int64
}

// Store is a crash-safe, concurrent, embedded WAL-backed key-value engine.
type Store struct {
	// Lock ordering invariant: always acquire compactMu before mu.
	// Regular reads/writes only acquire mu.
	compactMu sync.Mutex
	mu        sync.RWMutex

	dir      string
	walPath  string
	lockKey  string
	lockFile *os.File
	opts     Options

	file    *os.File
	walSize int64
	data    map[string]entry
	closed  bool

	// Reusable encoding buffer protected by mu.
	writeBuf []byte

	// Online compaction delta buffer protected by mu.
	compacting bool
	deltaBuf   *bytes.Buffer
}

// Open opens or creates a Store backed by dir/wal.log.
func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	lockKey, err := canonicalDirKey(dir)
	if err != nil {
		return nil, err
	}
	if !registerActiveDir(lockKey) {
		return nil, ErrDirLocked
	}
	success := false
	defer func() {
		if !success {
			unregisterActiveDir(lockKey)
		}
	}()

	lockPath := filepath.Join(dir, lockFileName)
	lockFile, err := acquireFileLock(lockPath)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !success {
			_ = releaseFileLock(lockFile)
		}
	}()

	walPath := filepath.Join(dir, walFileName)
	walExisted := true
	if _, err := os.Stat(walPath); os.IsNotExist(err) {
		walExisted = false
	}

	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	defer func() {
		if !success && f != nil {
			_ = f.Close()
		}
	}()

	data := make(map[string]entry)
	walSize, err := replayWAL(f, data)
	if err != nil {
		return nil, err
	}

	// Prune entries that have already expired at open time.
	now := opts.Now()
	for k, e := range data {
		if e.isExpired(now) {
			delete(data, k)
		}
	}

	// Best-effort cleanup of any leftover compaction temp file from a prior crash.
	_ = os.Remove(filepath.Join(dir, compactTmpName))

	if !walExisted {
		if err := syncDir(dir); err != nil {
			return nil, err
		}
	}

	success = true
	return &Store{
		dir:      dir,
		walPath:  walPath,
		lockKey:  lockKey,
		lockFile: lockFile,
		opts:     opts,
		file:     f,
		walSize:  walSize,
		data:     data,
	}, nil
}

func cloneBytes(src []byte) []byte {
	dst := make([]byte, len(src))
	copy(dst, src)
	return dst
}

func computeExpireAt(now time.Time, ttl time.Duration) int64 {
	t := now.Add(ttl)
	if !t.Before(maxUnixNanoTime) {
		return math.MaxInt64
	}
	if t.Before(minUnixNanoTime) {
		return math.MinInt64
	}
	return t.UnixNano()
}

func (e entry) isExpired(now time.Time) bool {
	if !e.hasTTL {
		return false
	}
	return now.Compare(time.Unix(0, e.expireAt)) >= 0
}

// appendFrameLocked writes frame to s.file, optionally fsyncs, and records it
// in deltaBuf when online compaction is active. Caller must hold s.mu.Lock().
func (s *Store) appendFrameLocked(frame []byte) error {
	if s.file == nil {
		return fmt.Errorf("kv: wal file unavailable")
	}
	prevSize := s.walSize
	if _, err := s.file.Write(frame); err != nil {
		// Roll back any partial write so the log stays cleanly framed.
		_ = s.file.Truncate(prevSize)
		_, _ = s.file.Seek(prevSize, io.SeekStart)
		return err
	}
	if s.opts.SyncWrites {
		if err := s.file.Sync(); err != nil {
			_ = s.file.Truncate(prevSize)
			_, _ = s.file.Seek(prevSize, io.SeekStart)
			return err
		}
	}
	s.walSize = prevSize + int64(len(frame))
	if s.compacting && s.deltaBuf != nil {
		s.deltaBuf.Write(frame)
	}
	return nil
}

func (s *Store) put(key, value []byte, hasTTL bool, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if hasTTL && ttl <= 0 {
		return ErrInvalidTTL
	}

	keyStr := string(key)
	valCopy := cloneBytes(value)
	var expireAt int64
	if hasTTL {
		expireAt = computeExpireAt(s.opts.Now(), ttl)
	}

	frame, err := encodePutFrame(s.writeBuf, []byte(keyStr), valCopy, hasTTL, expireAt)
	if err != nil {
		return err
	}
	s.writeBuf = frame

	if err := s.appendFrameLocked(frame); err != nil {
		return err
	}
	s.data[keyStr] = entry{
		value:    valCopy,
		hasTTL:   hasTTL,
		expireAt: expireAt,
	}
	return nil
}

// Put stores key and value with no expiration, clearing any prior TTL.
func (s *Store) Put(key, value []byte) error {
	return s.put(key, value, false, 0)
}

// PutWithTTL stores key and value with a positive relative TTL persisted as an
// absolute expiration timestamp.
func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	return s.put(key, value, true, ttl)
}

// Get retrieves a defensive copy of key's value if present and not expired.
func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	e, ok := s.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	if e.isExpired(s.opts.Now()) {
		return nil, ErrNotFound
	}
	return cloneBytes(e.value), nil
}

// Delete removes key and appends a durable tombstone record.
func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}

	keyStr := string(key)
	frame, err := encodeDeleteFrame(s.writeBuf, []byte(keyStr))
	if err != nil {
		return err
	}
	s.writeBuf = frame

	if err := s.appendFrameLocked(frame); err != nil {
		return err
	}
	delete(s.data, keyStr)
	return nil
}

// Batch atomically validates, persists as one CRC-protected frame, and applies ops.
func (s *Store) Batch(ops []BatchOp) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(ops) == 0 {
		return nil
	}

	now := s.opts.Now()
	prepared := make([]encodedBatchOp, len(ops))
	for i, op := range ops {
		if len(op.Key) == 0 {
			return ErrEmptyKey
		}
		switch op.Type {
		case OpPut:
			if op.TTL < 0 {
				return ErrInvalidTTL
			}
			var (
				hasTTL   bool
				expireAt int64
			)
			if op.TTL > 0 {
				hasTTL = true
				expireAt = computeExpireAt(now, op.TTL)
			}
			prepared[i] = encodedBatchOp{
				opType:   OpPut,
				key:      []byte(string(op.Key)),
				value:    cloneBytes(op.Value),
				hasTTL:   hasTTL,
				expireAt: expireAt,
			}
		case OpDelete:
			prepared[i] = encodedBatchOp{
				opType: OpDelete,
				key:    []byte(string(op.Key)),
			}
		default:
			return fmt.Errorf("kv: invalid op type %d", op.Type)
		}
	}

	frame, err := encodeBatchFrame(s.writeBuf, prepared)
	if err != nil {
		return err
	}
	s.writeBuf = frame

	if err := s.appendFrameLocked(frame); err != nil {
		return err
	}
	for _, op := range prepared {
		switch op.opType {
		case OpPut:
			s.data[string(op.key)] = entry{
				value:    op.value,
				hasTTL:   op.hasTTL,
				expireAt: op.expireAt,
			}
		case OpDelete:
			delete(s.data, string(op.key))
		}
	}
	return nil
}

// Scan returns defensive copies of all active, non-expired entries whose key
// starts with prefix, sorted strictly in ascending bytes.Compare order.
func (s *Store) Scan(prefix []byte) ([]KV, error) {
	prefixStr := string(prefix)

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrClosed
	}
	now := s.opts.Now()
	out := make([]KV, 0)
	for k, e := range s.data {
		if e.isExpired(now) {
			continue
		}
		if len(prefixStr) == 0 || strings.HasPrefix(k, prefixStr) {
			out = append(out, KV{
				Key:   []byte(k),
				Value: cloneBytes(e.value),
			})
		}
	}
	s.mu.RUnlock()

	slices.SortFunc(out, func(a, b KV) int {
		return bytes.Compare(a.Key, b.Key)
	})
	return out, nil
}

// Compact rewrites wal.log to retain only live, non-expired entries while
// allowing concurrent reads and writes without losing any committed mutation.
func (s *Store) Compact() error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return ErrClosed
	}
	dir := s.dir
	walPath := s.walPath
	s.mu.RUnlock()

	tmpPath := filepath.Join(dir, compactTmpName)
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	// Phase 1: capture immutable snapshot and enable delta recording.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = tmpFile.Close()
		return ErrClosed
	}
	now := s.opts.Now()
	snapshot := make([]snapshotEntry, 0, len(s.data))
	for k, e := range s.data {
		if e.isExpired(now) {
			delete(s.data, k)
			continue
		}
		// entry.value is never mutated after insertion, so referencing it is safe.
		snapshot = append(snapshot, snapshotEntry{
			key:      k,
			value:    e.value,
			hasTTL:   e.hasTTL,
			expireAt: e.expireAt,
		})
	}
	s.compacting = true
	s.deltaBuf = new(bytes.Buffer)
	s.mu.Unlock()

	abortCompaction := func() {
		s.mu.Lock()
		s.compacting = false
		s.deltaBuf = nil
		s.mu.Unlock()
		_ = tmpFile.Close()
	}

	// Phase 2: write snapshot and drain deltas without holding s.mu so reads
	// and writes proceed concurrently.
	bw := bufio.NewWriterSize(tmpFile, 64*1024)
	var encBuf []byte
	var compactedSize int64
	for _, se := range snapshot {
		frame, err := encodePutFrame(encBuf, []byte(se.key), se.value, se.hasTTL, se.expireAt)
		if err != nil {
			abortCompaction()
			return err
		}
		encBuf = frame
		if _, err := bw.Write(frame); err != nil {
			abortCompaction()
			return err
		}
		compactedSize += int64(len(frame))
	}
	if err := bw.Flush(); err != nil {
		abortCompaction()
		return err
	}
	// Pre-sync the snapshot bulk outside the write lock to keep Phase 3 brief.
	if err := tmpFile.Sync(); err != nil {
		abortCompaction()
		return err
	}

	// Drain accumulated concurrent deltas outside s.mu to keep the final pause short.
	dirty := false
	for i := 0; i < 4; i++ {
		s.mu.Lock()
		var pending *bytes.Buffer
		if s.deltaBuf != nil && s.deltaBuf.Len() > 0 {
			pending = s.deltaBuf
			s.deltaBuf = new(bytes.Buffer)
		}
		s.mu.Unlock()
		if pending == nil {
			break
		}
		if _, err := bw.Write(pending.Bytes()); err != nil {
			abortCompaction()
			return err
		}
		compactedSize += int64(pending.Len())
		dirty = true
		if pending.Len() < 64*1024 {
			break
		}
	}
	if err := bw.Flush(); err != nil {
		abortCompaction()
		return err
	}

	// Phase 3: flush final delta tail, sync, close both handles (required on
	// Windows before replacing an open file), atomically rename, and reopen.
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.deltaBuf != nil && s.deltaBuf.Len() > 0 {
		if _, err := bw.Write(s.deltaBuf.Bytes()); err != nil {
			s.compacting = false
			s.deltaBuf = nil
			_ = tmpFile.Close()
			return err
		}
		compactedSize += int64(s.deltaBuf.Len())
		dirty = true
		if err := bw.Flush(); err != nil {
			s.compacting = false
			s.deltaBuf = nil
			_ = tmpFile.Close()
			return err
		}
	}
	if dirty {
		if err := tmpFile.Sync(); err != nil {
			s.compacting = false
			s.deltaBuf = nil
			_ = tmpFile.Close()
			return err
		}
	}
	if err := tmpFile.Close(); err != nil {
		s.compacting = false
		s.deltaBuf = nil
		return err
	}

	// Close the active WAL handle before renaming over wal.log (Windows requirement).
	if s.file != nil {
		if err := s.file.Close(); err != nil {
			s.file = nil
			s.compacting = false
			s.deltaBuf = nil
			return err
		}
		s.file = nil
	}

	if err := os.Rename(tmpPath, walPath); err != nil {
		// Restore the untouched original WAL file handle.
		if rf, rerr := os.OpenFile(walPath, os.O_RDWR, 0o644); rerr == nil {
			if end, serr := rf.Seek(0, io.SeekEnd); serr == nil {
				s.file = rf
				s.walSize = end
			} else {
				_ = rf.Close()
			}
		}
		s.compacting = false
		s.deltaBuf = nil
		return err
	}
	cleanupTmp = false

	syncErr := syncDir(dir)

	nf, err := os.OpenFile(walPath, os.O_RDWR, 0o644)
	if err != nil {
		s.compacting = false
		s.deltaBuf = nil
		return err
	}
	if _, err := nf.Seek(compactedSize, io.SeekStart); err != nil {
		_ = nf.Close()
		s.compacting = false
		s.deltaBuf = nil
		return err
	}
	s.file = nf
	s.walSize = compactedSize
	s.compacting = false
	s.deltaBuf = nil

	return syncErr
}

// Close flushes and closes the Store and releases its directory lock.
// Close is safe to call multiple times and concurrently.
func (s *Store) Close() error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	s.compacting = false
	s.deltaBuf = nil

	var walErr error
	if s.file != nil {
		walErr = s.file.Close()
		s.file = nil
	}
	lockErr := releaseFileLock(s.lockFile)
	s.lockFile = nil
	unregisterActiveDir(s.lockKey)

	if walErr != nil {
		return walErr
	}
	return lockErr
}
