package kv

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

const walFileName = "wal.log"

const (
	opPut    byte = 1
	opDelete byte = 2
)

// walEntry is one operation inside a WAL frame.
type walEntry struct {
	typ      byte
	key      []byte
	value    []byte
	expireAt int64 // UnixNano; 0 means never expires
}

// entryState is the in-memory state of a live key.
type entryState struct {
	value    []byte
	expireAt int64
}

// Store is a crash-safe, concurrency-safe WAL-backed KV engine.
type Store struct {
	mu       sync.RWMutex
	dir      string
	opts     Options
	file     *os.File
	lockFile *os.File
	data     map[string]entryState
	closed   bool
}

var (
	regMu    sync.Mutex
	registry = make(map[string]struct{})
)

func acquireRegistry(absDir string) bool {
	regMu.Lock()
	defer regMu.Unlock()
	if _, busy := registry[absDir]; busy {
		return false
	}
	registry[absDir] = struct{}{}
	return true
}

func releaseRegistry(absDir string) {
	regMu.Lock()
	defer regMu.Unlock()
	delete(registry, absDir)
}

func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if !acquireRegistry(absDir) {
		return nil, ErrDirLocked
	}
	s, err := openStore(absDir, opts)
	if err != nil {
		releaseRegistry(absDir)
		return nil, err
	}
	return s, nil
}

func openStore(absDir string, opts Options) (*Store, error) {
	if err := os.MkdirAll(absDir, 0o755); err != nil {
		return nil, err
	}

	lockPath := filepath.Join(absDir, "kv.lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := lockFileExclusive(lf); err != nil {
		_ = lf.Close()
		return nil, ErrDirLocked
	}

	walPath := filepath.Join(absDir, walFileName)
	// NOTE: deliberately NOT opened with O_APPEND: on Windows an
	// append-only handle lacks FILE_WRITE_DATA and cannot be Truncate()d
	// during tail recovery. All writes are serialized under s.mu, so the
	// file offset is managed explicitly (seek to end after open/replay).
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		_ = unlockFileExclusive(lf)
		_ = lf.Close()
		return nil, err
	}

	s := &Store{
		dir:      absDir,
		opts:     opts,
		file:     f,
		lockFile: lf,
		data:     make(map[string]entryState),
	}
	if err := s.replay(walPath); err != nil {
		_ = f.Close()
		_ = unlockFileExclusive(lf)
		_ = lf.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		_ = unlockFileExclusive(lf)
		_ = lf.Close()
		return nil, err
	}
	return s, nil
}

// replay rebuilds in-memory state from wal.log, applying crash-recovery
// rules: tail torn writes are silently truncated, mid-log corruption is
// reported as ErrCorruptedWAL.
func (s *Store) replay(walPath string) error {
	raw, err := os.ReadFile(walPath)
	if err != nil {
		return err
	}
	now := s.nowNano()
	off := 0
	for off < len(raw) {
		entries, next, derr := decodeFrame(raw[off:])
		if derr != nil {
			// Distinguish tail damage from mid-log corruption: if any
			// fully valid frame exists later in the file, the damage is
			// in the middle and the WAL must be rejected.
			if validFrameExistsAfter(raw, off+1) {
				return fmt.Errorf("%w: corruption at offset %d with valid frames after it", ErrCorruptedWAL, off)
			}
			// Tail torn write / trailing garbage: truncate to the last
			// fully committed frame boundary.
			if err := s.file.Truncate(int64(off)); err != nil {
				return err
			}
			break
		}
		for _, e := range entries {
			s.applyEntry(e, now)
		}
		off += next
	}
	return nil
}

func (s *Store) applyEntry(e walEntry, now int64) {
	switch e.typ {
	case opPut:
		if e.expireAt != 0 && e.expireAt <= now {
			// Already expired at recovery time: treat as never written.
			return
		}
		s.data[string(e.key)] = entryState{value: cloneBytes(e.value), expireAt: e.expireAt}
	case opDelete:
		delete(s.data, string(e.key))
	}
}

func (s *Store) nowNano() int64 {
	return s.opts.Now().UnixNano()
}

func cloneBytes(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// appendFrame encodes entries as a single CRC-guarded frame and appends
// it to the active WAL. Callers must hold s.mu (write lock).
func (s *Store) appendFrame(entries []walEntry) error {
	frame := encodeFrame(entries)
	if _, err := s.file.Write(frame); err != nil {
		return err
	}
	if s.opts.SyncWrites {
		return s.file.Sync()
	}
	return nil
}

func (s *Store) Put(key, value []byte) error {
	return s.put(key, value, 0)
}

func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	return s.put(key, value, s.nowNano()+int64(ttl))
}

func (s *Store) put(key, value []byte, expireAt int64) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	err := s.appendFrame([]walEntry{{typ: opPut, key: key, value: value, expireAt: expireAt}})
	if err != nil {
		return err
	}
	s.data[string(key)] = entryState{value: cloneBytes(value), expireAt: expireAt}
	return nil
}

func (s *Store) Delete(key []byte) error {
	if len(key) == 0 {
		return ErrEmptyKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if err := s.appendFrame([]walEntry{{typ: opDelete, key: key}}); err != nil {
		return err
	}
	delete(s.data, string(key))
	return nil
}

func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	st, ok := s.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	if st.expireAt != 0 && st.expireAt <= s.nowNano() {
		return nil, ErrNotFound
	}
	return cloneBytes(st.value), nil
}

// Batch applies ops as a single atomic WAL frame. Validation happens
// before any side effect; concurrent readers never observe partial state.
func (s *Store) Batch(ops []BatchOp) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(ops) == 0 {
		return nil
	}
	// Validate everything before writing anything.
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
			exp := int64(0)
			if op.TTL > 0 {
				exp = s.nowNano() + int64(op.TTL)
			}
			entries = append(entries, walEntry{typ: opPut, key: op.Key, value: op.Value, expireAt: exp})
		case OpDelete:
			if len(op.Key) == 0 {
				return ErrEmptyKey
			}
			entries = append(entries, walEntry{typ: opDelete, key: op.Key})
		default:
			return fmt.Errorf("kv: invalid batch op type %d", op.Type)
		}
	}
	if err := s.appendFrame(entries); err != nil {
		return err
	}
	for _, e := range entries {
		s.applyEntry(e, s.nowNano())
	}
	return nil
}

func (s *Store) Scan(prefix []byte) ([]KV, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	now := s.nowNano()
	out := make([]KV, 0, len(s.data))
	for k, st := range s.data {
		if st.expireAt != 0 && st.expireAt <= now {
			continue
		}
		if !bytes.HasPrefix([]byte(k), prefix) {
			continue
		}
		out = append(out, KV{Key: []byte(k), Value: cloneBytes(st.value)})
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

// Compact rewrites wal.log with only the live, unexpired key-value state.
// It holds the write lock for the whole snapshot->sync->rename->swap
// sequence, so writes committed concurrently are never lost: writers
// queue behind the swap and land in the fresh WAL.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	now := s.nowNano()

	tmpPath := filepath.Join(s.dir, walFileName+".compact.tmp")
	tf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	writeErr := func() error {
		for k, st := range s.data {
			if st.expireAt != 0 && st.expireAt <= now {
				continue
			}
			frame := encodeFrame([]walEntry{{typ: opPut, key: []byte(k), value: st.value, expireAt: st.expireAt}})
			if _, err := tf.Write(frame); err != nil {
				return err
			}
		}
		return tf.Sync()
	}()
	closeErr := tf.Close()
	if writeErr != nil {
		_ = os.Remove(tmpPath)
		return writeErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpPath)
		return closeErr
	}

	walPath := filepath.Join(s.dir, walFileName)
	// Close the active handle BEFORE the rename: on Windows a file cannot
	// be replaced while an open (non-FILE_SHARE_DELETE) handle exists on
	// it. This is safe because all writers hold s.mu and land either in
	// the old log (already included in the snapshot) or in the fresh WAL.
	if err := s.file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, walPath); err != nil {
		// Best-effort: reopen the old WAL so the store stays usable.
		if of, oerr := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644); oerr == nil {
			s.file = of
			_, _ = of.Seek(0, io.SeekEnd)
		}
		_ = os.Remove(tmpPath)
		return err
	}
	nf, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if _, err := nf.Seek(0, io.SeekEnd); err != nil {
		_ = nf.Close()
		return err
	}
	s.file = nf
	return nil
}

// Close is idempotent. After Close, all read/write/compact methods
// return ErrClosed and the directory lock is released.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	err := s.file.Close()
	s.mu.Unlock()

	if s.lockFile != nil {
		_ = unlockFileExclusive(s.lockFile)
		_ = s.lockFile.Close()
	}
	releaseRegistry(s.dir)
	return err
}
