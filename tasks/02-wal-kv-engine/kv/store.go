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

type entry struct {
	value    []byte
	expireAt int64 // 0 means no expiration; >0 means absolute UnixNano deadline
}

var (
	activeDirsMu sync.Mutex
	activeDirs   = make(map[string]struct{})
)

func cloneBytes(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func acquireDirLock(dir string) (string, *os.File, error) {
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return "", nil, err
	}
	absDir = filepath.Clean(absDir)

	activeDirsMu.Lock()
	if _, exists := activeDirs[absDir]; exists {
		activeDirsMu.Unlock()
		return "", nil, ErrDirLocked
	}
	activeDirs[absDir] = struct{}{}
	activeDirsMu.Unlock()

	lockPath := filepath.Join(absDir, ".lock")
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		activeDirsMu.Lock()
		delete(activeDirs, absDir)
		activeDirsMu.Unlock()
		return "", nil, err
	}
	if err := lockFileExclusive(lf); err != nil {
		_ = lf.Close()
		activeDirsMu.Lock()
		delete(activeDirs, absDir)
		activeDirsMu.Unlock()
		return "", nil, ErrDirLocked
	}
	return absDir, lf, nil
}

func releaseDirLock(absDir string, lf *os.File) {
	if lf != nil {
		unlockFile(lf)
		_ = lf.Close()
	}
	activeDirsMu.Lock()
	delete(activeDirs, absDir)
	activeDirsMu.Unlock()
}

// Store is a crash-safe, concurrent WAL-backed KV storage engine.
// Lock hierarchy: compactMu -> walMu -> mu.
type Store struct {
	dir     string
	absDir  string
	walPath string
	opts    Options

	compactMu sync.Mutex
	walMu     sync.Mutex
	mu        sync.RWMutex

	file        *os.File
	lockFile    *os.File
	data        map[string]entry
	compacting  bool
	deltaFrames [][]byte
	closed      bool
}

func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	absDir, lf, err := acquireDirLock(dir)
	if err != nil {
		return nil, err
	}

	walPath := filepath.Join(absDir, "wal.log")
	_ = os.Remove(filepath.Join(absDir, "wal.log.compact.tmp"))

	data, _, err := replayWAL(walPath, opts.Now)
	if err != nil {
		releaseDirLock(absDir, lf)
		return nil, err
	}

	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		releaseDirLock(absDir, lf)
		return nil, err
	}

	return &Store{
		dir:      dir,
		absDir:   absDir,
		walPath:  walPath,
		opts:     opts,
		file:     f,
		lockFile: lf,
		data:     data,
	}, nil
}

func writeAll(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func (s *Store) applyFrame(ops []walOp) error {
	frame := encodeFrame(ops)

	s.walMu.Lock()
	defer s.walMu.Unlock()

	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}

	if err := writeAll(s.file, frame); err != nil {
		return err
	}
	if s.opts.SyncWrites {
		if err := s.file.Sync(); err != nil {
			return err
		}
	}

	s.mu.Lock()
	for _, op := range ops {
		k := string(op.key)
		switch op.typ {
		case walOpPut:
			s.data[k] = entry{
				value:    op.value,
				expireAt: op.expireAt,
			}
		case walOpDelete:
			delete(s.data, k)
		}
	}
	if s.compacting {
		s.deltaFrames = append(s.deltaFrames, frame)
	}
	s.mu.Unlock()
	return nil
}

func (s *Store) Put(key, value []byte) error {
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	return s.applyFrame([]walOp{{
		typ:      walOpPut,
		expireAt: 0,
		key:      cloneBytes(key),
		value:    cloneBytes(value),
	}})
}

func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	expireAt := s.opts.Now().Add(ttl).UnixNano()
	return s.applyFrame([]walOp{{
		typ:      walOpPut,
		expireAt: expireAt,
		key:      cloneBytes(key),
		value:    cloneBytes(value),
	}})
}

func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	ent, ok := s.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	if ent.expireAt != 0 && s.opts.Now().UnixNano() >= ent.expireAt {
		return nil, ErrNotFound
	}
	return cloneBytes(ent.value), nil
}

func (s *Store) Delete(key []byte) error {
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	return s.applyFrame([]walOp{{
		typ: walOpDelete,
		key: cloneBytes(key),
	}})
}

func (s *Store) Batch(ops []BatchOp) error {
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if len(ops) == 0 {
		return nil
	}

	now := s.opts.Now()
	wops := make([]walOp, 0, len(ops))
	for _, op := range ops {
		if len(op.Key) == 0 {
			return ErrEmptyKey
		}
		switch op.Type {
		case OpPut:
			if op.TTL < 0 {
				return ErrInvalidTTL
			}
			var expireAt int64
			if op.TTL > 0 {
				expireAt = now.Add(op.TTL).UnixNano()
			}
			wops = append(wops, walOp{
				typ:      walOpPut,
				expireAt: expireAt,
				key:      cloneBytes(op.Key),
				value:    cloneBytes(op.Value),
			})
		case OpDelete:
			wops = append(wops, walOp{
				typ: walOpDelete,
				key: cloneBytes(op.Key),
			})
		default:
			return fmt.Errorf("kv: unknown batch op type %d", op.Type)
		}
	}

	return s.applyFrame(wops)
}

func (s *Store) Scan(prefix []byte) ([]KV, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	nowNano := s.opts.Now().UnixNano()
	out := make([]KV, 0)
	for k, ent := range s.data {
		if ent.expireAt != 0 && nowNano >= ent.expireAt {
			continue
		}
		kb := []byte(k)
		if len(prefix) == 0 || bytes.HasPrefix(kb, prefix) {
			out = append(out, KV{
				Key:   kb,
				Value: cloneBytes(ent.value),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

func (s *Store) Compact() error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	s.walMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.walMu.Unlock()
		return ErrClosed
	}

	nowNano := s.opts.Now().UnixNano()
	snapshot := make([]walOp, 0, len(s.data))
	for k, ent := range s.data {
		if ent.expireAt != 0 && nowNano >= ent.expireAt {
			delete(s.data, k)
			continue
		}
		snapshot = append(snapshot, walOp{
			typ:      walOpPut,
			expireAt: ent.expireAt,
			key:      []byte(k),
			value:    cloneBytes(ent.value),
		})
	}
	s.compacting = true
	s.deltaFrames = nil
	s.mu.Unlock()
	s.walMu.Unlock()

	cleanupCompacting := func() {
		s.walMu.Lock()
		s.mu.Lock()
		s.compacting = false
		s.deltaFrames = nil
		s.mu.Unlock()
		s.walMu.Unlock()
	}

	tmpPath := filepath.Join(s.absDir, "wal.log.compact.tmp")
	tf, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		cleanupCompacting()
		return err
	}

	// Write snapshot frames outside locks so concurrent reads/writes proceed freely.
	for _, op := range snapshot {
		if err := writeAll(tf, encodeFrame([]walOp{op})); err != nil {
			_ = tf.Close()
			_ = os.Remove(tmpPath)
			cleanupCompacting()
			return err
		}
	}

	// Catch up with delta frames recorded during snapshot write and atomically swap wal.log.
	s.walMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.compacting = false
		s.deltaFrames = nil
		s.mu.Unlock()
		s.walMu.Unlock()
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		return ErrClosed
	}
	deltas := s.deltaFrames
	s.deltaFrames = nil
	s.mu.Unlock()

	for _, frame := range deltas {
		if err := writeAll(tf, frame); err != nil {
			_ = tf.Close()
			_ = os.Remove(tmpPath)
			s.mu.Lock()
			s.compacting = false
			s.mu.Unlock()
			s.walMu.Unlock()
			return err
		}
	}
	if err := tf.Sync(); err != nil {
		_ = tf.Close()
		_ = os.Remove(tmpPath)
		s.mu.Lock()
		s.compacting = false
		s.mu.Unlock()
		s.walMu.Unlock()
		return err
	}
	if err := tf.Close(); err != nil {
		_ = os.Remove(tmpPath)
		s.mu.Lock()
		s.compacting = false
		s.mu.Unlock()
		s.walMu.Unlock()
		return err
	}

	_ = s.file.Sync()
	_ = s.file.Close()
	if err := os.Rename(tmpPath, s.walPath); err != nil {
		_ = os.Remove(tmpPath)
		reopened, reopenErr := os.OpenFile(s.walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
		if reopenErr == nil {
			s.file = reopened
		}
		s.mu.Lock()
		s.compacting = false
		s.mu.Unlock()
		s.walMu.Unlock()
		return err
	}

	reopened, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		s.mu.Lock()
		s.compacting = false
		s.closed = true
		s.mu.Unlock()
		s.walMu.Unlock()
		return err
	}
	s.file = reopened
	s.mu.Lock()
	s.compacting = false
	s.mu.Unlock()
	s.walMu.Unlock()
	return nil
}

func (s *Store) Close() error {
	s.walMu.Lock()
	defer s.walMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	f := s.file
	s.file = nil
	lf := s.lockFile
	s.lockFile = nil
	absDir := s.absDir
	s.mu.Unlock()

	var closeErr error
	if f != nil {
		_ = f.Sync()
		closeErr = f.Close()
	}
	releaseDirLock(absDir, lf)
	return closeErr
}
