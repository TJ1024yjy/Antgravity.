package kv

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

type entry struct {
	value        []byte // immutable after creation
	hasTTL       bool
	expireAtNano int64
}

func (e entry) isExpired(nowNano int64) bool {
	return e.hasTTL && nowNano >= e.expireAtNano
}

func cloneBytes(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// Store is a crash-safe, concurrent, binary-WAL-backed embedded KV storage engine.
//
// Lock ordering (strictly enforced to prevent deadlocks):
//
//	compactMu -> writeMu -> mu
type Store struct {
	dir  string
	opts Options
	lock *dirLock

	compactMu sync.Mutex // serializes Compact() and Close()
	writeMu   sync.Mutex // serializes WAL file writes and file swaps
	mu        sync.RWMutex

	file        *os.File
	walOffset   int64
	data        map[string]entry
	closed      bool
	compacting  bool
	deltaFrames []byte

	stopCh chan struct{}
	wg     sync.WaitGroup
}

// Open opens or creates a Store backed by dir/wal.log.
func Open(dir string, opts Options) (*Store, error) {
	useDefaultClock := opts.Now == nil
	if useDefaultClock {
		opts.Now = time.Now
	}

	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	lock, err := acquireDirLock(dir)
	if err != nil {
		return nil, err
	}

	// Clean up any leftover temp compaction artifact from a previous crash.
	_ = os.Remove(filepath.Join(dir, "wal.log.compact.tmp"))

	walPath := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		_ = lock.release()
		return nil, err
	}

	data := make(map[string]entry)
	applyRec := func(rec walRecord) {
		switch rec.recType {
		case recPut:
			data[rec.keyStr] = entry{
				value:        rec.value,
				hasTTL:       rec.hasTTL,
				expireAtNano: rec.expireAtNano,
			}
		case recDelete:
			delete(data, rec.keyStr)
		case recBatch:
			for _, op := range rec.batchOps {
				if op.opType == OpPut {
					data[op.keyStr] = entry{
						value:        op.value,
						hasTTL:       op.hasTTL,
						expireAtNano: op.expireAtNano,
					}
				} else {
					delete(data, op.keyStr)
				}
			}
		}
	}

	lastValidOffset, truncated, err := replayWAL(f, applyRec)
	if err != nil {
		_ = f.Close()
		_ = lock.release()
		return nil, err
	}

	if truncated {
		if err := f.Truncate(lastValidOffset); err != nil {
			_ = f.Close()
			_ = lock.release()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = lock.release()
			return nil, err
		}
	}

	if _, err := f.Seek(lastValidOffset, io.SeekStart); err != nil {
		_ = f.Close()
		_ = lock.release()
		return nil, err
	}

	// Purge entries that have already expired according to the current clock.
	nowNano := opts.Now().UnixNano()
	for k, e := range data {
		if e.isExpired(nowNano) {
			delete(data, k)
		}
	}

	s := &Store{
		dir:       dir,
		opts:      opts,
		lock:      lock,
		file:      f,
		walOffset: lastValidOffset,
		data:      data,
	}

	// Only spawn the background active TTL sweeper when using the concurrency-safe
	// default time.Now clock; custom test clocks may not be safe for concurrent use.
	if useDefaultClock {
		stopCh := make(chan struct{})
		s.stopCh = stopCh
		s.wg.Add(1)
		go s.ttlSweeper(stopCh)
	}

	return s, nil
}

func (s *Store) ttlSweeper(stopCh <-chan struct{}) {
	defer s.wg.Done()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-stopCh:
			return
		case <-ticker.C:
			s.sweepExpired()
		}
	}
}

func (s *Store) sweepExpired() {
	nowNano := s.opts.Now().UnixNano()

	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return
	}
	var expired []string
	for k, e := range s.data {
		if e.isExpired(nowNano) {
			expired = append(expired, k)
		}
	}
	s.mu.RUnlock()

	if len(expired) == 0 {
		return
	}

	s.mu.Lock()
	if !s.closed {
		for _, k := range expired {
			if cur, ok := s.data[k]; ok && cur.isExpired(nowNano) {
				delete(s.data, k)
			}
		}
	}
	s.mu.Unlock()
}

func (s *Store) appendFrameLocked(frame []byte) error {
	if _, err := writeFull(s.file, frame); err != nil {
		_ = s.file.Truncate(s.walOffset)
		_, _ = s.file.Seek(s.walOffset, io.SeekStart)
		return err
	}
	if s.opts.SyncWrites {
		if err := s.file.Sync(); err != nil {
			return err
		}
	}
	s.walOffset += int64(len(frame))
	return nil
}

// Put stores key/value with no expiration (clearing any previous TTL on key).
func (s *Store) Put(key, value []byte) error {
	return s.putInternal(key, value, false, 0)
}

// PutWithTTL stores key/value with a positive TTL computed as an absolute expiration timestamp.
func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	return s.putInternal(key, value, true, ttl)
}

func (s *Store) putInternal(key, value []byte, hasTTL bool, ttl time.Duration) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}

	if hasTTL && ttl <= 0 {
		return ErrInvalidTTL
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if err := checkPayloadBounds(17 + len(key) + len(value)); err != nil {
		return err
	}

	var expireAtNano int64
	if hasTTL {
		expireAtNano = s.opts.Now().Add(ttl).UnixNano()
	}

	keyStr := string(key)
	valCopy := cloneBytes(value)
	frame := encodePutFrame([]byte(keyStr), valCopy, hasTTL, expireAtNano)

	if err := s.appendFrameLocked(frame); err != nil {
		return err
	}

	s.mu.Lock()
	s.data[keyStr] = entry{
		value:        valCopy,
		hasTTL:       hasTTL,
		expireAtNano: expireAtNano,
	}
	if s.compacting {
		s.deltaFrames = append(s.deltaFrames, frame...)
	}
	s.mu.Unlock()
	return nil
}

// Get returns a defensive copy of the value for key, or ErrNotFound if absent or expired.
func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrClosed
	}
	if len(key) == 0 {
		s.mu.RUnlock()
		return nil, ErrEmptyKey
	}
	keyStr := string(key)
	e, ok := s.data[keyStr]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrNotFound
	}
	if e.hasTTL {
		nowNano := s.opts.Now().UnixNano()
		if e.isExpired(nowNano) {
			s.mu.RUnlock()
			// Lazy cleanup of expired key under write lock if still expired.
			s.mu.Lock()
			if !s.closed {
				if cur, exists := s.data[keyStr]; exists && cur.isExpired(nowNano) {
					delete(s.data, keyStr)
				}
			}
			s.mu.Unlock()
			return nil, ErrNotFound
		}
	}
	val := cloneBytes(e.value)
	s.mu.RUnlock()
	return val, nil
}

// Delete removes key and appends a durable tombstone record to the WAL.
func (s *Store) Delete(key []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if err := checkPayloadBounds(4 + len(key)); err != nil {
		return err
	}

	keyStr := string(key)
	frame := encodeDeleteFrame([]byte(keyStr))

	if err := s.appendFrameLocked(frame); err != nil {
		return err
	}

	s.mu.Lock()
	delete(s.data, keyStr)
	if s.compacting {
		s.deltaFrames = append(s.deltaFrames, frame...)
	}
	s.mu.Unlock()
	return nil
}

// Batch executes ops atomically in memory and as a single atomic CRC32-protected WAL frame.
func (s *Store) Batch(ops []BatchOp) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if len(ops) == 0 {
		return nil
	}

	// Validate every operation before mutating state or writing WAL.
	payloadSize := 4
	for i := range ops {
		op := ops[i]
		if len(op.Key) == 0 {
			return ErrEmptyKey
		}
		payloadSize++
		switch op.Type {
		case OpPut:
			if op.TTL < 0 {
				return ErrInvalidTTL
			}
			payloadSize += 17 + len(op.Key) + len(op.Value)
		case OpDelete:
			payloadSize += 4 + len(op.Key)
		default:
			return fmt.Errorf("kv: invalid batch op type %d", op.Type)
		}
	}
	if err := checkPayloadBounds(payloadSize); err != nil {
		return err
	}

	now := s.opts.Now()
	prepared := make([]walBatchOp, len(ops))
	for i := range ops {
		op := ops[i]
		keyStr := string(op.Key)
		if op.Type == OpPut {
			var hasTTL bool
			var expireAtNano int64
			if op.TTL > 0 {
				hasTTL = true
				expireAtNano = now.Add(op.TTL).UnixNano()
			}
			prepared[i] = walBatchOp{
				opType:       OpPut,
				keyStr:       keyStr,
				keyBytes:     []byte(keyStr),
				value:        cloneBytes(op.Value),
				hasTTL:       hasTTL,
				expireAtNano: expireAtNano,
			}
		} else {
			prepared[i] = walBatchOp{
				opType:   OpDelete,
				keyStr:   keyStr,
				keyBytes: []byte(keyStr),
			}
		}
	}

	frame := encodeBatchFrame(prepared)
	if err := s.appendFrameLocked(frame); err != nil {
		return err
	}

	s.mu.Lock()
	for _, p := range prepared {
		if p.opType == OpPut {
			s.data[p.keyStr] = entry{
				value:        p.value,
				hasTTL:       p.hasTTL,
				expireAtNano: p.expireAtNano,
			}
		} else {
			delete(s.data, p.keyStr)
		}
	}
	if s.compacting {
		s.deltaFrames = append(s.deltaFrames, frame...)
	}
	s.mu.Unlock()
	return nil
}

// Scan returns a consistent, lexicographically sorted snapshot of all live, non-expired
// key-value pairs whose key starts with prefix (or all live keys when prefix is empty).
func (s *Store) Scan(prefix []byte) ([]KV, error) {
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, ErrClosed
	}
	nowNano := s.opts.Now().UnixNano()
	prefixStr := string(prefix)
	out := make([]KV, 0)
	var expiredKeys []string

	for k, e := range s.data {
		if e.isExpired(nowNano) {
			expiredKeys = append(expiredKeys, k)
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

	if len(expiredKeys) > 0 {
		s.mu.Lock()
		if !s.closed {
			for _, k := range expiredKeys {
				if cur, exists := s.data[k]; exists && cur.isExpired(nowNano) {
					delete(s.data, k)
				}
			}
		}
		s.mu.Unlock()
	}

	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

func openWALForAppend(walPath string, offset int64) (*os.File, error) {
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// Compact rewrites dir/wal.log online with only live, non-expired entries while
// allowing concurrent reads and writes without losing any in-flight committed writes.
func (s *Store) Compact() error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	// Phase 1: Take an in-memory snapshot and activate delta frame recording.
	s.writeMu.Lock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.writeMu.Unlock()
		return ErrClosed
	}

	nowNano := s.opts.Now().UnixNano()
	type snapItem struct {
		key string
		ent entry
	}
	snapshot := make([]snapItem, 0, len(s.data))
	for k, e := range s.data {
		if e.isExpired(nowNano) {
			delete(s.data, k)
			continue
		}
		snapshot = append(snapshot, snapItem{key: k, ent: e})
	}
	s.compacting = true
	s.deltaFrames = nil
	s.mu.Unlock()
	s.writeMu.Unlock()

	tmpPath := filepath.Join(s.dir, "wal.log.compact.tmp")
	var tmpFile *os.File
	succeeded := false
	defer func() {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if !succeeded {
			_ = os.Remove(tmpPath)
			s.mu.Lock()
			s.compacting = false
			s.deltaFrames = nil
			s.mu.Unlock()
		}
	}()

	// Phase 2: Write snapshot to temp file lock-free while reads & writes continue.
	var err error
	tmpFile, err = os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}

	bw := bufio.NewWriterSize(tmpFile, 64*1024)
	var writtenBytes int64
	for _, item := range snapshot {
		frame := encodePutFrame([]byte(item.key), item.ent.value, item.ent.hasTTL, item.ent.expireAtNano)
		n, err := bw.Write(frame)
		if err != nil {
			return err
		}
		writtenBytes += int64(n)
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		return err
	}

	// Drain in-flight concurrent deltas while writers remain unblocked.
	for i := 0; i < 3; i++ {
		s.mu.Lock()
		delta := s.deltaFrames
		s.deltaFrames = nil
		s.mu.Unlock()

		if len(delta) == 0 {
			break
		}
		n, err := bw.Write(delta)
		if err != nil {
			return err
		}
		writtenBytes += int64(n)
		if err := bw.Flush(); err != nil {
			return err
		}
		if err := tmpFile.Sync(); err != nil {
			return err
		}
		if len(delta) < 16*1024 {
			break
		}
	}

	// Phase 3: Pause new writers briefly to flush final deltas, verify, sync, and swap.
	// Readers (Get/Scan) remain unblocked throughout disk I/O and rename.
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.compacting = false
		s.deltaFrames = nil
		s.mu.Unlock()
		return ErrClosed
	}
	tailDelta := s.deltaFrames
	s.deltaFrames = nil
	s.mu.Unlock()

	if len(tailDelta) > 0 {
		n, err := bw.Write(tailDelta)
		if err != nil {
			return err
		}
		writtenBytes += int64(n)
		if err := bw.Flush(); err != nil {
			return err
		}
	}

	if err := tmpFile.Sync(); err != nil {
		return err
	}

	if err := verifyWALFile(tmpFile, writtenBytes); err != nil {
		return fmt.Errorf("kv: compacted wal verification failed: %w", err)
	}

	if err := tmpFile.Close(); err != nil {
		tmpFile = nil
		return err
	}
	tmpFile = nil

	walPath := filepath.Join(s.dir, "wal.log")

	// Close active WAL file before renaming so replacement works cleanly on
	// both Windows and Unix/Linux.
	if err := s.file.Close(); err != nil {
		if rf, rerr := openWALForAppend(walPath, s.walOffset); rerr == nil {
			s.file = rf
		}
		return err
	}

	if err := os.Rename(tmpPath, walPath); err != nil {
		if rf, rerr := openWALForAppend(walPath, s.walOffset); rerr == nil {
			s.file = rf
		}
		return err
	}

	newFile, err := openWALForAppend(walPath, writtenBytes)
	if err != nil {
		return err
	}
	s.file = newFile
	s.walOffset = writtenBytes

	syncErr := syncDir(s.dir)

	s.mu.Lock()
	s.compacting = false
	s.deltaFrames = nil
	s.mu.Unlock()
	succeeded = true
	return syncErr
}

// Close flushes, closes the WAL, stops background workers, and releases the directory lock.
// Calling Close multiple times is safe and idempotent.
func (s *Store) Close() error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	fileToClose := s.file
	s.file = nil
	stopCh := s.stopCh
	s.stopCh = nil
	s.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
		s.wg.Wait()
	}

	var firstErr error
	if fileToClose != nil {
		if err := fileToClose.Close(); err != nil {
			firstErr = err
		}
	}
	if err := s.lock.release(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}
