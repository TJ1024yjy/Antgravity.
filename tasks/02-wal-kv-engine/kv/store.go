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

// Store is a concurrency-safe embedded KV engine with binary CRC-framed WAL,
// atomic batch records, absolute TTL timestamps and online compaction.
type Store struct {
	dir      string
	walPath  string
	lockPath string
	opts     Options

	mu       sync.RWMutex
	file     *os.File
	lockFile *os.File
	data     map[string]storedEntry
	closed   bool
}

// Open opens or recovers a KV store in dir.
func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	absDir, err := filepath.Abs(dir)
	if err != nil {
		absDir = dir
	}
	lockPath := filepath.Join(absDir, ".lock")
	lockFile, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := lockDirectoryFile(lockFile); err != nil {
		_ = lockFile.Close()
		return nil, fmt.Errorf("%w: %v", ErrDirLocked, err)
	}

	walPath := filepath.Join(dir, "wal.log")
	s := &Store{
		dir:      dir,
		walPath:  walPath,
		lockPath: lockPath,
		opts:     opts,
		lockFile: lockFile,
		data:     make(map[string]storedEntry),
	}

	// 恢复阶段不持有 WAL 写句柄，避免部分平台不允许截断已以 append 模式打开的文件。
	if err := s.recoverWAL(); err != nil {
		unlockDirectoryFile(lockFile)
		_ = lockFile.Close()
		return nil, err
	}

	file, err := os.OpenFile(
		walPath,
		os.O_CREATE|os.O_RDWR|os.O_APPEND,
		0o644,
	)
	if err != nil {
		unlockDirectoryFile(lockFile)
		_ = lockFile.Close()
		return nil, err
	}
	s.file = file
	return s, nil
}

func (s *Store) recoverWAL() error {
	raw, err := os.ReadFile(s.walPath)
	if err != nil {
		if os.IsNotExist(err) {
			s.data = make(map[string]storedEntry)
			return nil
		}
		return err
	}

	data := make(map[string]storedEntry)
	validEnd, err := replayWALBytes(raw, data)
	if err != nil {
		return err
	}

	if validEnd < int64(len(raw)) {
		// 尾部半写/垃圾：截断到最后一条完整且 CRC 合法的记录。
		if err := os.Truncate(s.walPath, validEnd); err != nil {
			return fmt.Errorf("kv: truncate torn wal tail: %w", err)
		}
		if s.opts.SyncWrites {
			if file, syncErr := os.OpenFile(s.walPath, os.O_RDWR, 0o644); syncErr == nil {
				_ = file.Sync()
				_ = file.Close()
			}
		}
	}

	s.data = data
	return nil
}

func replayWALBytes(raw []byte, data map[string]storedEntry) (int64, error) {
	offset := 0
	var lastGoodEnd int64

	for offset < len(raw) {
		end, ok := validFrameAt(raw, offset)
		if !ok {
			// 如果损坏点之后还能找到完整合法帧，说明不是文件末尾半写，
			// 而是中间位翻转/损坏，必须显式报错而不是静默截断。
			if findValidFrameAfter(raw, offset+1) {
				return lastGoodEnd, fmt.Errorf(
					"%w: invalid frame at offset %d",
					ErrCorruptedWAL,
					offset,
				)
			}
			break
		}

		payloadStart := offset + frameHeaderSize
		if err := applyPayload(data, raw[payloadStart:end]); err != nil {
			return lastGoodEnd, fmt.Errorf("%w: %v", ErrCorruptedWAL, err)
		}

		offset = end
		lastGoodEnd = int64(end)
	}

	return lastGoodEnd, nil
}

func (s *Store) isExpired(entry storedEntry, now time.Time) bool {
	return entry.expireAt != 0 && entry.expireAt <= now.UnixNano()
}

func (s *Store) writeFrameLocked(payload []byte) error {
	frame := encodeFrame(payload)
	if _, err := s.file.Write(frame); err != nil {
		return err
	}
	if s.opts.SyncWrites {
		if err := s.file.Sync(); err != nil {
			return err
		}
	}
	return nil
}

// Put stores a non-expiring value.
func (s *Store) Put(key, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}

	keyCopy := cloneBytes(key)
	valueCopy := cloneBytes(value)
	payload := encodePut(keyCopy, valueCopy, 0)
	if err := s.writeFrameLocked(payload); err != nil {
		return err
	}

	s.data[string(keyCopy)] = storedEntry{value: valueCopy}
	return nil
}

// PutWithTTL stores a value with an absolute expiration deadline.
func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if ttl <= 0 {
		return ErrInvalidTTL
	}

	keyCopy := cloneBytes(key)
	valueCopy := cloneBytes(value)
	expireAt := s.opts.Now().Add(ttl).UnixNano()
	payload := encodePut(keyCopy, valueCopy, expireAt)
	if err := s.writeFrameLocked(payload); err != nil {
		return err
	}

	s.data[string(keyCopy)] = storedEntry{
		value:    valueCopy,
		expireAt: expireAt,
	}
	return nil
}

// Get returns a defensive copy of a live value.
func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return nil, ErrClosed
	}
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}

	entry, ok := s.data[string(key)]
	if !ok || s.isExpired(entry, s.opts.Now()) {
		return nil, ErrNotFound
	}
	return cloneBytes(entry.value), nil
}

// Delete writes a tombstone and removes the key from memory.
func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}

	keyCopy := cloneBytes(key)
	payload := encodeDelete(keyCopy)
	if err := s.writeFrameLocked(payload); err != nil {
		return err
	}

	delete(s.data, string(keyCopy))
	return nil
}

// Batch atomically validates, persists and applies a group of operations.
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
	decoded := make([]decodedOp, len(ops))
	for i, op := range ops {
		if len(op.Key) == 0 {
			return ErrEmptyKey
		}
		if op.Type == OpPut && op.TTL < 0 {
			return ErrInvalidTTL
		}
		if op.Type != OpPut && op.Type != OpDelete {
			return fmt.Errorf("kv: invalid batch operation type: %d", op.Type)
		}

		decoded[i] = decodedOp{
			typ: op.Type,
			key: cloneBytes(op.Key),
		}

		if op.Type == OpPut {
			decoded[i].value = cloneBytes(op.Value)
			if op.TTL > 0 {
				decoded[i].expireAt = now.Add(op.TTL).UnixNano()
			}
		}
	}

	// 整批只有一个 payload/CRC 帧；半写崩溃时恢复层会截断该尾部帧。
	payload := encodeBatch(decoded)
	if err := s.writeFrameLocked(payload); err != nil {
		return err
	}

	for _, op := range decoded {
		switch op.typ {
		case OpPut:
			s.data[string(op.key)] = storedEntry{
				value:    op.value,
				expireAt: op.expireAt,
			}
		case OpDelete:
			delete(s.data, string(op.key))
		}
	}
	return nil
}

// Scan returns live key/value pairs with the given prefix in key order.
func (s *Store) Scan(prefix []byte) ([]KV, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	if s.closed {
		return nil, ErrClosed
	}

	now := s.opts.Now()
	keys := make([]string, 0, len(s.data))
	for key, entry := range s.data {
		if s.isExpired(entry, now) {
			continue
		}
		if bytes.HasPrefix([]byte(key), prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	items := make([]KV, 0, len(keys))
	for _, key := range keys {
		entry := s.data[key]
		items = append(items, KV{
			Key:   []byte(key),
			Value: cloneBytes(entry.value),
		})
	}
	return items, nil
}

// Compact replaces the append-only WAL with a clean snapshot of live entries.
// Write lock is held across file replacement, so concurrent committed writes
// cannot fall between snapshot and rename and be lost.
func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrClosed
	}

	now := s.opts.Now()
	keys := make([]string, 0, len(s.data))
	for key, entry := range s.data {
		if !s.isExpired(entry, now) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	tempFile, err := os.CreateTemp(s.dir, "wal.compact.*.tmp")
	if err != nil {
		return err
	}
	tempPath := tempFile.Name()
	cleanupTemp := true
	defer func() {
		if cleanupTemp {
			_ = os.Remove(tempPath)
		}
	}()

	for _, key := range keys {
		entry := s.data[key]
		payload := encodePut([]byte(key), entry.value, entry.expireAt)
		if _, err := tempFile.Write(encodeFrame(payload)); err != nil {
			_ = tempFile.Close()
			return err
		}
	}
	if err := tempFile.Sync(); err != nil {
		_ = tempFile.Close()
		return err
	}
	if err := tempFile.Close(); err != nil {
		return err
	}

	// Windows cannot rename over an open file, so close the old WAL first.
	if err := s.file.Close(); err != nil {
		return err
	}
	s.file = nil

	if err := os.Rename(tempPath, s.walPath); err != nil {
		// Best-effort reopen the untouched old WAL so the store remains usable.
		file, reopenErr := os.OpenFile(
			s.walPath,
			os.O_CREATE|os.O_RDWR|os.O_APPEND,
			0o644,
		)
		if reopenErr == nil {
			s.file = file
		} else {
			s.closed = true
		}
		return err
	}
	cleanupTemp = false

	// Best-effort directory fsync makes the rename durable where supported.
	if dir, err := os.Open(s.dir); err == nil {
		_ = dir.Sync()
		_ = dir.Close()
	}

	file, err := os.OpenFile(
		s.walPath,
		os.O_CREATE|os.O_RDWR|os.O_APPEND,
		0o644,
	)
	if err != nil {
		s.closed = true
		return err
	}
	s.file = file
	return nil
}

// Close releases the WAL and directory lock. It is idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	file := s.file
	lockFile := s.lockFile
	s.file = nil
	s.lockFile = nil
	s.mu.Unlock()

	var closeErr error
	if file != nil {
		closeErr = file.Close()
	}
	if lockFile != nil {
		unlockDirectoryFile(lockFile)
		_ = lockFile.Close()
	}
	return closeErr
}
