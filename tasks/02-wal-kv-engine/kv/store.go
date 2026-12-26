package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// WAL frame layout (little endian):
//
//	magic      uint32  (frameMagic)
//	payloadLen uint32
//	crc32      uint32  (IEEE checksum of payload)
//	payload    [payloadLen]byte
//
// Single-op payload:
//
//	kind=1 byte | op byte | expireAt int64 (UnixNano, 0 = no expiry)
//	| keyLen uint32 | key | valLen uint32 | value
//
// Batch payload (one atomic transaction frame covered by one CRC):
//
//	kind=2 byte | count uint32 | count * (op byte | expireAt int64
//	| keyLen uint32 | key | valLen uint32 | value)
const (
	frameMagic  uint32 = 0x4B565731 // "KVW1"
	headerSize         = 12
	kindSingle  byte   = 1
	kindBatch   byte   = 2
)

type entry struct {
	value    []byte
	expireAt int64 // UnixNano; 0 means no expiration
}

// Store is a crash-safe, concurrency-safe embedded KV store backed by a
// binary CRC32-checksummed write-ahead log at dir/wal.log.
type Store struct {
	dir  string
	opts Options

	mu        sync.Mutex
	compactMu sync.Mutex // serializes Compact calls
	file      *os.File
	walOffset int64 // current end offset of the active WAL
	data      map[string]entry
	closed    bool
}

// dirRegistry provides in-process mutual exclusion per directory.
var (
	registryMu sync.Mutex
	registry   = make(map[string]struct{})
)

func registryKey(dir string) string {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return dir
	}
	return filepath.Clean(abs)
}

func lockDir(dir string) bool {
	registryMu.Lock()
	defer registryMu.Unlock()
	key := registryKey(dir)
	if _, ok := registry[key]; ok {
		return false
	}
	registry[key] = struct{}{}
	return true
}

func unlockDir(dir string) {
	registryMu.Lock()
	defer registryMu.Unlock()
	delete(registry, registryKey(dir))
}

// Open opens (or creates) the store in dir and replays its WAL.
func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	if !lockDir(dir) {
		return nil, ErrDirLocked
	}

	walPath := filepath.Join(dir, "wal.log")
	s := &Store{
		dir:  dir,
		opts: opts,
		data: make(map[string]entry),
	}
	if err := s.replay(walPath); err != nil {
		unlockDir(dir)
		return nil, err
	}

	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		unlockDir(dir)
		return nil, err
	}
	s.file = f
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		unlockDir(dir)
		return nil, err
	}
	s.walOffset = fi.Size()
	return s, nil
}

// ---- frame encoding ----

func encodeOp(buf *bytes.Buffer, op OpType, key, value []byte, expireAt int64) {
	buf.WriteByte(byte(op))
	var tmp [8]byte
	binary.LittleEndian.PutUint64(tmp[:], uint64(expireAt))
	buf.Write(tmp[:])
	binary.LittleEndian.PutUint32(tmp[:4], uint32(len(key)))
	buf.Write(tmp[:4])
	buf.Write(key)
	binary.LittleEndian.PutUint32(tmp[:4], uint32(len(value)))
	buf.Write(tmp[:4])
	buf.Write(value)
}

func frame(payload []byte) []byte {
	out := make([]byte, headerSize+len(payload))
	binary.LittleEndian.PutUint32(out[0:4], frameMagic)
	binary.LittleEndian.PutUint32(out[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(out[8:12], crc32.ChecksumIEEE(payload))
	copy(out[headerSize:], payload)
	return out
}

func singleFrame(op OpType, key, value []byte, expireAt int64) []byte {
	var buf bytes.Buffer
	buf.WriteByte(kindSingle)
	encodeOp(&buf, op, key, value, expireAt)
	return frame(buf.Bytes())
}

func batchFrame(ops []BatchOp, now time.Time) []byte {
	var buf bytes.Buffer
	buf.WriteByte(kindBatch)
	var tmp [4]byte
	binary.LittleEndian.PutUint32(tmp[:], uint32(len(ops)))
	buf.Write(tmp[:])
	for _, op := range ops {
		var expireAt int64
		if op.Type == OpPut && op.TTL > 0 {
			expireAt = now.Add(op.TTL).UnixNano()
		}
		encodeOp(&buf, op.Type, op.Key, op.Value, expireAt)
	}
	return frame(buf.Bytes())
}

// ---- frame decoding ----

type decodedOp struct {
	op       OpType
	key      []byte
	value    []byte
	expireAt int64
}

func decodeOps(payload []byte) ([]decodedOp, bool) {
	if len(payload) < 1 {
		return nil, false
	}
	kind := payload[0]
	p := payload[1:]
	readOp := func() (decodedOp, bool) {
		if len(p) < 1+8+4 {
			return decodedOp{}, false
		}
		var d decodedOp
		d.op = OpType(p[0])
		d.expireAt = int64(binary.LittleEndian.Uint64(p[1:9]))
		kl := int(binary.LittleEndian.Uint32(p[9:13]))
		p = p[13:]
		if kl < 0 || kl > len(p) {
			return decodedOp{}, false
		}
		d.key = p[:kl]
		p = p[kl:]
		if len(p) < 4 {
			return decodedOp{}, false
		}
		vl := int(binary.LittleEndian.Uint32(p[:4]))
		p = p[4:]
		if vl < 0 || vl > len(p) {
			return decodedOp{}, false
		}
		d.value = p[:vl]
		p = p[vl:]
		if d.op != OpPut && d.op != OpDelete {
			return decodedOp{}, false
		}
		if len(d.key) == 0 {
			return decodedOp{}, false
		}
		return d, true
	}
	switch kind {
	case kindSingle:
		d, ok := readOp()
		if !ok || len(p) != 0 {
			return nil, false
		}
		return []decodedOp{d}, true
	case kindBatch:
		if len(p) < 4 {
			return nil, false
		}
		n := int(binary.LittleEndian.Uint32(p[:4]))
		p = p[4:]
		if n < 0 || n > len(payload) {
			return nil, false
		}
		ops := make([]decodedOp, 0, n)
		for i := 0; i < n; i++ {
			d, ok := readOp()
			if !ok {
				return nil, false
			}
			ops = append(ops, d)
		}
		if len(p) != 0 {
			return nil, false
		}
		return ops, true
	default:
		return nil, false
	}
}

// parseFrameAt attempts to parse one valid frame at off. It returns the
// decoded ops and the offset just past the frame, or ok=false.
func parseFrameAt(data []byte, off int) ([]decodedOp, int, bool) {
	if off < 0 || off+headerSize > len(data) {
		return nil, 0, false
	}
	if binary.LittleEndian.Uint32(data[off:off+4]) != frameMagic {
		return nil, 0, false
	}
	pl := int(binary.LittleEndian.Uint32(data[off+4 : off+8]))
	wantCRC := binary.LittleEndian.Uint32(data[off+8 : off+12])
	if pl < 0 || off+headerSize+pl > len(data) {
		return nil, 0, false
	}
	payload := data[off+headerSize : off+headerSize+pl]
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return nil, 0, false
	}
	ops, ok := decodeOps(payload)
	if !ok {
		return nil, 0, false
	}
	return ops, off + headerSize + pl, true
}

// hasValidFrameAfter reports whether any fully valid frame exists at or
// after off. Used to distinguish mid-log corruption from a torn tail write.
func hasValidFrameAfter(data []byte, off int) bool {
	var magic [4]byte
	binary.LittleEndian.PutUint32(magic[:], frameMagic)
	for i := off; i+headerSize <= len(data); i++ {
		if !bytes.Equal(data[i:i+4], magic[:]) {
			continue
		}
		if _, _, ok := parseFrameAt(data, i); ok {
			return true
		}
	}
	return false
}

func (s *Store) applyOps(ops []decodedOp) {
	for _, d := range ops {
		switch d.op {
		case OpPut:
			v := make([]byte, len(d.value))
			copy(v, d.value)
			s.data[string(d.key)] = entry{value: v, expireAt: d.expireAt}
		case OpDelete:
			delete(s.data, string(d.key))
		}
	}
}

// replay reads wal.log, applies all valid frames, truncates a torn tail,
// and reports ErrCorruptedWAL for mid-log corruption.
func (s *Store) replay(walPath string) error {
	data, err := os.ReadFile(walPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	off := 0
	lastGood := 0
	for off < len(data) {
		ops, next, ok := parseFrameAt(data, off)
		if !ok {
			// Corruption or torn write at off. If any valid frame exists
			// later in the file, this is mid-log corruption.
			if hasValidFrameAfter(data, off+1) {
				return fmt.Errorf("%w: invalid frame at offset %d", ErrCorruptedWAL, off)
			}
			// Torn tail: drop the incomplete record and everything after it.
			break
		}
		s.applyOps(ops)
		off = next
		lastGood = next
	}
	if lastGood < len(data) {
		if err := os.Truncate(walPath, int64(lastGood)); err != nil {
			return err
		}
	}
	return nil
}

// appendFrame writes an encoded frame to the WAL and applies it in memory.
// Caller must hold s.mu.
func (s *Store) appendFrame(fr []byte, ops []decodedOp) error {
	n, err := s.file.Write(fr)
	if err != nil {
		return err
	}
	if n != len(fr) {
		return fmt.Errorf("kv: short wal write")
	}
	if s.opts.SyncWrites {
		if err := s.file.Sync(); err != nil {
			return err
		}
	}
	s.applyOps(ops)
	s.walOffset += int64(len(fr))
	return nil
}

func (s *Store) put(key, value []byte, expireAt int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	k := make([]byte, len(key))
	copy(k, key)
	v := make([]byte, len(value))
	copy(v, value)
	fr := singleFrame(OpPut, k, v, expireAt)
	return s.appendFrame(fr, []decodedOp{{op: OpPut, key: k, value: v, expireAt: expireAt}})
}

// Put stores key/value with no expiration (clearing any previous TTL).
func (s *Store) Put(key, value []byte) error {
	return s.put(key, value, 0)
}

// PutWithTTL stores key/value expiring after ttl (absolute deadline persisted).
func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	s.mu.Lock()
	closed := s.closed
	s.mu.Unlock()
	if closed {
		return ErrClosed
	}
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	expireAt := s.opts.Now().Add(ttl).UnixNano()
	return s.put(key, value, expireAt)
}

// Get returns a defensive copy of the value for key.
func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	e, ok := s.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	if e.expireAt != 0 && e.expireAt <= s.opts.Now().UnixNano() {
		return nil, ErrNotFound
	}
	v := make([]byte, len(e.value))
	copy(v, e.value)
	return v, nil
}

// Delete writes a tombstone for key.
func (s *Store) Delete(key []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	k := make([]byte, len(key))
	copy(k, key)
	fr := singleFrame(OpDelete, k, nil, 0)
	return s.appendFrame(fr, []decodedOp{{op: OpDelete, key: k}})
}

// Batch applies ops atomically in memory and as one CRC-covered WAL frame.
func (s *Store) Batch(ops []BatchOp) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	// Validate everything before touching any state or the WAL.
	for _, op := range ops {
		if op.Type != OpPut && op.Type != OpDelete {
			return fmt.Errorf("kv: invalid batch op type %d", op.Type)
		}
		if len(op.Key) == 0 {
			return ErrEmptyKey
		}
		if op.Type == OpPut && op.TTL < 0 {
			return ErrInvalidTTL
		}
	}
	if len(ops) == 0 {
		return nil
	}
	now := s.opts.Now()
	copied := make([]BatchOp, len(ops))
	decoded := make([]decodedOp, len(ops))
	for i, op := range ops {
		k := make([]byte, len(op.Key))
		copy(k, op.Key)
		v := make([]byte, len(op.Value))
		copy(v, op.Value)
		copied[i] = BatchOp{Type: op.Type, Key: k, Value: v, TTL: op.TTL}
		var expireAt int64
		if op.Type == OpPut && op.TTL > 0 {
			expireAt = now.Add(op.TTL).UnixNano()
		}
		decoded[i] = decodedOp{op: op.Type, key: k, value: v, expireAt: expireAt}
	}
	fr := batchFrame(copied, now)
	return s.appendFrame(fr, decoded)
}

// Scan returns copies of all live keys with the given prefix, sorted by key.
func (s *Store) Scan(prefix []byte) ([]KV, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	now := s.opts.Now().UnixNano()
	out := make([]KV, 0)
	for k, e := range s.data {
		if e.expireAt != 0 && e.expireAt <= now {
			continue
		}
		if !bytes.HasPrefix([]byte(k), prefix) {
			continue
		}
		kb := make([]byte, len(k))
		copy(kb, k)
		vb := make([]byte, len(e.value))
		copy(vb, e.value)
		out = append(out, KV{Key: kb, Value: vb})
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

// Compact rewrites wal.log with only live unexpired keys. Concurrent writes
// committed during compaction are caught up into the new file before the
// atomic rename, so nothing is lost (in memory or after restart).
func (s *Store) Compact() error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	// Phase 1: snapshot under the lock (entries are immutable once stored).
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	startOffset := s.walOffset
	now := s.opts.Now().UnixNano()
	snapshot := make(map[string]entry, len(s.data))
	for k, e := range s.data {
		if e.expireAt != 0 && e.expireAt <= now {
			continue
		}
		snapshot[k] = e
	}
	s.mu.Unlock()

	// Phase 2: write snapshot to a temp file without blocking writers.
	tmpPath := filepath.Join(s.dir, "compact.tmp")
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}
	keys := make([]string, 0, len(snapshot))
	for k := range snapshot {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	written := int64(0)
	for _, k := range keys {
		e := snapshot[k]
		fr := singleFrame(OpPut, []byte(k), e.value, e.expireAt)
		n, err := tmp.Write(fr)
		if err != nil {
			cleanup()
			return err
		}
		written += int64(n)
	}

	// Phase 3: catch up concurrent writes, sync, atomically replace wal.log.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		cleanup()
		return ErrClosed
	}
	catchupLen := s.walOffset - startOffset
	if catchupLen > 0 {
		buf := make([]byte, catchupLen)
		if _, err := s.file.ReadAt(buf, startOffset); err != nil {
			cleanup()
			return err
		}
		if _, err := tmp.Write(buf); err != nil {
			cleanup()
			return err
		}
		written += catchupLen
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
	walPath := filepath.Join(s.dir, "wal.log")
	if err := os.Rename(tmpPath, walPath); err != nil {
		// Roll back: reopen the old WAL, which is still complete.
		f, rerr := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
		if rerr != nil {
			s.closed = true
			return rerr
		}
		s.file = f
		_ = os.Remove(tmpPath)
		return err
	}
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		s.closed = true
		return err
	}
	s.file = f
	s.walOffset = written
	return nil
}

// Close is idempotent; after Close every operation returns ErrClosed.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	err := s.file.Close()
	unlockDir(s.dir)
	return err
}