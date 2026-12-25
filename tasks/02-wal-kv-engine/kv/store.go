package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"time"
)

const (
	walMagic        = "KVW1"
	walHeaderSize   = 12 // magic(4) + payloadLen(4) + crc32(payload)(4)
	minPayloadSize  = 4
	maxFramePayload = 128 << 20 // 128 MiB sanity limit for a single frame
	opPutRecord     = byte(1)
	opDeleteRecord  = byte(2)
	opFixedOverhead = 13 // type(1) + expireAtUnixNano(8) + keyLen(4), plus valueLen(4)
)

type entry struct {
	value    []byte
	expireAt int64 // absolute UnixNano deadline; 0 means never expires
}

type walOp struct {
	opType   byte
	key      []byte
	value    []byte
	expireAt int64
}

// Store is a concurrency-safe, crash-recoverable WAL key-value store.
type Store struct {
	dir       string
	opts      Options
	mu        sync.Mutex
	compactMu sync.Mutex
	file      *os.File
	lockFile  *os.File
	walSize   int64
	data      map[string]entry
	closed    bool
	lockKey   string
}

// In-process directory registry prevents two live Store instances from sharing
// a directory (and avoids stale lock files after SIGKILL crash simulations).
var dirRegistry = struct {
	sync.Mutex
	held map[string]bool
}{held: make(map[string]bool)}

func canonicalDir(dir string) string {
	abs, err := filepath.Abs(dir)
	if err != nil {
		abs = filepath.Clean(dir)
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	if runtime.GOOS == "windows" {
		abs = lowerASCII(abs)
	}
	return abs
}

func lowerASCII(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}

func acquireDir(key string) error {
	dirRegistry.Lock()
	defer dirRegistry.Unlock()
	if dirRegistry.held[key] {
		return ErrDirLocked
	}
	dirRegistry.held[key] = true
	return nil
}

func releaseDir(key string) {
	dirRegistry.Lock()
	delete(dirRegistry.held, key)
	dirRegistry.Unlock()
}

func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	lockKey := canonicalDir(dir)
	if err := acquireDir(lockKey); err != nil {
		return nil, err
	}

	osLock, err := lockDirectoryFile(dir)
	if err != nil {
		releaseDir(lockKey)
		return nil, err
	}

	s := &Store{
		dir:      dir,
		opts:     opts,
		data:     make(map[string]entry),
		lockKey:  lockKey,
		lockFile: osLock,
	}
	if err := s.openAndReplay(); err != nil {
		unlockDirectoryFile(osLock)
		releaseDir(lockKey)
		return nil, err
	}
	return s, nil
}

func (s *Store) openAndReplay() error {
	walPath := filepath.Join(s.dir, "wal.log")
	// Remove any orphaned temporary compaction files left by a crash.
	if leftovers, err := filepath.Glob(filepath.Join(s.dir, "wal-compact-*.tmp")); err == nil {
		for _, p := range leftovers {
			_ = os.Remove(p)
		}
	}

	raw, err := os.ReadFile(walPath)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	validEnd, replayed, err := s.replayBytes(raw)
	if err != nil {
		return err
	}

	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	if int64(len(raw)) != validEnd {
		if err := f.Truncate(validEnd); err != nil {
			_ = f.Close()
			return err
		}
	}
	if _, err := f.Seek(validEnd, io.SeekStart); err != nil {
		_ = f.Close()
		return err
	}
	s.file = f
	s.walSize = validEnd
	s.data = replayed
	return nil
}

func (s *Store) replayBytes(raw []byte) (int64, map[string]entry, error) {
	out := make(map[string]entry)
	offset := 0
	for offset < len(raw) {
		remaining := len(raw) - offset
		if remaining < walHeaderSize {
			if next := findNextValidFrame(raw, offset+1); next >= 0 {
				return 0, nil, fmt.Errorf("%w: corrupt frame at offset %d", ErrCorruptedWAL, offset)
			}
			return int64(offset), out, nil
		}

		header := raw[offset : offset+walHeaderSize]
		if string(header[:4]) != walMagic {
			if next := findNextValidFrame(raw, offset+1); next >= 0 {
				return 0, nil, fmt.Errorf("%w: bad magic at offset %d", ErrCorruptedWAL, offset)
			}
			return int64(offset), out, nil
		}

		payloadLen := binary.LittleEndian.Uint32(header[4:8])
		expectedCRC := binary.LittleEndian.Uint32(header[8:12])
		if payloadLen < minPayloadSize || payloadLen > maxFramePayload || uint64(payloadLen) > uint64(len(raw)-offset-walHeaderSize) {
			if next := findNextValidFrame(raw, offset+1); next >= 0 {
				return 0, nil, fmt.Errorf("%w: invalid length at offset %d", ErrCorruptedWAL, offset)
			}
			return int64(offset), out, nil
		}

		payload := raw[offset+walHeaderSize : offset+walHeaderSize+int(payloadLen)]
		if crc32.ChecksumIEEE(payload) != expectedCRC {
			if next := findNextValidFrame(raw, offset+walHeaderSize); next >= 0 {
				return 0, nil, fmt.Errorf("%w: crc mismatch at offset %d", ErrCorruptedWAL, offset)
			}
			return int64(offset), out, nil
		}

		ops, err := decodePayload(payload)
		if err != nil {
			return 0, nil, fmt.Errorf("%w: malformed frame at offset %d: %v", ErrCorruptedWAL, offset, err)
		}
		for _, op := range ops {
			if op.opType == opPutRecord {
				out[string(op.key)] = entry{value: cloneBytes(op.value), expireAt: op.expireAt}
			} else {
				delete(out, string(op.key))
			}
		}
		offset += walHeaderSize + int(payloadLen)
	}
	return int64(offset), out, nil
}

// findNextValidFrame scans raw bytes starting at `from` for a complete,
// CRC-valid, well-formed WAL frame. It is used to distinguish tail garbage
// or torn writes (no subsequent frames) from mid-log corruption.
func findNextValidFrame(raw []byte, from int) int {
	magic := []byte(walMagic)
	for from < len(raw) {
		idx := bytes.Index(raw[from:], magic)
		if idx < 0 {
			return -1
		}
		pos := from + idx
		if pos+walHeaderSize <= len(raw) {
			n := binary.LittleEndian.Uint32(raw[pos+4 : pos+8])
			crc := binary.LittleEndian.Uint32(raw[pos+8 : pos+12])
			if n >= minPayloadSize && n <= maxFramePayload && uint64(n) <= uint64(len(raw)-pos-walHeaderSize) {
				payload := raw[pos+walHeaderSize : pos+walHeaderSize+int(n)]
				if crc32.ChecksumIEEE(payload) == crc {
					if _, err := decodePayload(payload); err == nil {
						return pos
					}
				}
			}
		}
		from = pos + 1
	}
	return -1
}

func encodeFrame(ops []walOp) ([]byte, error) {
	total := 4
	for _, op := range ops {
		if len(op.key) == 0 {
			return nil, ErrEmptyKey
		}
		total += opFixedOverhead + 4 + len(op.key) + len(op.value)
		if total > maxFramePayload {
			return nil, fmt.Errorf("kv: frame exceeds maximum size")
		}
	}
	buf := make([]byte, walHeaderSize+total)
	copy(buf[:4], walMagic)
	binary.LittleEndian.PutUint32(buf[4:8], uint32(total))

	payload := buf[walHeaderSize:]
	binary.LittleEndian.PutUint32(payload[:4], uint32(len(ops)))
	pos := 4
	for _, op := range ops {
		payload[pos] = op.opType
		binary.LittleEndian.PutUint64(payload[pos+1:pos+9], uint64(op.expireAt))
		binary.LittleEndian.PutUint32(payload[pos+9:pos+13], uint32(len(op.key)))
		pos += 13
		pos += copy(payload[pos:], op.key)
		binary.LittleEndian.PutUint32(payload[pos:pos+4], uint32(len(op.value)))
		pos += 4
		pos += copy(payload[pos:], op.value)
	}
	binary.LittleEndian.PutUint32(buf[8:12], crc32.ChecksumIEEE(payload))
	return buf, nil
}

func decodePayload(payload []byte) ([]walOp, error) {
	if len(payload) < 4 {
		return nil, errors.New("payload too short")
	}
	count := binary.LittleEndian.Uint32(payload[:4])
	if count == 0 || uint64(count) > uint64((len(payload)-4)/(opFixedOverhead+4)) {
		return nil, errors.New("invalid op count")
	}
	ops := make([]walOp, 0, count)
	pos := 4
	for i := uint32(0); i < count; i++ {
		if len(payload)-pos < opFixedOverhead {
			return nil, errors.New("truncated op header")
		}
		t := payload[pos]
		if t != opPutRecord && t != opDeleteRecord {
			return nil, errors.New("unknown op type")
		}
		expireAt := int64(binary.LittleEndian.Uint64(payload[pos+1 : pos+9]))
		keyLen := uint64(binary.LittleEndian.Uint32(payload[pos+9 : pos+13]))
		pos += opFixedOverhead
		if keyLen == 0 || uint64(len(payload)-pos) < keyLen+4 {
			return nil, errors.New("invalid key length")
		}
		key := payload[pos : pos+int(keyLen)]
		pos += int(keyLen)
		valLen := uint64(binary.LittleEndian.Uint32(payload[pos : pos+4]))
		pos += 4
		if uint64(len(payload)-pos) < valLen {
			return nil, errors.New("invalid value length")
		}
		val := payload[pos : pos+int(valLen)]
		pos += int(valLen)
		ops = append(ops, walOp{opType: t, key: key, value: val, expireAt: expireAt})
	}
	if pos != len(payload) {
		return nil, errors.New("trailing payload bytes")
	}
	return ops, nil
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

func (s *Store) now() time.Time {
	return s.opts.Now()
}

// appendOpsLocked writes a single atomic WAL frame and applies it to memory.
// Caller must hold s.mu and must have validated the ops.
func (s *Store) appendOpsLocked(ops []walOp) error {
	frame, err := encodeFrame(ops)
	if err != nil {
		return err
	}
	if _, err := s.file.Seek(s.walSize, io.SeekStart); err != nil {
		return err
	}
	n, err := s.file.Write(frame)
	if err != nil || n != len(frame) {
		// Roll back any partial tail write so memory and disk stay consistent.
		_ = s.file.Truncate(s.walSize)
		_, _ = s.file.Seek(s.walSize, io.SeekStart)
		if err != nil {
			return err
		}
		return io.ErrShortWrite
	}
	if s.opts.SyncWrites {
		if err := s.file.Sync(); err != nil {
			_ = s.file.Truncate(s.walSize)
			_, _ = s.file.Seek(s.walSize, io.SeekStart)
			return err
		}
	}
	s.walSize += int64(len(frame))
	for _, op := range ops {
		if op.opType == opPutRecord {
			s.data[string(op.key)] = entry{value: cloneBytes(op.value), expireAt: op.expireAt}
		} else {
			delete(s.data, string(op.key))
		}
	}
	return nil
}

func (s *Store) Put(key, value []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	return s.appendOpsLocked([]walOp{{opType: opPutRecord, key: key, value: value, expireAt: 0}})
}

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
	expireAt := s.now().Add(ttl).UnixNano()
	return s.appendOpsLocked([]walOp{{opType: opPutRecord, key: key, value: value, expireAt: expireAt}})
}

func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	e, ok := s.data[string(key)]
	if !ok || (e.expireAt != 0 && s.now().UnixNano() >= e.expireAt) {
		return nil, ErrNotFound
	}
	return cloneBytes(e.value), nil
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
	return s.appendOpsLocked([]walOp{{opType: opDeleteRecord, key: key}})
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
	for _, op := range ops {
		if len(op.Key) == 0 {
			return ErrEmptyKey
		}
		switch op.Type {
		case OpPut:
			if op.TTL < 0 {
				return ErrInvalidTTL
			}
		case OpDelete:
		default:
			return fmt.Errorf("kv: unsupported batch op type %d", op.Type)
		}
	}

	now := s.now()
	walOps := make([]walOp, 0, len(ops))
	for _, op := range ops {
		if op.Type == OpPut {
			var expireAt int64
			if op.TTL > 0 {
				expireAt = now.Add(op.TTL).UnixNano()
			}
			walOps = append(walOps, walOp{opType: opPutRecord, key: op.Key, value: op.Value, expireAt: expireAt})
		} else {
			walOps = append(walOps, walOp{opType: opDeleteRecord, key: op.Key})
		}
	}
	return s.appendOpsLocked(walOps)
}

func (s *Store) Scan(prefix []byte) ([]KV, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	nowNano := s.now().UnixNano()
	out := make([]KV, 0)
	for k, e := range s.data {
		if e.expireAt != 0 && nowNano >= e.expireAt {
			continue
		}
		if bytes.HasPrefix([]byte(k), prefix) {
			out = append(out, KV{Key: []byte(k), Value: cloneBytes(e.value)})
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

	// Phase 1: snapshot live entries without blocking concurrent writers for long.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	nowNano := s.now().UnixNano()
	snapshot := make([]walOp, 0, len(s.data))
	for k, e := range s.data {
		if e.expireAt != 0 && nowNano >= e.expireAt {
			continue
		}
		snapshot = append(snapshot, walOp{
			opType:   opPutRecord,
			key:      []byte(k),
			value:    cloneBytes(e.value),
			expireAt: e.expireAt,
		})
	}
	baseOffset := s.walSize
	s.mu.Unlock()

	// Write compacted frames to a temporary file outside the main lock.
	tmp, err := os.CreateTemp(s.dir, "wal-compact-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanupTmp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}

	// Sort for deterministic output and group into reasonably sized frames.
	sort.Slice(snapshot, func(i, j int) bool {
		return bytes.Compare(snapshot[i].key, snapshot[j].key) < 0
	})
	const chunkSize = 16 << 20
	for i := 0; i < len(snapshot); {
		j := i
		size := 4
		for j < len(snapshot) && size+len(snapshot[j].key)+len(snapshot[j].value)+21 <= chunkSize {
			size += len(snapshot[j].key) + len(snapshot[j].value) + 21
			j++
		}
		frame, err := encodeFrame(snapshot[i:j])
		if err != nil {
			cleanupTmp()
			return err
		}
		if _, err := tmp.Write(frame); err != nil {
			cleanupTmp()
			return err
		}
		i = j
	}

	// Phase 2: atomically fold in concurrent WAL appends and swap wal.log.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		cleanupTmp()
		return ErrClosed
	}

	deltaLen := s.walSize - baseOffset
	if deltaLen > 0 {
		delta := make([]byte, deltaLen)
		if _, err := s.file.ReadAt(delta, baseOffset); err != nil && !errors.Is(err, io.EOF) {
			cleanupTmp()
			return err
		}
		if _, err := tmp.Write(delta); err != nil {
			cleanupTmp()
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		cleanupTmp()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	walPath := filepath.Join(s.dir, "wal.log")
	if err := s.file.Close(); err != nil {
		// Attempt to reopen so the store stays usable on failure.
		if nf, oerr := os.OpenFile(walPath, os.O_RDWR|os.O_CREATE, 0o644); oerr == nil {
			pos, _ := nf.Seek(0, io.SeekEnd)
			s.file = nf
			s.walSize = pos
		}
		_ = os.Remove(tmpPath)
		return err
	}
	if err := os.Rename(tmpPath, walPath); err != nil {
		if nf, oerr := os.OpenFile(walPath, os.O_RDWR|os.O_CREATE, 0o644); oerr == nil {
			pos, _ := nf.Seek(0, io.SeekEnd)
			s.file = nf
			s.walSize = pos
		}
		_ = os.Remove(tmpPath)
		return err
	}

	nf, err := os.OpenFile(walPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	pos, err := nf.Seek(0, io.SeekEnd)
	if err != nil {
		_ = nf.Close()
		return err
	}
	s.file = nf
	s.walSize = pos
	syncDirBestEffort(s.dir)
	return nil
}

func syncDirBestEffort(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var err error
	if s.file != nil {
		err = s.file.Close()
		s.file = nil
	}
	unlockDirectoryFile(s.lockFile)
	s.lockFile = nil
	releaseDir(s.lockKey)
	return err
}
