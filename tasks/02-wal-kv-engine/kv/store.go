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

// WAL frame format (little-endian):
//   [0..8)   Magic: 8 bytes ('W','K','V','1', 0x9e, 0x37, 0x79, 0xb9)
//   [8..12)  CRC32: IEEE CRC32 over [12 .. 16+PayloadLen) (i.e. PayloadLen + Payload)
//   [12..16) PayloadLen: uint32 byte length of Payload
//   [16..)   Payload:
//              opCount: uint32 (must be >= 1)
//              repeated opCount times:
//                opType:   uint8 (OpPut=1, OpDelete=2)
//                flags:    uint8 (bit 0 = hasTTL)
//                expireAt: int64 (UnixNano if hasTTL, else 0)
//                keyLen:   uint32 (must be >= 1)
//                key:      [keyLen]byte
//                valLen:   uint32 (0 for OpDelete)
//                val:      [valLen]byte

const walHeaderSize = 16

var frameMagic = [8]byte{'W', 'K', 'V', '1', 0x9e, 0x37, 0x79, 0xb9}

var (
	activeDirsMu sync.Mutex
	activeDirs   = make(map[string]struct{})
)

type entry struct {
	value    []byte
	hasTTL   bool
	expireAt int64
}

func (e entry) isExpired(nowNano int64) bool {
	return e.hasTTL && nowNano >= e.expireAt
}

type walMutation struct {
	opType   OpType
	hasTTL   bool
	expireAt int64
	key      []byte
	value    []byte
}

// Store is a crash-safe, concurrent binary WAL key-value storage engine.
type Store struct {
	dir     string
	walPath string
	opts    Options
	lock    *dirLock

	compactMu sync.Mutex // serializes Compact() calls against each other

	mu           sync.RWMutex
	file         *os.File
	data         map[string]entry
	compacting   bool
	compactDelta [][]byte
	closed       bool
}

func canonicalDirKey(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	return filepath.Clean(abs), nil
}

func acquireDir(dir string) (*dirLock, error) {
	key, err := canonicalDirKey(dir)
	if err != nil {
		return nil, err
	}
	activeDirsMu.Lock()
	if _, exists := activeDirs[key]; exists {
		activeDirsMu.Unlock()
		return nil, ErrDirLocked
	}
	activeDirs[key] = struct{}{}
	activeDirsMu.Unlock()

	osLock, err := acquireOSDirLock(dir, key)
	if err != nil {
		activeDirsMu.Lock()
		delete(activeDirs, key)
		activeDirsMu.Unlock()
		return nil, err
	}
	return osLock, nil
}

func releaseDir(l *dirLock) {
	if l == nil {
		return
	}
	key := l.key
	l.release()
	activeDirsMu.Lock()
	delete(activeDirs, key)
	activeDirsMu.Unlock()
}

func cloneBytes(b []byte) []byte {
	if len(b) == 0 {
		return []byte{}
	}
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

// Open opens or creates a crash-safe WAL KV store rooted at dir.
func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	dlock, err := acquireDir(dir)
	if err != nil {
		return nil, err
	}

	// Clean up any leftover temp compaction file from an interrupted prior run.
	_ = os.Remove(filepath.Join(dir, "wal.log.compact.tmp"))

	walPath := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		releaseDir(dlock)
		return nil, err
	}

	s := &Store{
		dir:     dir,
		walPath: walPath,
		opts:    opts,
		lock:    dlock,
		data:    make(map[string]entry),
	}

	validEnd, err := s.replayAndValidate(f)
	if err != nil {
		_ = f.Close()
		releaseDir(dlock)
		return nil, err
	}

	// Truncate any torn/incomplete tail record and reopen in O_APPEND mode.
	info, statErr := f.Stat()
	if statErr != nil {
		_ = f.Close()
		releaseDir(dlock)
		return nil, statErr
	}
	if validEnd < info.Size() {
		if err := f.Truncate(validEnd); err != nil {
			_ = f.Close()
			releaseDir(dlock)
			return nil, err
		}
		if opts.SyncWrites {
			_ = f.Sync()
		}
	}
	if err := f.Close(); err != nil {
		releaseDir(dlock)
		return nil, err
	}

	appendFile, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		releaseDir(dlock)
		return nil, err
	}
	s.file = appendFile
	return s, nil
}

// replayAndValidate parses the WAL buffer, distinguishes tail torn writes from
// mid-log corruption, applies committed non-expired records, and returns the
// byte offset of the last valid record.
func (s *Store) replayAndValidate(f *os.File) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if info.Size() == 0 {
		return 0, nil
	}
	buf := make([]byte, info.Size())
	n, err := f.ReadAt(buf, 0)
	if err != nil && n != len(buf) {
		return 0, err
	}
	buf = buf[:n]

	nowNano := s.opts.Now().UnixNano()
	offset := 0
	for offset < len(buf) {
		muts, nextOffset, status := parseFrameAt(buf, offset)
		switch status {
		case frameOK:
			s.applyMutationsLocked(muts, nowNano)
			offset = nextOffset

		case frameEOFTruncated:
			// Even when a frame appears truncated (e.g. length field bit-flipped
			// to a huge value), verify no valid subsequent frame exists later.
			if hasValidSubsequentFrame(buf, offset+1) {
				return 0, fmt.Errorf("%w: corrupted frame at offset %d before valid subsequent frame", ErrCorruptedWAL, offset)
			}
			return int64(offset), nil

		case frameBadMagic:
			// If any valid frame exists later in the file, this is mid-log or
			// header corruption rather than tail garbage/torn header.
			if hasValidSubsequentFrame(buf, offset+1) {
				return 0, fmt.Errorf("%w: invalid frame magic at offset %d", ErrCorruptedWAL, offset)
			}
			return int64(offset), nil

		case frameBadCRCOrPayload:
			// Magic and length fit within buf, but CRC or payload failed.
			// If bytes remain after this frame, or another valid frame appears
			// anywhere after offset+1, it is mid-log corruption!
			if nextOffset < len(buf) || hasValidSubsequentFrame(buf, offset+1) {
				return 0, fmt.Errorf("%w: checksum mismatch at offset %d", ErrCorruptedWAL, offset)
			}
			// Otherwise this is the very last frame at EOF with a torn/partial write.
			return int64(offset), nil
		}
	}
	return int64(offset), nil
}

type frameStatus uint8

const (
	frameOK frameStatus = iota
	frameEOFTruncated
	frameBadMagic
	frameBadCRCOrPayload
)

func parseFrameAt(buf []byte, offset int) ([]walMutation, int, frameStatus) {
	rem := len(buf) - offset
	if rem < 8 {
		// Check whether remaining <8 bytes could be a prefix of frameMagic
		if bytes.Equal(buf[offset:], frameMagic[:rem]) {
			return nil, 0, frameEOFTruncated
		}
		return nil, 0, frameBadMagic
	}
	if !bytes.Equal(buf[offset:offset+8], frameMagic[:]) {
		return nil, 0, frameBadMagic
	}
	if rem < walHeaderSize {
		return nil, 0, frameEOFTruncated
	}

	expectedCRC := binary.LittleEndian.Uint32(buf[offset+8 : offset+12])
	payloadLen := binary.LittleEndian.Uint32(buf[offset+12 : offset+16])
	endOffset := uint64(offset) + walHeaderSize + uint64(payloadLen)
	if endOffset > uint64(len(buf)) {
		return nil, 0, frameEOFTruncated
	}

	next := int(endOffset)
	actualCRC := crc32.ChecksumIEEE(buf[offset+12 : next])
	if actualCRC != expectedCRC {
		return nil, next, frameBadCRCOrPayload
	}

	muts, ok := decodePayload(buf[offset+walHeaderSize : next])
	if !ok {
		return nil, next, frameBadCRCOrPayload
	}
	return muts, next, frameOK
}

func hasValidSubsequentFrame(buf []byte, searchFrom int) bool {
	pos := searchFrom
	for pos < len(buf) {
		idx := bytes.Index(buf[pos:], frameMagic[:])
		if idx < 0 {
			return false
		}
		cand := pos + idx
		_, _, st := parseFrameAt(buf, cand)
		if st == frameOK {
			return true
		}
		pos = cand + 1
	}
	return false
}

func encodeFrame(muts []walMutation) []byte {
	payloadSize := 4 // opCount
	for _, m := range muts {
		payloadSize += 1 + 1 + 8 + 4 + len(m.key) + 4 + len(m.value)
	}
	frame := make([]byte, walHeaderSize+payloadSize)
	copy(frame[0:8], frameMagic[:])
	binary.LittleEndian.PutUint32(frame[12:16], uint32(payloadSize))

	p := walHeaderSize
	binary.LittleEndian.PutUint32(frame[p:p+4], uint32(len(muts)))
	p += 4
	for _, m := range muts {
		frame[p] = byte(m.opType)
		p++
		var flags byte
		if m.hasTTL {
			flags = 1
		}
		frame[p] = flags
		p++
		binary.LittleEndian.PutUint64(frame[p:p+8], uint64(m.expireAt))
		p += 8
		binary.LittleEndian.PutUint32(frame[p:p+4], uint32(len(m.key)))
		p += 4
		copy(frame[p:p+len(m.key)], m.key)
		p += len(m.key)
		binary.LittleEndian.PutUint32(frame[p:p+4], uint32(len(m.value)))
		p += 4
		copy(frame[p:p+len(m.value)], m.value)
		p += len(m.value)
	}

	checksum := crc32.ChecksumIEEE(frame[12:])
	binary.LittleEndian.PutUint32(frame[8:12], checksum)
	return frame
}

func decodePayload(payload []byte) ([]walMutation, bool) {
	if len(payload) < 4 {
		return nil, false
	}
	opCount := binary.LittleEndian.Uint32(payload[0:4])
	if opCount == 0 {
		return nil, false
	}
	// Each op is at least 19 bytes (1 + 1 + 8 + 4 + 1 + 4 + 0).
	if uint64(opCount)*19 > uint64(len(payload)-4) {
		return nil, false
	}
	muts := make([]walMutation, 0, opCount)
	p := 4
	for i := uint32(0); i < opCount; i++ {
		if p+14 > len(payload) {
			return nil, false
		}
		opType := OpType(payload[p])
		if opType != OpPut && opType != OpDelete {
			return nil, false
		}
		flags := payload[p+1]
		if flags > 1 {
			return nil, false
		}
		hasTTL := flags == 1
		expireAt := int64(binary.LittleEndian.Uint64(payload[p+2 : p+10]))
		keyLen := int(binary.LittleEndian.Uint32(payload[p+10 : p+14]))
		p += 14
		if keyLen <= 0 || p+keyLen+4 > len(payload) {
			return nil, false
		}
		key := cloneBytes(payload[p : p+keyLen])
		p += keyLen
		valLen := int(binary.LittleEndian.Uint32(payload[p : p+4]))
		p += 4
		if valLen < 0 || p+valLen > len(payload) {
			return nil, false
		}
		var val []byte
		if opType == OpPut {
			val = cloneBytes(payload[p : p+valLen])
		} else if valLen != 0 {
			return nil, false
		}
		p += valLen
		muts = append(muts, walMutation{
			opType:   opType,
			hasTTL:   hasTTL,
			expireAt: expireAt,
			key:      key,
			value:    val,
		})
	}
	if p != len(payload) {
		return nil, false
	}
	return muts, true
}

func (s *Store) applyMutationsLocked(muts []walMutation, nowNano int64) {
	for _, m := range muts {
		k := string(m.key)
		switch m.opType {
		case OpPut:
			if m.hasTTL && nowNano >= m.expireAt {
				delete(s.data, k)
			} else {
				s.data[k] = entry{
					value:    m.value,
					hasTTL:   m.hasTTL,
					expireAt: m.expireAt,
				}
			}
		case OpDelete:
			delete(s.data, k)
		}
	}
}

func (s *Store) commitMutations(muts []walMutation, nowNano int64) error {
	frame := encodeFrame(muts)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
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

	if s.compacting {
		s.compactDelta = append(s.compactDelta, frame)
	}
	s.applyMutationsLocked(muts, nowNano)
	return nil
}

func writeAll(f *os.File, data []byte) error {
	for len(data) > 0 {
		n, err := f.Write(data)
		if err != nil {
			return err
		}
		data = data[n:]
	}
	return nil
}

func (s *Store) isClosed() bool {
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	return closed
}

// Put stores key -> value without expiration (clearing any prior TTL on key).
func (s *Store) Put(key, value []byte) error {
	if s.isClosed() {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	nowNano := s.opts.Now().UnixNano()
	return s.commitMutations([]walMutation{{
		opType: OpPut,
		hasTTL: false,
		key:    cloneBytes(key),
		value:  cloneBytes(value),
	}}, nowNano)
}

// PutWithTTL stores key -> value with a positive expiration duration.
func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	if s.isClosed() {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	now := s.opts.Now()
	expireAt := now.Add(ttl).UnixNano()
	return s.commitMutations([]walMutation{{
		opType:   OpPut,
		hasTTL:   true,
		expireAt: expireAt,
		key:      cloneBytes(key),
		value:    cloneBytes(value),
	}}, now.UnixNano())
}

// Get retrieves a defensive copy of the value for key.
func (s *Store) Get(key []byte) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}
	if len(key) == 0 {
		return nil, ErrEmptyKey
	}
	e, ok := s.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	if e.isExpired(s.opts.Now().UnixNano()) {
		return nil, ErrNotFound
	}
	return cloneBytes(e.value), nil
}

// Delete removes key from the store by appending a tombstone record.
func (s *Store) Delete(key []byte) error {
	if s.isClosed() {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	nowNano := s.opts.Now().UnixNano()
	return s.commitMutations([]walMutation{{
		opType: OpDelete,
		key:    cloneBytes(key),
	}}, nowNano)
}

// Batch atomically validates, persists, and applies a sequence of Put/Delete ops.
func (s *Store) Batch(ops []BatchOp) error {
	if s.isClosed() {
		return ErrClosed
	}
	if len(ops) == 0 {
		return nil
	}

	now := s.opts.Now()
	nowNano := now.UnixNano()
	muts := make([]walMutation, 0, len(ops))
	for _, op := range ops {
		if len(op.Key) == 0 {
			return ErrEmptyKey
		}
		switch op.Type {
		case OpPut:
			if op.TTL < 0 {
				return ErrInvalidTTL
			}
			hasTTL := op.TTL > 0
			var expireAt int64
			if hasTTL {
				expireAt = now.Add(op.TTL).UnixNano()
			}
			muts = append(muts, walMutation{
				opType:   OpPut,
				hasTTL:   hasTTL,
				expireAt: expireAt,
				key:      cloneBytes(op.Key),
				value:    cloneBytes(op.Value),
			})
		case OpDelete:
			muts = append(muts, walMutation{
				opType: OpDelete,
				key:    cloneBytes(op.Key),
			})
		default:
			return fmt.Errorf("kv: unknown batch op type %d", op.Type)
		}
	}
	return s.commitMutations(muts, nowNano)
}

// Scan returns defensive copies of all active, non-expired KV pairs matching
// prefix, sorted strictly in ascending lexicographical byte order.
func (s *Store) Scan(prefix []byte) ([]KV, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return nil, ErrClosed
	}

	nowNano := s.opts.Now().UnixNano()
	out := make([]KV, 0)
	for k, e := range s.data {
		if e.isExpired(nowNano) {
			continue
		}
		kb := []byte(k)
		if len(prefix) == 0 || bytes.HasPrefix(kb, prefix) {
			out = append(out, KV{
				Key:   kb,
				Value: cloneBytes(e.value),
			})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

// Compact rewrites wal.log online with only active non-expired keys without
// blocking or losing concurrent mutations.
func (s *Store) Compact() error {
	s.compactMu.Lock()
	defer s.compactMu.Unlock()

	// Phase 1: capture point-in-time snapshot and enable delta buffering.
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	nowNano := s.opts.Now().UnixNano()
	snapshot := make([]walMutation, 0, len(s.data))
	for k, e := range s.data {
		if e.isExpired(nowNano) {
			delete(s.data, k)
			continue
		}
		snapshot = append(snapshot, walMutation{
			opType:   OpPut,
			hasTTL:   e.hasTTL,
			expireAt: e.expireAt,
			key:      []byte(k),
			value:    e.value, // immutable slice reference
		})
	}
	s.compacting = true
	s.compactDelta = nil
	s.mu.Unlock()

	abortCompaction := func(tmpFile *os.File, tmpPath string) {
		if tmpFile != nil {
			_ = tmpFile.Close()
		}
		if tmpPath != "" {
			_ = os.Remove(tmpPath)
		}
		s.mu.Lock()
		s.compacting = false
		s.compactDelta = nil
		s.mu.Unlock()
	}

	// Sort snapshot keys deterministically for clean WAL output.
	sort.Slice(snapshot, func(i, j int) bool {
		return bytes.Compare(snapshot[i].key, snapshot[j].key) < 0
	})

	// Phase 2: write snapshot frames to temp file without holding s.mu.
	tmpPath := filepath.Join(s.dir, "wal.log.compact.tmp")
	tmpFile, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o644)
	if err != nil {
		abortCompaction(nil, "")
		return err
	}

	const chunkSize = 256
	for i := 0; i < len(snapshot); i += chunkSize {
		end := i + chunkSize
		if end > len(snapshot) {
			end = len(snapshot)
		}
		frame := encodeFrame(snapshot[i:end])
		if err := writeAll(tmpFile, frame); err != nil {
			abortCompaction(tmpFile, tmpPath)
			return err
		}
	}
	if err := tmpFile.Sync(); err != nil {
		abortCompaction(tmpFile, tmpPath)
		return err
	}

	// Phase 3: brief atomic cutover under s.mu — append delta frames, sync,
	// swap wal.log, and reopen append handle.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		s.compacting = false
		s.compactDelta = nil
		return ErrClosed
	}

	for _, deltaFrame := range s.compactDelta {
		if err := writeAll(tmpFile, deltaFrame); err != nil {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
			s.compacting = false
			s.compactDelta = nil
			return err
		}
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		s.compacting = false
		s.compactDelta = nil
		return err
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		s.compacting = false
		s.compactDelta = nil
		return err
	}

	oldFile := s.file
	_ = oldFile.Close()

	if err := os.Rename(tmpPath, s.walPath); err != nil {
		// Best-effort reopen original walPath if rename failed
		if rf, rerr := os.OpenFile(s.walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644); rerr == nil {
			s.file = rf
		}
		_ = os.Remove(tmpPath)
		s.compacting = false
		s.compactDelta = nil
		return err
	}

	newFile, err := os.OpenFile(s.walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		s.compacting = false
		s.compactDelta = nil
		return err
	}
	s.file = newFile
	s.compacting = false
	s.compactDelta = nil
	return nil
}

// Close flushes and closes the store and releases the directory lock. Idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	f := s.file
	s.file = nil
	l := s.lock
	s.lock = nil
	s.compacting = false
	s.compactDelta = nil
	s.mu.Unlock()

	var closeErr error
	if f != nil {
		if s.opts.SyncWrites {
			_ = f.Sync()
		}
		closeErr = f.Close()
	}
	releaseDir(l)
	return closeErr
}
