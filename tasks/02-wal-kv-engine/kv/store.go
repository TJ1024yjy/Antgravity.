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
	"sort"
	"sync"
	"time"
)

const (
	walFileName = "wal.log"
	headerSize  = 12 // magic(4) + payloadLen(4) + crc32(4)
	opPut       = byte(1)
	opDelete    = byte(2)
)

var walMagic = [4]byte{0x4b, 0x56, 0x57, 0x4c} // "KVWL"

var (
	dirRegistryMu sync.Mutex
	activeDirs    = make(map[string]struct{})
)

func reserveDir(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	key := filepath.Clean(abs)
	dirRegistryMu.Lock()
	defer dirRegistryMu.Unlock()
	if _, exists := activeDirs[key]; exists {
		return "", ErrDirLocked
	}
	activeDirs[key] = struct{}{}
	return key, nil
}

func releaseDir(key string) {
	dirRegistryMu.Lock()
	delete(activeDirs, key)
	dirRegistryMu.Unlock()
}

type entry struct {
	value    []byte
	expireAt int64 // UnixNano absolute deadline; 0 means no TTL
}

type recordOp struct {
	typ      byte
	key      []byte
	value    []byte
	expireAt int64
}

type Store struct {
	dir    string
	dirKey string
	opts   Options
	mu     sync.Mutex
	file   *os.File
	data   map[string]entry
	closed bool
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func encodePayload(ops []recordOp) ([]byte, error) {
	var buf bytes.Buffer
	if err := binary.Write(&buf, binary.BigEndian, uint32(len(ops))); err != nil {
		return nil, err
	}
	for _, op := range ops {
		buf.WriteByte(op.typ)
		if err := binary.Write(&buf, binary.BigEndian, uint32(len(op.key))); err != nil {
			return nil, err
		}
		buf.Write(op.key)
		if op.typ == opPut {
			if err := binary.Write(&buf, binary.BigEndian, uint32(len(op.value))); err != nil {
				return nil, err
			}
			buf.Write(op.value)
			if err := binary.Write(&buf, binary.BigEndian, op.expireAt); err != nil {
				return nil, err
			}
		}
	}
	return buf.Bytes(), nil
}

func decodePayload(payload []byte) ([]recordOp, error) {
	pos := 0
	readU32 := func() (uint32, error) {
		if pos+4 > len(payload) {
			return 0, io.ErrUnexpectedEOF
		}
		v := binary.BigEndian.Uint32(payload[pos : pos+4])
		pos += 4
		return v, nil
	}
	readU64 := func() (int64, error) {
		if pos+8 > len(payload) {
			return 0, io.ErrUnexpectedEOF
		}
		v := int64(binary.BigEndian.Uint64(payload[pos : pos+8]))
		pos += 8
		return v, nil
	}
	opCount, err := readU32()
	if err != nil {
		return nil, err
	}
	if uint64(opCount) > uint64(len(payload)) {
		return nil, fmt.Errorf("invalid op count")
	}
	ops := make([]recordOp, 0, int(opCount))
	for i := uint32(0); i < opCount; i++ {
		if pos >= len(payload) {
			return nil, io.ErrUnexpectedEOF
		}
		typ := payload[pos]
		pos++
		if typ != opPut && typ != opDelete {
			return nil, fmt.Errorf("invalid op type %d", typ)
		}
		keyLen, err := readU32()
		if err != nil {
			return nil, err
		}
		if uint64(keyLen) > uint64(len(payload)-pos) {
			return nil, io.ErrUnexpectedEOF
		}
		key := cloneBytes(payload[pos : pos+int(keyLen)])
		pos += int(keyLen)
		op := recordOp{typ: typ, key: key}
		if typ == opPut {
			valLen, err := readU32()
			if err != nil {
				return nil, err
			}
			if uint64(valLen) > uint64(len(payload)-pos) {
				return nil, io.ErrUnexpectedEOF
			}
			op.value = cloneBytes(payload[pos : pos+int(valLen)])
			pos += int(valLen)
			expireAt, err := readU64()
			if err != nil {
				return nil, err
			}
			op.expireAt = expireAt
		}
		ops = append(ops, op)
	}
	if pos != len(payload) {
		return nil, fmt.Errorf("trailing payload bytes")
	}
	return ops, nil
}

func encodeFrame(payload []byte) []byte {
	frame := make([]byte, headerSize+len(payload))
	copy(frame[0:4], walMagic[:])
	binary.BigEndian.PutUint32(frame[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[8:12], crc32.ChecksumIEEE(payload))
	copy(frame[headerSize:], payload)
	return frame
}

func writeAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func containsValidFrame(data []byte, start int) bool {
	if start < 0 {
		start = 0
	}
	for i := start; i+headerSize <= len(data); i++ {
		if !bytes.Equal(data[i:i+4], walMagic[:]) {
			continue
		}
		payloadLen := binary.BigEndian.Uint32(data[i+4 : i+8])
		if uint64(payloadLen) > uint64(len(data)-i-headerSize) {
			continue
		}
		crc := binary.BigEndian.Uint32(data[i+8 : i+12])
		payload := data[i+headerSize : i+headerSize+int(payloadLen)]
		if crc32.ChecksumIEEE(payload) == crc {
			return true
		}
	}
	return false
}

func applyRecordOp(data map[string]entry, op recordOp) {
	switch op.typ {
	case opPut:
		data[string(op.key)] = entry{value: cloneBytes(op.value), expireAt: op.expireAt}
	case opDelete:
		delete(data, string(op.key))
	}
}

func replayWAL(data []byte, nowNano int64) (map[string]entry, int, error) {
	entries := make(map[string]entry)
	offset := 0
	for offset < len(data) {
		remaining := len(data) - offset
		if remaining < headerSize {
			// Truncated header at the tail.
			return entries, offset, nil
		}
		if !bytes.Equal(data[offset:offset+4], walMagic[:]) {
			if containsValidFrame(data, offset+1) {
				return nil, offset, fmt.Errorf("%w: invalid magic at offset %d", ErrCorruptedWAL, offset)
			}
			// Tail garbage after the last committed record.
			return entries, offset, nil
		}
		payloadLen := binary.BigEndian.Uint32(data[offset+4 : offset+8])
		crc := binary.BigEndian.Uint32(data[offset+8 : offset+12])
		if uint64(payloadLen) > uint64(len(data)-offset-headerSize) {
			if containsValidFrame(data, offset+1) {
				return nil, offset, fmt.Errorf("%w: invalid length at offset %d", ErrCorruptedWAL, offset)
			}
			// Truncated last record.
			return entries, offset, nil
		}
		end := offset + headerSize + int(payloadLen)
		payload := data[offset+headerSize : end]
		if crc32.ChecksumIEEE(payload) != crc {
			if end < len(data) || containsValidFrame(data, offset+1) {
				return nil, offset, fmt.Errorf("%w: crc mismatch at offset %d", ErrCorruptedWAL, offset)
			}
			// Torn write / bit flip in the final record: ignore and truncate it.
			return entries, offset, nil
		}
		ops, err := decodePayload(payload)
		if err != nil {
			return nil, offset, fmt.Errorf("%w: %v", ErrCorruptedWAL, err)
		}
		for _, op := range ops {
			applyRecordOp(entries, op)
		}
		offset = end
	}
	for k, e := range entries {
		if e.expireAt != 0 && nowNano >= e.expireAt {
			delete(entries, k)
		}
	}
	return entries, offset, nil
}

func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	dirKey, err := reserveDir(dir)
	if err != nil {
		return nil, err
	}
	released := false
	defer func() {
		if !released {
			releaseDir(dirKey)
		}
	}()

	walPath := filepath.Join(dir, walFileName)
	var raw []byte
	raw, err = os.ReadFile(walPath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		raw = nil
	}

	nowNano := opts.Now().UnixNano()
	data, validEnd, err := replayWAL(raw, nowNano)
	if err != nil {
		return nil, err
	}
	if validEnd < len(raw) {
		if err := os.Truncate(walPath, int64(validEnd)); err != nil {
			return nil, err
		}
	}

	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	released = true
	return &Store{
		dir:    dir,
		dirKey: dirKey,
		opts:   opts,
		file:   f,
		data:   data,
	}, nil
}

func (s *Store) appendFrameLocked(ops []recordOp) error {
	payload, err := encodePayload(ops)
	if err != nil {
		return err
	}
	frame := encodeFrame(payload)
	if err := writeAll(s.file, frame); err != nil {
		return err
	}
	if s.opts.SyncWrites {
		if err := s.file.Sync(); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) putLocked(key, value []byte, expireAt int64) error {
	op := recordOp{
		typ:      opPut,
		key:      cloneBytes(key),
		value:    cloneBytes(value),
		expireAt: expireAt,
	}
	if err := s.appendFrameLocked([]recordOp{op}); err != nil {
		return err
	}
	s.data[string(key)] = entry{value: cloneBytes(value), expireAt: expireAt}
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
	return s.putLocked(key, value, 0)
}

func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	expireAt := s.opts.Now().Add(ttl).UnixNano()
	return s.putLocked(key, value, expireAt)
}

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
	if e.expireAt != 0 && s.opts.Now().UnixNano() >= e.expireAt {
		delete(s.data, string(key))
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
	op := recordOp{typ: opDelete, key: cloneBytes(key)}
	if err := s.appendFrameLocked([]recordOp{op}); err != nil {
		return err
	}
	delete(s.data, string(key))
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
	now := s.opts.Now()
	recOps := make([]recordOp, 0, len(ops))
	for _, op := range ops {
		if len(op.Key) == 0 {
			return ErrEmptyKey
		}
		switch op.Type {
		case OpPut:
			if op.TTL < 0 {
				return ErrInvalidTTL
			}
			expireAt := int64(0)
			if op.TTL > 0 {
				expireAt = now.Add(op.TTL).UnixNano()
			}
			recOps = append(recOps, recordOp{
				typ:      opPut,
				key:      cloneBytes(op.Key),
				value:    cloneBytes(op.Value),
				expireAt: expireAt,
			})
		case OpDelete:
			recOps = append(recOps, recordOp{typ: opDelete, key: cloneBytes(op.Key)})
		default:
			return fmt.Errorf("kv: invalid batch op type %d", op.Type)
		}
	}
	if err := s.appendFrameLocked(recOps); err != nil {
		return err
	}
	for _, op := range recOps {
		applyRecordOp(s.data, op)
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
	for k, e := range s.data {
		if e.expireAt != 0 && nowNano >= e.expireAt {
			delete(s.data, k)
			continue
		}
		keyBytes := []byte(k)
		if bytes.HasPrefix(keyBytes, prefix) {
			out = append(out, KV{Key: cloneBytes(keyBytes), Value: cloneBytes(e.value)})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

func (s *Store) Compact() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return ErrClosed
	}
	walPath := filepath.Join(s.dir, walFileName)
	nowNano := s.opts.Now().UnixNano()
	keys := make([]string, 0, len(s.data))
	for k, e := range s.data {
		if e.expireAt != 0 && nowNano >= e.expireAt {
			delete(s.data, k)
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)

	tmp, err := os.CreateTemp(s.dir, "wal.log.tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	removeTmp := true
	tmpClosed := false
	defer func() {
		if !tmpClosed {
			_ = tmp.Close()
		}
		if removeTmp {
			_ = os.Remove(tmpName)
		}
	}()

	for _, k := range keys {
		e := s.data[k]
		op := recordOp{
			typ:      opPut,
			key:      []byte(k),
			value:    cloneBytes(e.value),
			expireAt: e.expireAt,
		}
		payload, err := encodePayload([]recordOp{op})
		if err != nil {
			return err
		}
		if err := writeAll(tmp, encodeFrame(payload)); err != nil {
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		tmpClosed = true
		return err
	}
	tmpClosed = true

	if s.file != nil {
		if err := s.file.Close(); err != nil {
			s.file = nil
			if nf, oerr := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644); oerr == nil {
				s.file = nf
			}
			return err
		}
		s.file = nil
	}

	if err := os.Rename(tmpName, walPath); err != nil {
		if nf, oerr := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644); oerr == nil {
			s.file = nf
		}
		return err
	}
	removeTmp = false

	nf, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.file = nf
	if df, err := os.Open(s.dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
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
	var err error
	if s.file != nil {
		err = s.file.Close()
		s.file = nil
	}
	releaseDir(s.dirKey)
	return err
}
