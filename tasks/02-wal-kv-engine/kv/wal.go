package kv

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
)

const (
	frameHeaderSize = 16
	framePut        = 1
	frameDelete     = 2
	frameBatch      = 3
)

var walMagic = [4]byte{'A', 'K', 'V', '1'}

type walEntry struct {
	key      []byte
	value    []byte
	expireAt int64 // UnixNano; 0 means no expiration
	delete   bool
}

type walFrame struct {
	frameType uint8
	entries   []walEntry
}

// encodeFrame builds a binary frame:
//   magic[4] | crc32[4] | payloadLen[4] | type[1] | reserved[3] | payload
//
// CRC32 covers header[8:16] plus payload.
func encodeFrame(frameType uint8, entries []walEntry) []byte {
	var payload bytes.Buffer
	switch frameType {
	case framePut, frameDelete:
		e := entries[0]
		writeBytes(&payload, e.key)
		if frameType == framePut {
			writeBytes(&payload, e.value)
			_ = binary.Write(&payload, binary.BigEndian, e.expireAt)
		}
	case frameBatch:
		_ = binary.Write(&payload, binary.BigEndian, uint32(len(entries)))
		for _, e := range entries {
			if e.delete {
				payload.WriteByte(frameDelete)
			} else {
				payload.WriteByte(framePut)
			}
			writeBytes(&payload, e.key)
			if !e.delete {
				writeBytes(&payload, e.value)
				_ = binary.Write(&payload, binary.BigEndian, e.expireAt)
			}
		}
	}

	frame := make([]byte, frameHeaderSize+payload.Len())
	copy(frame[0:4], walMagic[:])
	binary.BigEndian.PutUint32(frame[8:12], uint32(payload.Len()))
	frame[12] = frameType
	copy(frame[frameHeaderSize:], payload.Bytes())
	crc := crc32.ChecksumIEEE(frame[8:])
	binary.BigEndian.PutUint32(frame[4:8], crc)
	return frame
}

func writeBytes(buf *bytes.Buffer, b []byte) {
	_ = binary.Write(buf, binary.BigEndian, uint32(len(b)))
	buf.Write(b)
}

func readBytes(data []byte, off int) ([]byte, int, error) {
	if off+4 > len(data) {
		return nil, 0, ioErrUnexpectedEOF
	}
	n := int(binary.BigEndian.Uint32(data[off : off+4]))
	off += 4
	if n < 0 || off+n > len(data) {
		return nil, 0, ioErrUnexpectedEOF
	}
	out := make([]byte, n)
	copy(out, data[off:off+n])
	return out, off + n, nil
}

var ioErrUnexpectedEOF = fmt.Errorf("unexpected EOF")

// parseFrame validates a frame at data[off] and returns its parsed entries and total length.
func parseFrame(data []byte, off int) (walFrame, int, error) {
	if off+frameHeaderSize > len(data) {
		return walFrame{}, 0, ioErrUnexpectedEOF
	}
	if !bytes.Equal(data[off:off+4], walMagic[:]) {
		return walFrame{}, 0, fmt.Errorf("bad magic")
	}
	wantCRC := binary.BigEndian.Uint32(data[off+4 : off+8])
	payloadLen := int(binary.BigEndian.Uint32(data[off+8 : off+12]))
	frameType := data[off+12]
	end := off + frameHeaderSize + payloadLen
	if payloadLen < 0 || end > len(data) {
		return walFrame{}, 0, ioErrUnexpectedEOF
	}
	gotCRC := crc32.ChecksumIEEE(data[off+8 : end])
	if gotCRC != wantCRC {
		return walFrame{}, 0, fmt.Errorf("crc mismatch")
	}
	payload := data[off+frameHeaderSize : end]
	frame := walFrame{frameType: frameType}

	switch frameType {
	case framePut, frameDelete:
		key, pos, err := readBytes(payload, 0)
		if err != nil {
			return walFrame{}, 0, err
		}
		e := walEntry{key: key, delete: frameType == frameDelete}
		if frameType == framePut {
			value, next, err := readBytes(payload, pos)
			if err != nil {
				return walFrame{}, 0, err
			}
			pos = next
			if pos+8 > len(payload) {
				return walFrame{}, 0, ioErrUnexpectedEOF
			}
			e.value = value
			e.expireAt = int64(binary.BigEndian.Uint64(payload[pos : pos+8]))
		}
		frame.entries = []walEntry{e}
	case frameBatch:
		if len(payload) < 4 {
			return walFrame{}, 0, ioErrUnexpectedEOF
		}
		count := int(binary.BigEndian.Uint32(payload[0:4]))
		pos := 4
		for i := 0; i < count; i++ {
			if pos >= len(payload) {
				return walFrame{}, 0, ioErrUnexpectedEOF
			}
			opType := payload[pos]
			pos++
			if opType != framePut && opType != frameDelete {
				return walFrame{}, 0, fmt.Errorf("bad op type")
			}
			key, next, err := readBytes(payload, pos)
			if err != nil {
				return walFrame{}, 0, err
			}
			pos = next
			e := walEntry{key: key, delete: opType == frameDelete}
			if opType == framePut {
				value, next, err := readBytes(payload, pos)
				if err != nil {
					return walFrame{}, 0, err
				}
				pos = next
				if pos+8 > len(payload) {
					return walFrame{}, 0, ioErrUnexpectedEOF
				}
				e.value = value
				e.expireAt = int64(binary.BigEndian.Uint64(payload[pos : pos+8]))
				pos += 8
			}
			frame.entries = append(frame.entries, e)
		}
		if pos != len(payload) {
			return walFrame{}, 0, fmt.Errorf("trailing payload bytes")
		}
	default:
		return walFrame{}, 0, fmt.Errorf("unknown frame type")
	}
	return frame, end - off, nil
}

// hasValidFrameLater reports whether any well-formed frame begins after `from`.
// Used to distinguish mid-log corruption from a torn/trailing tail write.
func hasValidFrameLater(data []byte, from int) bool {
	for off := from + 1; off+frameHeaderSize <= len(data); off++ {
		if !bytes.Equal(data[off:off+4], walMagic[:]) {
			continue
		}
		if _, _, err := parseFrame(data, off); err == nil {
			return true
		}
	}
	return false
}

// replayWAL reads wal.log, applies committed frames, and truncates any torn tail.
func (s *Store) replayWAL() error {
	data, err := os.ReadFile(s.walPath)
	if err != nil {
		return err
	}
	validEnd := 0
	for off := 0; off < len(data); {
		frame, size, err := parseFrame(data, off)
		if err != nil {
			if hasValidFrameLater(data, off) {
				return fmt.Errorf("%w: frame at offset %d: %v", ErrCorruptedWAL, off, err)
			}
			// Torn tail or trailing garbage: discard everything from validEnd on.
			break
		}
		for _, entry := range frame.entries {
			s.applyEntry(entry)
		}
		off += size
		validEnd = off
	}
	if validEnd != len(data) {
		if err := os.Truncate(s.walPath, int64(validEnd)); err != nil {
			return err
		}
	}
	s.walOffset = int64(validEnd)
	return nil
}

// appendFrame writes a complete frame in one write and optionally fsyncs.
func (s *Store) appendFrame(frame []byte) error {
	if _, err := s.file.Write(frame); err != nil {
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

// snapshotFrames encodes active entries as a single atomic batch frame.
func (s *Store) snapshotFrames(nowNano int64) []byte {
	entries := make([]walEntry, 0, len(s.data))
	for k, item := range s.data {
		if item.expireAt > 0 && nowNano >= item.expireAt {
			continue
		}
		entries = append(entries, walEntry{
			key:      []byte(k),
			value:    append([]byte(nil), item.value...),
			expireAt: item.expireAt,
		})
	}
	// Deterministic order for reproducible WAL files.
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].key, entries[j].key) < 0
	})
	return encodeFrame(frameBatch, entries)
}

type storedValue struct {
	value    []byte
	expireAt int64
}

func (s *Store) applyEntry(e walEntry) {
	if e.delete || (e.expireAt > 0 && s.opts.Now().UnixNano() >= e.expireAt) {
		delete(s.data, string(e.key))
		return
	}
	s.data[string(e.key)] = storedValue{
		value:    e.value,
		expireAt: e.expireAt,
	}
}
