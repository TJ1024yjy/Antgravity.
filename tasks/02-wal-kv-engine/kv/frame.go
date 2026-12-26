package kv

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

var errBadFrame = errors.New("kv: bad wal frame")

const frameMagic uint32 = 0x57414C31 // "1WAL"

// encodeFrame builds one atomic frame:
//
//	magic u32 | count u32 | entries... | crc32 u32
//	entry: typ u8 | klen u32 | vlen u32 | expireAt i64 | key | value
//
// CRC covers everything before it, so a torn or bit-flipped frame is
// always detected, and multi-entry batch frames fail as a whole.
func encodeFrame(entries []walEntry) []byte {
	buf := make([]byte, 0, 64)
	buf = binary.LittleEndian.AppendUint32(buf, frameMagic)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(entries)))
	for _, e := range entries {
		buf = append(buf, e.typ)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.key)))
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(e.value)))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(e.expireAt))
		buf = append(buf, e.key...)
		buf = append(buf, e.value...)
	}
	buf = binary.LittleEndian.AppendUint32(buf, crc32.ChecksumIEEE(buf))
	return buf
}

// decodeFrame parses the frame at the start of b. next is the number of
// bytes consumed. Any truncation, bad magic or CRC mismatch yields
// errBadFrame.
func decodeFrame(b []byte) (entries []walEntry, next int, err error) {
	if len(b) < 8 {
		return nil, 0, errBadFrame
	}
	if binary.LittleEndian.Uint32(b[0:4]) != frameMagic {
		return nil, 0, errBadFrame
	}
	count := int(binary.LittleEndian.Uint32(b[4:8]))
	pos := 8
	entries = make([]walEntry, 0, count)
	for i := 0; i < count; i++ {
		// entry header: typ(1) + klen(4) + vlen(4) + expireAt(8) = 17 bytes
		if len(b)-pos < 17 {
			return nil, 0, errBadFrame
		}
		typ := b[pos]
		klen := int(binary.LittleEndian.Uint32(b[pos+1 : pos+5]))
		vlen := int(binary.LittleEndian.Uint32(b[pos+5 : pos+9]))
		expireAt := int64(binary.LittleEndian.Uint64(b[pos+9 : pos+17]))
		pos += 17
		if klen < 0 || vlen < 0 || uint64(len(b)-pos) < uint64(klen)+uint64(vlen) {
			return nil, 0, errBadFrame
		}
		key := b[pos : pos+klen]
		pos += klen
		val := b[pos : pos+vlen]
		pos += vlen
		entries = append(entries, walEntry{typ: typ, key: key, value: val, expireAt: expireAt})
	}
	if len(b)-pos < 4 {
		return nil, 0, errBadFrame
	}
	stored := binary.LittleEndian.Uint32(b[pos : pos+4])
	if stored != crc32.ChecksumIEEE(b[:pos]) {
		return nil, 0, errBadFrame
	}
	return entries, pos + 4, nil
}

// validFrameExistsAfter reports whether the region starting at off
// contains at least one fully valid frame (used to distinguish mid-log
// corruption from a tail torn write).
func validFrameExistsAfter(data []byte, off int) bool {
	if off < 0 || off >= len(data) {
		return false
	}
	var magicBuf [4]byte
	binary.LittleEndian.PutUint32(magicBuf[:], frameMagic)
	for i := off; i+4 <= len(data); i++ {
		if data[i] != magicBuf[0] || data[i+1] != magicBuf[1] ||
			data[i+2] != magicBuf[2] || data[i+3] != magicBuf[3] {
			continue
		}
		if _, _, err := decodeFrame(data[i:]); err == nil {
			return true
		}
	}
	return false
}
