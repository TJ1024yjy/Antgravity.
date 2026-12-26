package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"time"
)

const (
	walMagic       = "WAL1"
	walVersion     = uint8(1)
	walHeaderSize  = 4 + 1 + 4 + 4 // magic(4) + version(1) + payloadLen(4) + crc32(4)
	walOpPut       = uint8(1)
	walOpDelete    = uint8(2)
	walMaxPayload  = 512 * 1024 * 1024 // 512 MiB sanity bound
)

type walOp struct {
	typ      uint8
	expireAt int64 // 0 means no expiration; >0 means absolute UnixNano deadline
	key      []byte
	value    []byte
}

func encodeFrame(ops []walOp) []byte {
	payloadLen := 4 // opCount
	for _, op := range ops {
		payloadLen += 1 + 8 + 4 + len(op.key) + 4 + len(op.value)
	}
	buf := make([]byte, walHeaderSize+payloadLen)
	copy(buf[0:4], walMagic)
	buf[4] = walVersion
	binary.LittleEndian.PutUint32(buf[5:9], uint32(payloadLen))

	pos := walHeaderSize
	binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(ops)))
	pos += 4
	for _, op := range ops {
		buf[pos] = op.typ
		pos++
		binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(op.expireAt))
		pos += 8
		binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(op.key)))
		pos += 4
		copy(buf[pos:], op.key)
		pos += len(op.key)
		binary.LittleEndian.PutUint32(buf[pos:pos+4], uint32(len(op.value)))
		pos += 4
		copy(buf[pos:], op.value)
		pos += len(op.value)
	}

	crc := crc32.ChecksumIEEE(buf[4:5])
	crc = crc32.Update(crc, crc32.IEEETable, buf[5:9])
	crc = crc32.Update(crc, crc32.IEEETable, buf[walHeaderSize:])
	binary.LittleEndian.PutUint32(buf[9:13], crc)
	return buf
}

func verifyFrameAt(data []byte, off int64) (int64, bool) {
	if off < 0 || off+walHeaderSize > int64(len(data)) {
		return 0, false
	}
	if string(data[off:off+4]) != walMagic || data[off+4] != walVersion {
		return 0, false
	}
	payloadLen := int64(binary.LittleEndian.Uint32(data[off+5 : off+9]))
	if payloadLen < 4 || payloadLen > walMaxPayload {
		return 0, false
	}
	frameEnd := off + walHeaderSize + payloadLen
	if frameEnd > int64(len(data)) {
		return 0, false
	}
	wantCRC := binary.LittleEndian.Uint32(data[off+9 : off+13])
	gotCRC := crc32.ChecksumIEEE(data[off+4 : off+9])
	gotCRC = crc32.Update(gotCRC, crc32.IEEETable, data[off+walHeaderSize:frameEnd])
	if gotCRC != wantCRC {
		return 0, false
	}
	return frameEnd, true
}

func hasValidFrameAfter(data []byte, start int64) bool {
	if start < 0 {
		start = 0
	}
	limit := int64(len(data)) - walHeaderSize
	for i := start; i <= limit; i++ {
		if data[i] == 'W' && data[i+1] == 'A' && data[i+2] == 'L' && data[i+3] == '1' {
			if _, ok := verifyFrameAt(data, i); ok {
				return true
			}
		}
	}
	return false
}

func decodePayload(payload []byte) ([]walOp, error) {
	if len(payload) < 4 {
		return nil, ErrCorruptedWAL
	}
	opCount := int(binary.LittleEndian.Uint32(payload[0:4]))
	if opCount < 0 {
		return nil, ErrCorruptedWAL
	}
	pos := 4
	ops := make([]walOp, 0, opCount)
	for i := 0; i < opCount; i++ {
		if pos+1+8+4 > len(payload) {
			return nil, ErrCorruptedWAL
		}
		typ := payload[pos]
		pos++
		expireAt := int64(binary.LittleEndian.Uint64(payload[pos : pos+8]))
		pos += 8
		keyLen := int(binary.LittleEndian.Uint32(payload[pos : pos+4]))
		pos += 4
		if keyLen <= 0 || pos+keyLen+4 > len(payload) {
			return nil, ErrCorruptedWAL
		}
		key := make([]byte, keyLen)
		copy(key, payload[pos:pos+keyLen])
		pos += keyLen

		valLen := int(binary.LittleEndian.Uint32(payload[pos : pos+4]))
		pos += 4
		if valLen < 0 || pos+valLen > len(payload) {
			return nil, ErrCorruptedWAL
		}
		val := make([]byte, valLen)
		copy(val, payload[pos:pos+valLen])
		pos += valLen

		if typ != walOpPut && typ != walOpDelete {
			return nil, ErrCorruptedWAL
		}
		ops = append(ops, walOp{
			typ:      typ,
			expireAt: expireAt,
			key:      key,
			value:    val,
		})
	}
	if pos != len(payload) {
		return nil, ErrCorruptedWAL
	}
	return ops, nil
}

func replayWAL(walPath string, nowFn func() time.Time) (map[string]entry, int64, error) {
	f, err := os.Open(walPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]entry), 0, nil
		}
		return nil, 0, err
	}
	data, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil {
		return nil, 0, err
	}

	out := make(map[string]entry)
	nowNano := nowFn().UnixNano()
	var off int64
	totalLen := int64(len(data))
	truncated := false

	for off < totalLen {
		rem := totalLen - off
		if rem < walHeaderSize {
			// Tail torn header
			truncated = true
			break
		}
		if string(data[off:off+4]) != walMagic || data[off+4] != walVersion {
			if hasValidFrameAfter(data, off+1) {
				return nil, 0, fmt.Errorf("%w: invalid magic at offset %d", ErrCorruptedWAL, off)
			}
			// Tail garbage
			truncated = true
			break
		}
		payloadLen := int64(binary.LittleEndian.Uint32(data[off+5 : off+9]))
		if payloadLen < 4 || payloadLen > walMaxPayload {
			if hasValidFrameAfter(data, off+walHeaderSize) {
				return nil, 0, fmt.Errorf("%w: invalid payload length at offset %d", ErrCorruptedWAL, off)
			}
			truncated = true
			break
		}
		frameEnd := off + walHeaderSize + payloadLen
		if frameEnd > totalLen {
			if hasValidFrameAfter(data, off+walHeaderSize) {
				return nil, 0, fmt.Errorf("%w: truncated mid-log frame at offset %d", ErrCorruptedWAL, off)
			}
			// Tail torn write
			truncated = true
			break
		}

		wantCRC := binary.LittleEndian.Uint32(data[off+9 : off+13])
		gotCRC := crc32.ChecksumIEEE(data[off+4 : off+9])
		gotCRC = crc32.Update(gotCRC, crc32.IEEETable, data[off+walHeaderSize:frameEnd])
		if gotCRC != wantCRC {
			if frameEnd < totalLen {
				return nil, 0, fmt.Errorf("%w: crc mismatch at offset %d", ErrCorruptedWAL, off)
			}
			// Last record CRC mismatch (tail torn write)
			truncated = true
			break
		}

		ops, err := decodePayload(data[off+walHeaderSize : frameEnd])
		if err != nil {
			if frameEnd < totalLen {
				return nil, 0, fmt.Errorf("%w: invalid payload at offset %d", ErrCorruptedWAL, off)
			}
			truncated = true
			break
		}

		for _, op := range ops {
			k := string(op.key)
			switch op.typ {
			case walOpPut:
				if op.expireAt != 0 && nowNano >= op.expireAt {
					delete(out, k)
				} else {
					out[k] = entry{
						value:    op.value,
						expireAt: op.expireAt,
					}
				}
			case walOpDelete:
				delete(out, k)
			}
		}
		off = frameEnd
	}

	if truncated {
		tf, err := os.OpenFile(walPath, os.O_RDWR, 0o644)
		if err != nil {
			return nil, 0, err
		}
		if err := tf.Truncate(off); err != nil {
			_ = tf.Close()
			return nil, 0, err
		}
		if err := tf.Sync(); err != nil {
			_ = tf.Close()
			return nil, 0, err
		}
		if err := tf.Close(); err != nil {
			return nil, 0, err
		}
	}

	return out, off, nil
}
