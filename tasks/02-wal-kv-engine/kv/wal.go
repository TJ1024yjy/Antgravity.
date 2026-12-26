package kv

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"strings"
)

// Binary WAL frame layout (little-endian):
//
//	[0:4]   Magic       ("WAL1")
//	[4]     Version     (1)
//	[5]     RecordType  (1=Put, 2=Delete, 3=Batch)
//	[6:8]   Reserved    (0)
//	[8:12]  PayloadLen  (uint32)
//	[12:16] CRC32C      (uint32 over header[0:12] concatenated with payload)
//	[16:..] Payload
//
// Payloads:
//
//	Put:    hasTTL(u8) expireAt(i64) keyLen(u32) valLen(u32) key val
//	Delete: keyLen(u32) key
//	Batch:  opCount(u32) { opType(u8) [Put or Delete payload] }...
const (
	walMagic      = "WAL1"
	walVersion    = 1
	walHeaderSize = 16

	recPut    uint8 = 1
	recDelete uint8 = 2
	recBatch  uint8 = 3

	putMetaSize    = 1 + 8 + 4 + 4 // hasTTL + expireAt + keyLen + valLen
	deleteMetaSize = 4             // keyLen

	scanChunkSize       = 64 * 1024
	maxInMemScanPayload = 16 << 20
)

var (
	walMagicBytes = []byte(walMagic)
	crcTable      = crc32.MakeTable(crc32.Castagnoli)
)

type encodedBatchOp struct {
	opType   OpType
	key      []byte
	value    []byte
	hasTTL   bool
	expireAt int64
}

func frameCRC(hdr12, payload []byte) uint32 {
	c := crc32.Update(0, crcTable, hdr12)
	return crc32.Update(c, crcTable, payload)
}

func writeHeader(dst []byte, recType uint8, payloadLen uint32) {
	copy(dst[0:4], walMagic)
	dst[4] = walVersion
	dst[5] = recType
	dst[6] = 0
	dst[7] = 0
	binary.LittleEndian.PutUint32(dst[8:12], payloadLen)
	crc := frameCRC(dst[:12], dst[walHeaderSize:walHeaderSize+int(payloadLen)])
	binary.LittleEndian.PutUint32(dst[12:16], crc)
}

func growBuf(buf []byte, n int) []byte {
	if cap(buf) >= n {
		return buf[:n]
	}
	return make([]byte, n)
}

func encodePutFrame(buf []byte, key, value []byte, hasTTL bool, expireAt int64) ([]byte, error) {
	payloadLen := uint64(putMetaSize) + uint64(len(key)) + uint64(len(value))
	if payloadLen > math.MaxUint32 {
		return nil, fmt.Errorf("kv: record payload too large: %d bytes", payloadLen)
	}
	total := walHeaderSize + int(payloadLen)
	frame := growBuf(buf, total)

	off := walHeaderSize
	if hasTTL {
		frame[off] = 1
		binary.LittleEndian.PutUint64(frame[off+1:off+9], uint64(expireAt))
	} else {
		frame[off] = 0
		binary.LittleEndian.PutUint64(frame[off+1:off+9], 0)
	}
	binary.LittleEndian.PutUint32(frame[off+9:off+13], uint32(len(key)))
	binary.LittleEndian.PutUint32(frame[off+13:off+17], uint32(len(value)))
	off += putMetaSize
	off += copy(frame[off:], key)
	copy(frame[off:], value)

	writeHeader(frame, recPut, uint32(payloadLen))
	return frame, nil
}

func encodeDeleteFrame(buf []byte, key []byte) ([]byte, error) {
	payloadLen := uint64(deleteMetaSize) + uint64(len(key))
	if payloadLen > math.MaxUint32 {
		return nil, fmt.Errorf("kv: record payload too large: %d bytes", payloadLen)
	}
	total := walHeaderSize + int(payloadLen)
	frame := growBuf(buf, total)

	off := walHeaderSize
	binary.LittleEndian.PutUint32(frame[off:off+4], uint32(len(key)))
	copy(frame[off+4:], key)

	writeHeader(frame, recDelete, uint32(payloadLen))
	return frame, nil
}

func encodeBatchFrame(buf []byte, ops []encodedBatchOp) ([]byte, error) {
	payloadLen := uint64(4) // opCount
	for _, op := range ops {
		switch op.opType {
		case OpPut:
			payloadLen += 1 + uint64(putMetaSize) + uint64(len(op.key)) + uint64(len(op.value))
		case OpDelete:
			payloadLen += 1 + uint64(deleteMetaSize) + uint64(len(op.key))
		default:
			return nil, fmt.Errorf("kv: invalid op type %d", op.opType)
		}
		if payloadLen > math.MaxUint32 {
			return nil, fmt.Errorf("kv: batch payload too large: %d bytes", payloadLen)
		}
	}
	total := walHeaderSize + int(payloadLen)
	frame := growBuf(buf, total)

	off := walHeaderSize
	binary.LittleEndian.PutUint32(frame[off:off+4], uint32(len(ops)))
	off += 4

	for _, op := range ops {
		frame[off] = uint8(op.opType)
		off++
		switch op.opType {
		case OpPut:
			if op.hasTTL {
				frame[off] = 1
				binary.LittleEndian.PutUint64(frame[off+1:off+9], uint64(op.expireAt))
			} else {
				frame[off] = 0
				binary.LittleEndian.PutUint64(frame[off+1:off+9], 0)
			}
			binary.LittleEndian.PutUint32(frame[off+9:off+13], uint32(len(op.key)))
			binary.LittleEndian.PutUint32(frame[off+13:off+17], uint32(len(op.value)))
			off += putMetaSize
			off += copy(frame[off:], op.key)
			off += copy(frame[off:], op.value)
		case OpDelete:
			binary.LittleEndian.PutUint32(frame[off:off+4], uint32(len(op.key)))
			off += 4
			off += copy(frame[off:], op.key)
		}
	}

	writeHeader(frame, recBatch, uint32(payloadLen))
	return frame, nil
}

func parseHeader(hdr []byte) (recType uint8, payloadLen uint32, expectedCRC uint32, ok bool) {
	if len(hdr) != walHeaderSize {
		return 0, 0, 0, false
	}
	if string(hdr[0:4]) != walMagic {
		return 0, 0, 0, false
	}
	if hdr[4] != walVersion {
		return 0, 0, 0, false
	}
	t := hdr[5]
	if t != recPut && t != recDelete && t != recBatch {
		return 0, 0, 0, false
	}
	if hdr[6] != 0 || hdr[7] != 0 {
		return 0, 0, 0, false
	}
	return t, binary.LittleEndian.Uint32(hdr[8:12]), binary.LittleEndian.Uint32(hdr[12:16]), true
}

func parsePutPayload(p []byte, copyData bool) (op encodedBatchOp, n int, err error) {
	if len(p) < putMetaSize {
		return op, 0, errors.New("truncated put payload")
	}
	hasTTLByte := p[0]
	if hasTTLByte > 1 {
		return op, 0, fmt.Errorf("invalid hasTTL flag %d", hasTTLByte)
	}
	expireAt := int64(binary.LittleEndian.Uint64(p[1:9]))
	if hasTTLByte == 0 && expireAt != 0 {
		return op, 0, errors.New("non-zero expireAt without TTL flag")
	}
	keyLen := uint64(binary.LittleEndian.Uint32(p[9:13]))
	valLen := uint64(binary.LittleEndian.Uint32(p[13:17]))
	if keyLen == 0 {
		return op, 0, errors.New("empty key in put record")
	}
	need := uint64(putMetaSize) + keyLen + valLen
	if need > uint64(len(p)) {
		return op, 0, errors.New("truncated put key/value")
	}
	keyEnd := putMetaSize + int(keyLen)
	valEnd := keyEnd + int(valLen)
	op = encodedBatchOp{
		opType:   OpPut,
		hasTTL:   hasTTLByte == 1,
		expireAt: expireAt,
	}
	if copyData {
		op.key = cloneBytes(p[putMetaSize:keyEnd])
		op.value = cloneBytes(p[keyEnd:valEnd])
	}
	return op, valEnd, nil
}

func parseDeletePayload(p []byte, copyData bool) (op encodedBatchOp, n int, err error) {
	if len(p) < deleteMetaSize {
		return op, 0, errors.New("truncated delete payload")
	}
	keyLen := uint64(binary.LittleEndian.Uint32(p[0:4]))
	if keyLen == 0 {
		return op, 0, errors.New("empty key in delete record")
	}
	need := uint64(deleteMetaSize) + keyLen
	if need > uint64(len(p)) {
		return op, 0, errors.New("truncated delete key")
	}
	keyEnd := deleteMetaSize + int(keyLen)
	op = encodedBatchOp{opType: OpDelete}
	if copyData {
		op.key = cloneBytes(p[deleteMetaSize:keyEnd])
	}
	return op, keyEnd, nil
}

func decodeRecord(recType uint8, payload []byte, copyData bool) ([]encodedBatchOp, error) {
	switch recType {
	case recPut:
		op, n, err := parsePutPayload(payload, copyData)
		if err != nil {
			return nil, err
		}
		if n != len(payload) {
			return nil, errors.New("trailing bytes in put payload")
		}
		if !copyData {
			return nil, nil
		}
		return []encodedBatchOp{op}, nil

	case recDelete:
		op, n, err := parseDeletePayload(payload, copyData)
		if err != nil {
			return nil, err
		}
		if n != len(payload) {
			return nil, errors.New("trailing bytes in delete payload")
		}
		if !copyData {
			return nil, nil
		}
		return []encodedBatchOp{op}, nil

	case recBatch:
		if len(payload) < 4 {
			return nil, errors.New("truncated batch header")
		}
		count := binary.LittleEndian.Uint32(payload[0:4])
		if count == 0 {
			return nil, errors.New("empty batch record")
		}
		var ops []encodedBatchOp
		if copyData {
			// Guard against absurd count values before pre-allocating.
			maxPossible := uint32((len(payload) - 4) / (1 + deleteMetaSize + 1))
			if count > maxPossible {
				return nil, errors.New("batch op count exceeds payload size")
			}
			ops = make([]encodedBatchOp, 0, count)
		}
		off := 4
		for i := uint32(0); i < count; i++ {
			if off >= len(payload) {
				return nil, errors.New("truncated batch op type")
			}
			opType := OpType(payload[off])
			off++
			var (
				op  encodedBatchOp
				n   int
				err error
			)
			switch opType {
			case OpPut:
				op, n, err = parsePutPayload(payload[off:], copyData)
			case OpDelete:
				op, n, err = parseDeletePayload(payload[off:], copyData)
			default:
				return nil, fmt.Errorf("invalid batch op type %d", opType)
			}
			if err != nil {
				return nil, err
			}
			off += n
			if copyData {
				ops = append(ops, op)
			}
		}
		if off != len(payload) {
			return nil, errors.New("trailing bytes in batch payload")
		}
		return ops, nil

	default:
		return nil, fmt.Errorf("unknown record type %d", recType)
	}
}

func matchesMagicPrefix(b []byte) bool {
	if len(b) >= len(walMagic) {
		return string(b[:len(walMagic)]) == walMagic
	}
	return strings.HasPrefix(walMagic, string(b))
}

func isAllZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func isFileRangeAllZero(f *os.File, start, end int64) (bool, error) {
	buf := make([]byte, scanChunkSize)
	for pos := start; pos < end; {
		toRead := int64(len(buf))
		if end-pos < toRead {
			toRead = end - pos
		}
		n, err := f.ReadAt(buf[:toRead], pos)
		if n > 0 && !isAllZeroBytes(buf[:n]) {
			return false, nil
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		if n == 0 {
			break
		}
		pos += int64(n)
	}
	return true, nil
}

// hasValidFrameAfter scans f[startOffset:fileSize] for any fully valid WAL frame
// (matching magic, version, type, reserved, bounds, CRC32C, and structural decode).
// It uses ReadAt so the caller's file offset is untouched.
func hasValidFrameAfter(f *os.File, startOffset, fileSize int64) (bool, error) {
	if fileSize-startOffset < walHeaderSize {
		return false, nil
	}
	buf := make([]byte, scanChunkSize+len(walMagic)-1)
	var hdr [walHeaderSize]byte
	var scratch []byte

	for pos := startOffset; pos <= fileSize-walHeaderSize; {
		toRead := int64(len(buf))
		if fileSize-pos < toRead {
			toRead = fileSize - pos
		}
		n, err := f.ReadAt(buf[:toRead], pos)
		if err != nil && !errors.Is(err, io.EOF) {
			return false, err
		}
		if n < walHeaderSize {
			break
		}
		chunk := buf[:n]
		searchFrom := 0
		for searchFrom <= len(chunk)-len(walMagic) {
			idx := bytes.Index(chunk[searchFrom:], walMagicBytes)
			if idx < 0 {
				break
			}
			cand := pos + int64(searchFrom+idx)
			searchFrom += idx + 1

			if cand+walHeaderSize > fileSize {
				break
			}
			if _, rerr := f.ReadAt(hdr[:], cand); rerr != nil {
				if errors.Is(rerr, io.EOF) {
					continue
				}
				return false, rerr
			}
			recType, payloadLen, expectedCRC, ok := parseHeader(hdr[:])
			if !ok {
				continue
			}
			if uint64(payloadLen) > uint64(fileSize-cand-walHeaderSize) {
				continue
			}
			payloadStart := cand + walHeaderSize
			if payloadLen <= maxInMemScanPayload {
				scratch = growBuf(scratch, int(payloadLen))
				if _, rerr := f.ReadAt(scratch, payloadStart); rerr != nil {
					if errors.Is(rerr, io.EOF) {
						continue
					}
					return false, rerr
				}
				if frameCRC(hdr[:12], scratch) != expectedCRC {
					continue
				}
				if _, derr := decodeRecord(recType, scratch, false); derr != nil {
					continue
				}
				return true, nil
			}
			// Stream CRC check for very large candidate payloads.
			c := crc32.Update(0, crcTable, hdr[:12])
			streamBuf := make([]byte, scanChunkSize)
			rem := int64(payloadLen)
			cur := payloadStart
			readFailed := false
			for rem > 0 {
				step := int64(len(streamBuf))
				if rem < step {
					step = rem
				}
				rn, rerr := f.ReadAt(streamBuf[:step], cur)
				if rn > 0 {
					c = crc32.Update(c, crcTable, streamBuf[:rn])
					cur += int64(rn)
					rem -= int64(rn)
				}
				if rerr != nil && rem > 0 {
					readFailed = true
					break
				}
			}
			if !readFailed && c == expectedCRC {
				return true, nil
			}
		}
		if n < len(buf) {
			break
		}
		pos += int64(scanChunkSize)
	}
	return false, nil
}

// replayWAL replays all valid records from f into data and truncates any torn/garbage
// tail record. Mid-log corruption returns an error wrapping ErrCorruptedWAL.
func replayWAL(f *os.File, data map[string]entry) (int64, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, err
	}
	fileSize := info.Size()
	if fileSize == 0 {
		return 0, nil
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, err
	}

	br := bufio.NewReaderSize(f, scanChunkSize)
	var hdr [walHeaderSize]byte
	var payloadBuf []byte
	var offset int64
	truncated := false

	for offset < fileSize {
		remaining := fileSize - offset
		if remaining < walHeaderSize {
			tail := make([]byte, remaining)
			if _, err := io.ReadFull(br, tail); err != nil {
				return 0, err
			}
			if offset == 0 && !isAllZeroBytes(tail) && !matchesMagicPrefix(tail) {
				return 0, fmt.Errorf("%w: invalid wal header bytes at offset 0", ErrCorruptedWAL)
			}
			truncated = true
			break
		}

		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return 0, err
		}
		recType, payloadLen, expectedCRC, ok := parseHeader(hdr[:])
		if !ok {
			hasMore, err := hasValidFrameAfter(f, offset+1, fileSize)
			if err != nil {
				return 0, err
			}
			if hasMore {
				return 0, fmt.Errorf("%w: corrupted frame header at offset %d", ErrCorruptedWAL, offset)
			}
			if offset == 0 {
				allZero, err := isFileRangeAllZero(f, 0, fileSize)
				if err != nil {
					return 0, err
				}
				if !allZero {
					return 0, fmt.Errorf("%w: invalid wal magic at offset 0", ErrCorruptedWAL)
				}
			}
			truncated = true
			break
		}

		if uint64(payloadLen) > uint64(remaining-walHeaderSize) {
			hasMore, err := hasValidFrameAfter(f, offset+1, fileSize)
			if err != nil {
				return 0, err
			}
			if hasMore {
				return 0, fmt.Errorf("%w: corrupted payload length at offset %d", ErrCorruptedWAL, offset)
			}
			truncated = true
			break
		}

		payloadBuf = growBuf(payloadBuf, int(payloadLen))
		if _, err := io.ReadFull(br, payloadBuf); err != nil {
			return 0, err
		}
		frameEnd := offset + walHeaderSize + int64(payloadLen)
		if frameCRC(hdr[:12], payloadBuf) != expectedCRC {
			if frameEnd < fileSize {
				return 0, fmt.Errorf("%w: crc mismatch at offset %d", ErrCorruptedWAL, offset)
			}
			// Mismatch on the final frame of the file is treated as a torn write.
			truncated = true
			break
		}

		ops, err := decodeRecord(recType, payloadBuf, true)
		if err != nil {
			return 0, fmt.Errorf("%w: malformed payload at offset %d: %v", ErrCorruptedWAL, offset, err)
		}
		for _, op := range ops {
			switch op.opType {
			case OpPut:
				data[string(op.key)] = entry{
					value:    op.value,
					hasTTL:   op.hasTTL,
					expireAt: op.expireAt,
				}
			case OpDelete:
				delete(data, string(op.key))
			}
		}
		offset = frameEnd
	}

	if truncated {
		if err := f.Truncate(offset); err != nil {
			return 0, err
		}
		if err := f.Sync(); err != nil {
			return 0, err
		}
	}
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return 0, err
	}
	return offset, nil
}
