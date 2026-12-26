package kv

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
)

var walMagic = [4]byte{'W', 'A', 'L', '1'}

const (
	walVersion    uint8 = 1
	walHeaderSize       = 16

	recPut    uint8 = 1
	recDelete uint8 = 2
	recBatch  uint8 = 3
)

type walBatchOp struct {
	opType       OpType
	keyStr       string
	keyBytes     []byte
	value        []byte
	hasTTL       bool
	expireAtNano int64
}

type walRecord struct {
	recType      uint8
	keyStr       string
	value        []byte
	hasTTL       bool
	expireAtNano int64
	batchOps     []walBatchOp
}

func frameCRC(headerPrefix []byte, payload []byte) uint32 {
	c := crc32.Update(0, crc32.IEEETable, headerPrefix)
	return crc32.Update(c, crc32.IEEETable, payload)
}

func finalizeFrame(recType uint8, buf []byte) []byte {
	payloadLen := len(buf) - walHeaderSize
	copy(buf[0:4], walMagic[:])
	buf[4] = walVersion
	buf[5] = recType
	binary.BigEndian.PutUint16(buf[6:8], 0)
	binary.BigEndian.PutUint32(buf[8:12], uint32(payloadLen))
	crc := frameCRC(buf[0:12], buf[walHeaderSize:])
	binary.BigEndian.PutUint32(buf[12:16], crc)
	return buf
}

func encodePutFrame(key, value []byte, hasTTL bool, expireAtNano int64) []byte {
	payloadLen := 1 + 8 + 4 + 4 + len(key) + len(value)
	buf := make([]byte, walHeaderSize+payloadLen)
	pos := walHeaderSize
	if hasTTL {
		buf[pos] = 1
		binary.BigEndian.PutUint64(buf[pos+1:pos+9], uint64(expireAtNano))
	} else {
		buf[pos] = 0
		binary.BigEndian.PutUint64(buf[pos+1:pos+9], 0)
	}
	pos += 9
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(key)))
	pos += 4
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(value)))
	pos += 4
	copy(buf[pos:], key)
	pos += len(key)
	copy(buf[pos:], value)
	return finalizeFrame(recPut, buf)
}

func encodeDeleteFrame(key []byte) []byte {
	payloadLen := 4 + len(key)
	buf := make([]byte, walHeaderSize+payloadLen)
	pos := walHeaderSize
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(key)))
	pos += 4
	copy(buf[pos:], key)
	return finalizeFrame(recDelete, buf)
}

func encodeBatchFrame(ops []walBatchOp) []byte {
	payloadLen := 4
	for i := range ops {
		op := &ops[i]
		payloadLen++ // opType
		if op.opType == OpPut {
			payloadLen += 1 + 8 + 4 + 4 + len(op.keyBytes) + len(op.value)
		} else {
			payloadLen += 4 + len(op.keyBytes)
		}
	}
	buf := make([]byte, walHeaderSize+payloadLen)
	pos := walHeaderSize
	binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(ops)))
	pos += 4
	for i := range ops {
		op := &ops[i]
		buf[pos] = uint8(op.opType)
		pos++
		if op.opType == OpPut {
			if op.hasTTL {
				buf[pos] = 1
				binary.BigEndian.PutUint64(buf[pos+1:pos+9], uint64(op.expireAtNano))
			} else {
				buf[pos] = 0
				binary.BigEndian.PutUint64(buf[pos+1:pos+9], 0)
			}
			pos += 9
			binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(op.keyBytes)))
			pos += 4
			binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(op.value)))
			pos += 4
			copy(buf[pos:], op.keyBytes)
			pos += len(op.keyBytes)
			copy(buf[pos:], op.value)
			pos += len(op.value)
		} else {
			binary.BigEndian.PutUint32(buf[pos:pos+4], uint32(len(op.keyBytes)))
			pos += 4
			copy(buf[pos:], op.keyBytes)
			pos += len(op.keyBytes)
		}
	}
	return finalizeFrame(recBatch, buf)
}

func decodePayload(recType uint8, payload []byte) (walRecord, error) {
	switch recType {
	case recPut:
		if len(payload) < 17 {
			return walRecord{}, fmt.Errorf("%w: put payload too short", ErrCorruptedWAL)
		}
		ttlFlag := payload[0]
		if ttlFlag != 0 && ttlFlag != 1 {
			return walRecord{}, fmt.Errorf("%w: invalid ttl flag %d", ErrCorruptedWAL, ttlFlag)
		}
		expireAtNano := int64(binary.BigEndian.Uint64(payload[1:9]))
		if ttlFlag == 0 && expireAtNano != 0 {
			return walRecord{}, fmt.Errorf("%w: non-zero expireAt with hasTTL=0", ErrCorruptedWAL)
		}
		keyLen := binary.BigEndian.Uint32(payload[9:13])
		valLen := binary.BigEndian.Uint32(payload[13:17])
		if keyLen == 0 {
			return walRecord{}, fmt.Errorf("%w: empty key in put record", ErrCorruptedWAL)
		}
		if int64(len(payload)-17) != int64(keyLen)+int64(valLen) {
			return walRecord{}, fmt.Errorf("%w: put payload length mismatch", ErrCorruptedWAL)
		}
		keyStart := 17
		valStart := keyStart + int(keyLen)
		keyStr := string(payload[keyStart:valStart])
		val := cloneBytes(payload[valStart:])
		return walRecord{
			recType:      recPut,
			keyStr:       keyStr,
			value:        val,
			hasTTL:       ttlFlag == 1,
			expireAtNano: expireAtNano,
		}, nil

	case recDelete:
		if len(payload) < 5 {
			return walRecord{}, fmt.Errorf("%w: delete payload too short", ErrCorruptedWAL)
		}
		keyLen := binary.BigEndian.Uint32(payload[0:4])
		if keyLen == 0 {
			return walRecord{}, fmt.Errorf("%w: empty key in delete record", ErrCorruptedWAL)
		}
		if int64(len(payload)-4) != int64(keyLen) {
			return walRecord{}, fmt.Errorf("%w: delete payload length mismatch", ErrCorruptedWAL)
		}
		return walRecord{
			recType: recDelete,
			keyStr:  string(payload[4:]),
		}, nil

	case recBatch:
		if len(payload) < 4 {
			return walRecord{}, fmt.Errorf("%w: batch payload too short", ErrCorruptedWAL)
		}
		opCount := binary.BigEndian.Uint32(payload[0:4])
		if opCount == 0 {
			return walRecord{}, fmt.Errorf("%w: empty batch record", ErrCorruptedWAL)
		}
		// Each op takes at least 6 bytes (1 byte type + 4 byte keyLen + 1 byte key).
		if uint64(opCount)*6 > uint64(len(payload)-4) {
			return walRecord{}, fmt.Errorf("%w: batch opCount exceeds payload bounds", ErrCorruptedWAL)
		}
		ops := make([]walBatchOp, 0, opCount)
		pos := 4
		for i := uint32(0); i < opCount; i++ {
			if pos >= len(payload) {
				return walRecord{}, fmt.Errorf("%w: batch truncated at op %d", ErrCorruptedWAL, i)
			}
			opType := OpType(payload[pos])
			pos++
			switch opType {
			case OpPut:
				if len(payload)-pos < 17 {
					return walRecord{}, fmt.Errorf("%w: batch put op truncated", ErrCorruptedWAL)
				}
				ttlFlag := payload[pos]
				if ttlFlag != 0 && ttlFlag != 1 {
					return walRecord{}, fmt.Errorf("%w: invalid batch ttl flag %d", ErrCorruptedWAL, ttlFlag)
				}
				expireAtNano := int64(binary.BigEndian.Uint64(payload[pos+1 : pos+9]))
				if ttlFlag == 0 && expireAtNano != 0 {
					return walRecord{}, fmt.Errorf("%w: non-zero batch expireAt with hasTTL=0", ErrCorruptedWAL)
				}
				keyLen := binary.BigEndian.Uint32(payload[pos+9 : pos+13])
				valLen := binary.BigEndian.Uint32(payload[pos+13 : pos+17])
				pos += 17
				if keyLen == 0 {
					return walRecord{}, fmt.Errorf("%w: empty key in batch put op", ErrCorruptedWAL)
				}
				if int64(len(payload)-pos) < int64(keyLen)+int64(valLen) {
					return walRecord{}, fmt.Errorf("%w: batch put op data out of bounds", ErrCorruptedWAL)
				}
				keyStr := string(payload[pos : pos+int(keyLen)])
				pos += int(keyLen)
				val := cloneBytes(payload[pos : pos+int(valLen)])
				pos += int(valLen)
				ops = append(ops, walBatchOp{
					opType:       OpPut,
					keyStr:       keyStr,
					value:        val,
					hasTTL:       ttlFlag == 1,
					expireAtNano: expireAtNano,
				})
			case OpDelete:
				if len(payload)-pos < 4 {
					return walRecord{}, fmt.Errorf("%w: batch delete op truncated", ErrCorruptedWAL)
				}
				keyLen := binary.BigEndian.Uint32(payload[pos : pos+4])
				pos += 4
				if keyLen == 0 {
					return walRecord{}, fmt.Errorf("%w: empty key in batch delete op", ErrCorruptedWAL)
				}
				if int64(len(payload)-pos) < int64(keyLen) {
					return walRecord{}, fmt.Errorf("%w: batch delete op key out of bounds", ErrCorruptedWAL)
				}
				keyStr := string(payload[pos : pos+int(keyLen)])
				pos += int(keyLen)
				ops = append(ops, walBatchOp{
					opType: OpDelete,
					keyStr: keyStr,
				})
			default:
				return walRecord{}, fmt.Errorf("%w: invalid batch op type %d", ErrCorruptedWAL, opType)
			}
		}
		if pos != len(payload) {
			return walRecord{}, fmt.Errorf("%w: trailing bytes in batch payload", ErrCorruptedWAL)
		}
		return walRecord{
			recType:  recBatch,
			batchOps: ops,
		}, nil

	default:
		return walRecord{}, fmt.Errorf("%w: unknown record type %d", ErrCorruptedWAL, recType)
	}
}

func allZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func isTornInitialTail(b []byte) bool {
	if allZero(b) {
		return true
	}
	if len(b) < len(walMagic) {
		return bytes.HasPrefix(walMagic[:], b)
	}
	return bytes.Equal(b[:len(walMagic)], walMagic[:])
}

func isValidFrameAt(f *os.File, offset, fileSize int64) bool {
	if offset < 0 || offset+walHeaderSize > fileSize {
		return false
	}
	var hdr [walHeaderSize]byte
	if n, err := f.ReadAt(hdr[:], offset); n < walHeaderSize || (err != nil && err != io.EOF) {
		return false
	}
	if !bytes.Equal(hdr[0:4], walMagic[:]) {
		return false
	}
	if hdr[4] != walVersion {
		return false
	}
	recType := hdr[5]
	if recType != recPut && recType != recDelete && recType != recBatch {
		return false
	}
	if binary.BigEndian.Uint16(hdr[6:8]) != 0 {
		return false
	}
	payloadLen := binary.BigEndian.Uint32(hdr[8:12])
	if payloadLen == 0 {
		return false
	}
	if offset+walHeaderSize+int64(payloadLen) > fileSize {
		return false
	}
	wantCRC := binary.BigEndian.Uint32(hdr[12:16])
	payload := make([]byte, payloadLen)
	if n, err := f.ReadAt(payload, offset+walHeaderSize); n < int(payloadLen) || (err != nil && err != io.EOF) {
		return false
	}
	if frameCRC(hdr[:12], payload) != wantCRC {
		return false
	}
	_, err := decodePayload(recType, payload)
	return err == nil
}

// hasValidFrameAfter scans the WAL file from startOffset to EOF looking for any
// intact, CRC32-verified WAL frame. Finding one proves that the corruption at
// startOffset-1 is mid-log rather than a torn tail write.
func hasValidFrameAfter(f *os.File, startOffset, fileSize int64) bool {
	if startOffset < 0 || startOffset+walHeaderSize > fileSize {
		return false
	}
	const chunkSize = 64 * 1024
	buf := make([]byte, chunkSize)
	pos := startOffset

	for pos <= fileSize-walHeaderSize {
		toRead := fileSize - pos
		if toRead > chunkSize {
			toRead = chunkSize
		}
		n, err := f.ReadAt(buf[:toRead], pos)
		if n < len(walMagic) {
			break
		}
		search := buf[:n]
		base := 0
		for {
			idx := bytes.Index(search[base:], walMagic[:])
			if idx < 0 {
				break
			}
			cand := pos + int64(base+idx)
			if cand <= fileSize-walHeaderSize && isValidFrameAt(f, cand, fileSize) {
				return true
			}
			base += idx + 1
		}
		if int64(n) < toRead || (err != nil && err != io.EOF) {
			break
		}
		if pos+int64(n) >= fileSize {
			break
		}
		// Keep 3 bytes of overlap so a magic split across chunks is found.
		pos += int64(n) - int64(len(walMagic)-1)
	}
	return false
}

// replayWAL replays all valid records from f starting at offset 0.
// On a torn tail write or trailing garbage, it stops at the last valid record
// boundary and returns (lastValidOffset, true, nil) so the caller can truncate.
// On mid-log corruption or invalid non-WAL data at offset 0, it returns ErrCorruptedWAL.
func replayWAL(f *os.File, apply func(walRecord)) (int64, bool, error) {
	info, err := f.Stat()
	if err != nil {
		return 0, false, err
	}
	fileSize := info.Size()
	if fileSize == 0 {
		return 0, false, nil
	}

	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return 0, false, err
	}

	br := bufio.NewReaderSize(f, 64*1024)
	var hdr [walHeaderSize]byte
	var offset int64

	for offset < fileSize {
		remaining := fileSize - offset
		if remaining < walHeaderSize {
			tail := make([]byte, remaining)
			if _, err := io.ReadFull(br, tail); err != nil {
				return 0, false, err
			}
			if offset == 0 && !isTornInitialTail(tail) {
				return 0, false, fmt.Errorf("%w: invalid WAL header at offset 0", ErrCorruptedWAL)
			}
			return offset, true, nil
		}

		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return 0, false, err
		}

		magicOK := bytes.Equal(hdr[0:4], walMagic[:])
		version := hdr[4]
		recType := hdr[5]
		flags := binary.BigEndian.Uint16(hdr[6:8])
		payloadLen := binary.BigEndian.Uint32(hdr[8:12])
		wantCRC := binary.BigEndian.Uint32(hdr[12:16])

		headerValid := magicOK &&
			version == walVersion &&
			(recType == recPut || recType == recDelete || recType == recBatch) &&
			flags == 0 &&
			payloadLen > 0

		if !headerValid {
			if hasValidFrameAfter(f, offset+1, fileSize) {
				return 0, false, fmt.Errorf("%w: corrupted header at offset %d followed by valid frames", ErrCorruptedWAL, offset)
			}
			if offset == 0 {
				// Allow recovery if the initial bytes are zero-filled (torn write)
				// or start with walMagic followed by zero-filled header bytes.
				if !(allZero(hdr[:]) || (magicOK && allZero(hdr[4:]))) {
					return 0, false, fmt.Errorf("%w: invalid WAL header at offset 0", ErrCorruptedWAL)
				}
			}
			return offset, true, nil
		}

		frameSize := int64(walHeaderSize) + int64(payloadLen)
		frameEnd := offset + frameSize
		if frameEnd > fileSize {
			if hasValidFrameAfter(f, offset+1, fileSize) {
				return 0, false, fmt.Errorf("%w: corrupted frame length at offset %d followed by valid frames", ErrCorruptedWAL, offset)
			}
			return offset, true, nil
		}

		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(br, payload); err != nil {
			return 0, false, err
		}

		gotCRC := frameCRC(hdr[:12], payload)
		var rec walRecord
		var decodeErr error
		if gotCRC == wantCRC {
			rec, decodeErr = decodePayload(recType, payload)
		}

		if gotCRC != wantCRC || decodeErr != nil {
			if frameEnd < fileSize {
				return 0, false, fmt.Errorf("%w: corrupted record at offset %d (before EOF)", ErrCorruptedWAL, offset)
			}
			if hasValidFrameAfter(f, offset+1, fileSize) {
				return 0, false, fmt.Errorf("%w: corrupted record at offset %d swallowing valid frames", ErrCorruptedWAL, offset)
			}
			// Final record at EOF with mismatched CRC -> torn tail write.
			return offset, true, nil
		}

		apply(rec)
		offset = frameEnd
	}

	return offset, false, nil
}

// verifyWALFile checks that a newly compacted WAL file is completely valid from
// byte 0 through expectedSize with zero trailing or corrupted bytes.
func verifyWALFile(f *os.File, expectedSize int64) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() != expectedSize {
		return fmt.Errorf("%w: size mismatch got %d want %d", ErrCorruptedWAL, info.Size(), expectedSize)
	}
	if expectedSize == 0 {
		return nil
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	br := bufio.NewReaderSize(f, 64*1024)
	var hdr [walHeaderSize]byte
	var offset int64
	for offset < expectedSize {
		if expectedSize-offset < walHeaderSize {
			return fmt.Errorf("%w: truncated header at offset %d", ErrCorruptedWAL, offset)
		}
		if _, err := io.ReadFull(br, hdr[:]); err != nil {
			return err
		}
		if !bytes.Equal(hdr[0:4], walMagic[:]) || hdr[4] != walVersion || binary.BigEndian.Uint16(hdr[6:8]) != 0 {
			return fmt.Errorf("%w: invalid header at offset %d", ErrCorruptedWAL, offset)
		}
		recType := hdr[5]
		payloadLen := binary.BigEndian.Uint32(hdr[8:12])
		wantCRC := binary.BigEndian.Uint32(hdr[12:16])
		if payloadLen == 0 || offset+walHeaderSize+int64(payloadLen) > expectedSize {
			return fmt.Errorf("%w: invalid payload length at offset %d", ErrCorruptedWAL, offset)
		}
		payload := make([]byte, payloadLen)
		if _, err := io.ReadFull(br, payload); err != nil {
			return err
		}
		if frameCRC(hdr[:12], payload) != wantCRC {
			return fmt.Errorf("%w: crc mismatch at offset %d", ErrCorruptedWAL, offset)
		}
		if _, err := decodePayload(recType, payload); err != nil {
			return err
		}
		offset += walHeaderSize + int64(payloadLen)
	}
	return nil
}

func writeFull(w io.Writer, data []byte) (int, error) {
	written := 0
	for written < len(data) {
		n, err := w.Write(data[written:])
		written += n
		if err != nil {
			return written, err
		}
		if n == 0 {
			return written, io.ErrShortWrite
		}
	}
	return written, nil
}

func checkPayloadBounds(payloadLen int) error {
	if payloadLen < 0 || uint64(payloadLen) > math.MaxUint32 {
		return fmt.Errorf("kv: record exceeds maximum WAL frame size")
	}
	return nil
}
