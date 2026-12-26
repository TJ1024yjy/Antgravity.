package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	recordPut    byte = 1
	recordDelete byte = 2
	recordBatch  byte = 3

	walMagic0 byte = 'A'
	walMagic1 byte = 'K'
	walMagic2 byte = 'V'
	walMagic3 byte = '1'

	frameHeaderSize = 12
	// 避免损坏的长度字段导致一次性分配超大内存。
	maxFramePayload = 256 << 20 // 256 MiB
)

var walMagic = [4]byte{walMagic0, walMagic1, walMagic2, walMagic3}

type storedEntry struct {
	value    []byte
	expireAt int64 // UnixNano；0 表示永不过期
}

type decodedOp struct {
	typ      OpType
	key      []byte
	value    []byte
	expireAt int64
}

func cloneBytes(b []byte) []byte {
	if b == nil {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

func appendBytes(dst, b []byte) []byte {
	var length [4]byte
	binary.LittleEndian.PutUint32(length[:], uint32(len(b)))
	dst = append(dst, length[:]...)
	dst = append(dst, b...)
	return dst
}

func decodeBytes(payload []byte, offset int) ([]byte, int, error) {
	if offset < 0 || offset+4 > len(payload) {
		return nil, offset, errors.New("kv: truncated byte length")
	}
	n := int(binary.LittleEndian.Uint32(payload[offset : offset+4]))
	offset += 4
	if n < 0 || offset+n < offset || offset+n > len(payload) {
		return nil, offset, errors.New("kv: truncated byte payload")
	}
	out := make([]byte, n)
	copy(out, payload[offset:offset+n])
	return out, offset + n, nil
}

func encodePut(key, value []byte, expireAt int64) []byte {
	payload := make([]byte, 0, 1+4+len(key)+4+len(value)+8)
	payload = append(payload, recordPut)
	payload = appendBytes(payload, key)
	payload = appendBytes(payload, value)

	var expiry [8]byte
	binary.LittleEndian.PutUint64(expiry[:], uint64(expireAt))
	payload = append(payload, expiry[:]...)
	return payload
}

func encodeDelete(key []byte) []byte {
	payload := make([]byte, 0, 1+4+len(key))
	payload = append(payload, recordDelete)
	payload = appendBytes(payload, key)
	return payload
}

func encodeBatch(ops []decodedOp) []byte {
	payload := make([]byte, 0, 5)
	payload = append(payload, recordBatch)

	var count [4]byte
	binary.LittleEndian.PutUint32(count[:], uint32(len(ops)))
	payload = append(payload, count[:]...)

	for _, op := range ops {
		payload = append(payload, byte(op.typ))
		payload = appendBytes(payload, op.key)
		if op.typ == OpPut {
			payload = appendBytes(payload, op.value)
			var expiry [8]byte
			binary.LittleEndian.PutUint64(expiry[:], uint64(op.expireAt))
			payload = append(payload, expiry[:]...)
		}
	}
	return payload
}

func decodePutPayload(payload []byte) (key, value []byte, expireAt int64, err error) {
	if len(payload) < 1 || payload[0] != recordPut {
		return nil, nil, 0, errors.New("kv: invalid put record")
	}
	offset := 1
	if key, offset, err = decodeBytes(payload, offset); err != nil {
		return nil, nil, 0, err
	}
	if value, offset, err = decodeBytes(payload, offset); err != nil {
		return nil, nil, 0, err
	}
	if offset+8 != len(payload) {
		return nil, nil, 0, errors.New("kv: invalid put expiry trailer")
	}
	expireAt = int64(binary.LittleEndian.Uint64(payload[offset : offset+8]))
	return key, value, expireAt, nil
}

func decodeDeletePayload(payload []byte) (key []byte, err error) {
	if len(payload) < 1 || payload[0] != recordDelete {
		return nil, errors.New("kv: invalid delete record")
	}
	var offset int
	key, offset, err = decodeBytes(payload, 1)
	if err != nil {
		return nil, err
	}
	if offset != len(payload) {
		return nil, errors.New("kv: trailing bytes in delete record")
	}
	return key, nil
}

func decodeBatchPayload(payload []byte) ([]decodedOp, error) {
	if len(payload) < 5 || payload[0] != recordBatch {
		return nil, errors.New("kv: invalid batch record")
	}
	count := int(binary.LittleEndian.Uint32(payload[1:5]))
	offset := 5
	ops := make([]decodedOp, 0, count)

	for i := 0; i < count; i++ {
		if offset >= len(payload) {
			return nil, errors.New("kv: truncated batch operation")
		}
		typ := OpType(payload[offset])
		offset++

		key, next, err := decodeBytes(payload, offset)
		if err != nil {
			return nil, err
		}
		offset = next

		op := decodedOp{typ: typ, key: key}
		switch typ {
		case OpPut:
			value, next, err := decodeBytes(payload, offset)
			if err != nil {
				return nil, err
			}
			offset = next
			if offset+8 > len(payload) {
				return nil, errors.New("kv: truncated batch expiry")
			}
			op.value = value
			op.expireAt = int64(
				binary.LittleEndian.Uint64(payload[offset : offset+8]),
			)
			offset += 8
		case OpDelete:
		default:
			return nil, fmt.Errorf("kv: unknown batch op type %d", typ)
		}
		ops = append(ops, op)
	}

	if offset != len(payload) {
		return nil, errors.New("kv: trailing bytes in batch record")
	}
	return ops, nil
}

func applyPayload(data map[string]storedEntry, payload []byte) error {
	if len(payload) == 0 {
		return errors.New("kv: empty record payload")
	}

	switch payload[0] {
	case recordPut:
		key, value, expireAt, err := decodePutPayload(payload)
		if err != nil {
			return err
		}
		data[string(key)] = storedEntry{value: value, expireAt: expireAt}
		return nil

	case recordDelete:
		key, err := decodeDeletePayload(payload)
		if err != nil {
			return err
		}
		delete(data, string(key))
		return nil

	case recordBatch:
		// 先完整解码，再统一应用，保证坏帧/坏负载不会产生半批内存状态。
		ops, err := decodeBatchPayload(payload)
		if err != nil {
			return err
		}
		for _, op := range ops {
			switch op.typ {
			case OpPut:
				data[string(op.key)] = storedEntry{
					value:    op.value,
					expireAt: op.expireAt,
				}
			case OpDelete:
				delete(data, string(op.key))
			}
		}
		return nil

	default:
		return fmt.Errorf("kv: unknown record type %d", payload[0])
	}
}

func encodeFrame(payload []byte) []byte {
	frame := make([]byte, 0, frameHeaderSize+len(payload))
	frame = append(frame, walMagic[:]...)

	var lengthBytes [4]byte
	binary.LittleEndian.PutUint32(lengthBytes[:], uint32(len(payload)))
	frame = append(frame, lengthBytes[:]...)

	hash := crc32.NewIEEE()
	_, _ = hash.Write(walMagic[:])
	_, _ = hash.Write(lengthBytes[:])
	_, _ = hash.Write(payload)

	var crcBytes [4]byte
	binary.LittleEndian.PutUint32(crcBytes[:], hash.Sum32())
	frame = append(frame, crcBytes[:]...)
	frame = append(frame, payload...)
	return frame
}

// validFrameAt reports whether a complete CRC-valid frame starts at offset.
func validFrameAt(raw []byte, offset int) (end int, ok bool) {
	if offset < 0 || offset+frameHeaderSize > len(raw) {
		return 0, false
	}
	if raw[offset] != walMagic0 || raw[offset+1] != walMagic1 ||
		raw[offset+2] != walMagic2 || raw[offset+3] != walMagic3 {
		return 0, false
	}

	length := int(binary.LittleEndian.Uint32(raw[offset+4 : offset+8]))
	if length > maxFramePayload {
		return 0, false
	}
	payloadStart := offset + frameHeaderSize
	payloadEnd := payloadStart + length
	if payloadEnd > len(raw) {
		return 0, false
	}

	expectedCRC := binary.LittleEndian.Uint32(raw[offset+8 : offset+12])
	hash := crc32.NewIEEE()
	_, _ = hash.Write(raw[offset : offset+8])
	_, _ = hash.Write(raw[payloadStart:payloadEnd])
	if hash.Sum32() != expectedCRC {
		return 0, false
	}
	return payloadEnd, true
}

// findValidFrameAfter is used to distinguish mid-log corruption from a torn
// tail: a structurally valid later frame means corruption is not at EOF.
func findValidFrameAfter(raw []byte, start int) bool {
	if start < 0 {
		start = 0
	}
	for offset := start; offset+frameHeaderSize <= len(raw); offset++ {
		if _, ok := validFrameAt(raw, offset); ok {
			return true
		}
	}
	return false
}
