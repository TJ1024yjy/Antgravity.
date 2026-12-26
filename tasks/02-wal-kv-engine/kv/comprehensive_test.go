package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(t time.Time) *fakeClock {
	return &fakeClock{now: t}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

func TestBinaryKeysAndValues(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	// Empty keys must be rejected.
	if err := st.Put(nil, []byte("v")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Put(nil) err = %v, want ErrEmptyKey", err)
	}
	if err := st.Put([]byte{}, []byte("v")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Put(empty) err = %v, want ErrEmptyKey", err)
	}
	if err := st.PutWithTTL([]byte{}, []byte("v"), time.Second); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("PutWithTTL(empty) err = %v, want ErrEmptyKey", err)
	}
	if err := st.Delete([]byte{}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Delete(empty) err = %v, want ErrEmptyKey", err)
	}
	if _, err := st.Get([]byte{}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Get(empty) err = %v, want ErrEmptyKey", err)
	}

	largeVal := bytes.Repeat([]byte{0x00, 0x0a, 0x0d, 0xff, 'W', 'A', 'L', '1'}, 32*1024) // 256 KB
	cases := []struct {
		key []byte
		val []byte
	}{
		{[]byte("line\nbreak\r\ntab\tkey"), []byte("val\nwith\r\nnewlines\tand\x00nulls")},
		{[]byte{0x00, 0x01, 0x02, 0xff, 0xfe, 0x80}, []byte{0xff, 0x00, 0xfe, 0x80, 0x81}},
		{[]byte("WAL1\x01\x01\x00\x00embedded-magic"), []byte("WAL1\x01\x01\x00\x00payload")},
		{[]byte("empty-slice-val"), []byte{}},
		{[]byte("nil-slice-val"), nil},
		{[]byte("large-binary"), largeVal},
	}

	for _, tc := range cases {
		if err := st.Put(tc.key, tc.val); err != nil {
			t.Fatalf("Put(%x) failed: %v", tc.key, err)
		}
	}

	verify := func(store *Store) {
		t.Helper()
		for _, tc := range cases {
			got, err := store.Get(tc.key)
			if err != nil {
				t.Fatalf("Get(%x) failed: %v", tc.key, err)
			}
			if !bytes.Equal(got, tc.val) {
				t.Fatalf("Get(%x) mismatch: len(got)=%d len(want)=%d", tc.key, len(got), len(tc.val))
			}
		}
	}

	verify(st)
	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen and verify all binary payloads persisted cleanly.
	st2, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	verify(st2)

	// Compact, close, reopen and verify again.
	if err := st2.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	if err := st2.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	st3, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen after compact failed: %v", err)
	}
	defer st3.Close()
	verify(st3)
}

func TestDeleteTombstonePersistsAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	if err := st.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete([]byte("k1")); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete([]byte("never-existed")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	if _, err := st2.Get([]byte("k1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("k1 should remain deleted, got err=%v", err)
	}
	got, err := st2.Get([]byte("k2"))
	if err != nil || !bytes.Equal(got, []byte("v2")) {
		t.Fatalf("k2 = (%q, %v), want (v2, nil)", got, err)
	}

	// Re-insert k1 after deletion, delete k2, reopen.
	if err := st2.Put([]byte("k1"), []byte("v1-reborn")); err != nil {
		t.Fatal(err)
	}
	if err := st2.Delete([]byte("k2")); err != nil {
		t.Fatal(err)
	}
	if err := st2.Close(); err != nil {
		t.Fatal(err)
	}

	st3, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("second reopen failed: %v", err)
	}
	defer st3.Close()

	got, err = st3.Get([]byte("k1"))
	if err != nil || !bytes.Equal(got, []byte("v1-reborn")) {
		t.Fatalf("k1 = (%q, %v), want (v1-reborn, nil)", got, err)
	}
	if _, err := st3.Get([]byte("k2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("k2 should remain deleted, got err=%v", err)
	}
}

func TestTornWriteTailTruncationEveryOffset(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("k1"), []byte("value-one")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("k2"), []byte("value-two")); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(baseDir, "wal.log")
	info2, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	sizeAfter2 := info2.Size()

	if err := st.Put([]byte("k3"), []byte("value-three-long-payload")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	fullWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	sizeAfter3 := int64(len(fullWAL))
	if sizeAfter3 <= sizeAfter2+walHeaderSize {
		t.Fatalf("unexpected WAL sizes: size2=%d size3=%d", sizeAfter2, sizeAfter3)
	}

	// Truncate at EVERY single byte offset inside record 3.
	for truncLen := sizeAfter2 + 1; truncLen < sizeAfter3; truncLen++ {
		subDir := t.TempDir()
		subWAL := filepath.Join(subDir, "wal.log")
		if err := os.WriteFile(subWAL, fullWAL[:truncLen], 0o644); err != nil {
			t.Fatal(err)
		}

		recovered, err := Open(subDir, Options{SyncWrites: true})
		if err != nil {
			t.Fatalf("truncLen=%d: Open failed: %v", truncLen, err)
		}

		// File must be truncated back to exact last valid offset.
		stInfo, err := os.Stat(subWAL)
		if err != nil {
			t.Fatal(err)
		}
		if stInfo.Size() != sizeAfter2 {
			t.Fatalf("truncLen=%d: wal.log size after recovery = %d, want %d", truncLen, stInfo.Size(), sizeAfter2)
		}

		v1, err := recovered.Get([]byte("k1"))
		if err != nil || string(v1) != "value-one" {
			t.Fatalf("truncLen=%d: k1 = (%q, %v)", truncLen, v1, err)
		}
		v2, err := recovered.Get([]byte("k2"))
		if err != nil || string(v2) != "value-two" {
			t.Fatalf("truncLen=%d: k2 = (%q, %v)", truncLen, v2, err)
		}
		if _, err := recovered.Get([]byte("k3")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("truncLen=%d: k3 should not exist, got err=%v", truncLen, err)
		}

		// Subsequent writes must append cleanly and survive reopen.
		if err := recovered.Put([]byte("k4"), []byte("after-recovery")); err != nil {
			t.Fatalf("truncLen=%d: Put k4 failed: %v", truncLen, err)
		}
		if err := recovered.Close(); err != nil {
			t.Fatal(err)
		}

		reopened, err := Open(subDir, Options{SyncWrites: true})
		if err != nil {
			t.Fatalf("truncLen=%d: reopen after k4 failed: %v", truncLen, err)
		}
		v4, err := reopened.Get([]byte("k4"))
		if err != nil || string(v4) != "after-recovery" {
			t.Fatalf("truncLen=%d: k4 = (%q, %v)", truncLen, v4, err)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTornWriteFirstRecordEveryOffset(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("first"), []byte("payload")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	fullWAL, err := os.ReadFile(filepath.Join(baseDir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}

	for truncLen := 1; truncLen < len(fullWAL); truncLen++ {
		subDir := t.TempDir()
		subWAL := filepath.Join(subDir, "wal.log")
		if err := os.WriteFile(subWAL, fullWAL[:truncLen], 0o644); err != nil {
			t.Fatal(err)
		}
		rec, err := Open(subDir, Options{SyncWrites: true})
		if err != nil {
			t.Fatalf("first-record truncLen=%d: Open failed: %v", truncLen, err)
		}
		info, err := os.Stat(subWAL)
		if err != nil {
			t.Fatal(err)
		}
		if info.Size() != 0 {
			t.Fatalf("first-record truncLen=%d: expected truncated size 0, got %d", truncLen, info.Size())
		}
		items, err := rec.Scan(nil)
		if err != nil || len(items) != 0 {
			t.Fatalf("first-record truncLen=%d: expected empty store, got %+v err=%v", truncLen, items, err)
		}
		if err := rec.Put([]byte("ok"), []byte("yes")); err != nil {
			t.Fatal(err)
		}
		if err := rec.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTailGarbageInjectionAndTailCRCCorruption(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(baseDir, "wal.log")
	info1, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	size1 := info1.Size()

	if err := st.Put([]byte("k2"), []byte("v2-payload")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	validWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}

	// 1. Tail garbage of various lengths.
	for _, garbage := range [][]byte{
		{0xde, 0xad, 0xbe},
		bytes.Repeat([]byte{0xab}, 16),
		bytes.Repeat([]byte{0xfe, 0xed, 0xfa, 0xce}, 32),
	} {
		subDir := t.TempDir()
		subWAL := filepath.Join(subDir, "wal.log")
		data := append(append([]byte(nil), validWAL...), garbage...)
		if err := os.WriteFile(subWAL, data, 0o644); err != nil {
			t.Fatal(err)
		}
		rec, err := Open(subDir, Options{SyncWrites: true})
		if err != nil {
			t.Fatalf("tail garbage len=%d: Open failed: %v", len(garbage), err)
		}
		v1, err := rec.Get([]byte("k1"))
		if err != nil || string(v1) != "v1" {
			t.Fatalf("tail garbage: k1=(%q,%v)", v1, err)
		}
		v2, err := rec.Get([]byte("k2"))
		if err != nil || string(v2) != "v2-payload" {
			t.Fatalf("tail garbage: k2=(%q,%v)", v2, err)
		}
		info, _ := os.Stat(subWAL)
		if info.Size() != int64(len(validWAL)) {
			t.Fatalf("tail garbage not truncated: size=%d want=%d", info.Size(), len(validWAL))
		}
		_ = rec.Close()
	}

	// 2. Last record payload bit flip (torn tail CRC mismatch, file length intact).
	{
		subDir := t.TempDir()
		subWAL := filepath.Join(subDir, "wal.log")
		corrupted := append([]byte(nil), validWAL...)
		corrupted[len(corrupted)-1] ^= 0x01 // flip last byte of final record payload
		if err := os.WriteFile(subWAL, corrupted, 0o644); err != nil {
			t.Fatal(err)
		}
		rec, err := Open(subDir, Options{SyncWrites: true})
		if err != nil {
			t.Fatalf("tail payload bit-flip: Open failed: %v", err)
		}
		v1, err := rec.Get([]byte("k1"))
		if err != nil || string(v1) != "v1" {
			t.Fatalf("tail payload bit-flip: k1=(%q,%v)", v1, err)
		}
		if _, err := rec.Get([]byte("k2")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("tail payload bit-flip: k2 should be dropped, got err=%v", err)
		}
		info, _ := os.Stat(subWAL)
		if info.Size() != size1 {
			t.Fatalf("tail payload bit-flip: size=%d want=%d", info.Size(), size1)
		}
		_ = rec.Close()
	}

	// 3. Last record CRC field bit flip.
	{
		subDir := t.TempDir()
		subWAL := filepath.Join(subDir, "wal.log")
		corrupted := append([]byte(nil), validWAL...)
		corrupted[size1+12] ^= 0x80 // flip CRC byte of final record
		if err := os.WriteFile(subWAL, corrupted, 0o644); err != nil {
			t.Fatal(err)
		}
		rec, err := Open(subDir, Options{SyncWrites: true})
		if err != nil {
			t.Fatalf("tail CRC bit-flip: Open failed: %v", err)
		}
		if _, err := rec.Get([]byte("k2")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("tail CRC bit-flip: k2 should be dropped, got err=%v", err)
		}
		v1, err := rec.Get([]byte("k1"))
		if err != nil || string(v1) != "v1" {
			t.Fatalf("tail CRC bit-flip: k1=(%q,%v)", v1, err)
		}
		_ = rec.Close()
	}
}

func TestMidLogCorruptionDetected(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	offsets := make([]int64, 0, 6)
	offsets = append(offsets, 0)
	walPath := filepath.Join(baseDir, "wal.log")
	for i := 0; i < 5; i++ {
		k := fmt.Sprintf("key-%d", i)
		v := fmt.Sprintf("value-payload-%04d", i)
		if err := st.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(walPath)
		if err != nil {
			t.Fatal(err)
		}
		offsets = append(offsets, info.Size())
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	validWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}

	corruptCases := []struct {
		name   string
		mutate func(b []byte) []byte
	}{
		{
			name: "record0_magic_flip",
			mutate: func(b []byte) []byte {
				b[0] ^= 0xff
				return b
			},
		},
		{
			name: "record1_payload_bitflip",
			mutate: func(b []byte) []byte {
				b[offsets[1]+walHeaderSize+10] ^= 0x04
				return b
			},
		},
		{
			name: "record2_crc_bitflip",
			mutate: func(b []byte) []byte {
				b[offsets[2]+13] ^= 0x10
				return b
			},
		},
		{
			name: "record2_magic_flip",
			mutate: func(b []byte) []byte {
				b[offsets[2]+2] ^= 0x55
				return b
			},
		},
		{
			name: "record2_payloadLen_huge",
			mutate: func(b []byte) []byte {
				binary.BigEndian.PutUint32(b[offsets[2]+8:offsets[2]+12], 0x01000000)
				return b
			},
		},
		{
			name: "record2_payloadLen_smaller",
			mutate: func(b []byte) []byte {
				binary.BigEndian.PutUint32(b[offsets[2]+8:offsets[2]+12], 10)
				return b
			},
		},
		{
			name: "record2_payloadLen_exact_eof",
			mutate: func(b []byte) []byte {
				rem := uint32(int64(len(b)) - offsets[2] - walHeaderSize)
				binary.BigEndian.PutUint32(b[offsets[2]+8:offsets[2]+12], rem)
				return b
			},
		},
		{
			name: "totally_invalid_file",
			mutate: func(_ []byte) []byte {
				return []byte("this is definitely not a valid binary WAL file at all!")
			},
		},
	}

	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			subDir := t.TempDir()
			subWAL := filepath.Join(subDir, "wal.log")
			buf := append([]byte(nil), validWAL...)
			buf = tc.mutate(buf)
			if err := os.WriteFile(subWAL, buf, 0o644); err != nil {
				t.Fatal(err)
			}

			s, err := Open(subDir, Options{SyncWrites: true})
			if !errors.Is(err, ErrCorruptedWAL) {
				if s != nil {
					_ = s.Close()
				}
				t.Fatalf("expected ErrCorruptedWAL, got %v", err)
			}

			// Verify lock was cleanly released on failed Open: restoring valid WAL lets Open succeed.
			if err := os.WriteFile(subWAL, validWAL, 0o644); err != nil {
				t.Fatal(err)
			}
			s2, err := Open(subDir, Options{SyncWrites: true})
			if err != nil {
				t.Fatalf("reopen after fixing WAL failed (possible leaked dir lock): %v", err)
			}
			_ = s2.Close()
		})
	}
}

func TestBatchValidationAndSameKeyOrdering(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC))
	st, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}

	// Empty batch is a no-op.
	if err := st.Batch(nil); err != nil {
		t.Fatalf("empty Batch(nil) failed: %v", err)
	}
	if err := st.Batch([]BatchOp{}); err != nil {
		t.Fatalf("empty Batch([]) failed: %v", err)
	}

	if err := st.Put([]byte("existing"), []byte("orig")); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, "wal.log")
	sizeBefore, _ := os.Stat(walPath)

	// Invalid batch: empty key in middle -> zero side effects.
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("existing"), Value: []byte("changed")},
		{Type: OpPut, Key: []byte("newkey"), Value: []byte("v")},
		{Type: OpPut, Key: []byte{}, Value: []byte("bad")},
	})
	if !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}

	// Invalid batch: negative TTL on OpPut -> zero side effects.
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("existing"), Value: []byte("changed")},
		{Type: OpPut, Key: []byte("badttl"), Value: []byte("v"), TTL: -time.Second},
	})
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}

	// Invalid OpType -> zero side effects.
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("existing"), Value: []byte("changed")},
		{Type: OpType(99), Key: []byte("x"), Value: []byte("y")},
	})
	if err == nil {
		t.Fatalf("expected error for invalid OpType")
	}

	sizeAfter, _ := os.Stat(walPath)
	if sizeAfter.Size() != sizeBefore.Size() {
		t.Fatalf("invalid batches must not write to WAL: before=%d after=%d", sizeBefore.Size(), sizeAfter.Size())
	}
	if v, err := st.Get([]byte("existing")); err != nil || string(v) != "orig" {
		t.Fatalf("existing mutated on failed batch: (%q, %v)", v, err)
	}
	if _, err := st.Get([]byte("newkey")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("newkey should not exist, got %v", err)
	}

	// Same-key overwrite semantics inside one batch + TTL clearing.
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k"), Value: []byte("v1"), TTL: 5 * time.Second},
		{Type: OpPut, Key: []byte("k"), Value: []byte("v2"), TTL: 0}, // clears TTL
		{Type: OpPut, Key: []byte("delme"), Value: []byte("tmp")},
		{Type: OpDelete, Key: []byte("delme")},
		{Type: OpPut, Key: []byte("reborn"), Value: []byte("old")},
		{Type: OpDelete, Key: []byte("reborn")},
		{Type: OpPut, Key: []byte("reborn"), Value: []byte("new"), TTL: 10 * time.Second},
	})
	if err != nil {
		t.Fatalf("valid Batch failed: %v", err)
	}

	clk.Advance(8 * time.Second)
	if v, err := st.Get([]byte("k")); err != nil || string(v) != "v2" {
		t.Fatalf("k should be permanent v2, got (%q, %v)", v, err)
	}
	if _, err := st.Get([]byte("delme")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("delme should be deleted, got %v", err)
	}
	if v, err := st.Get([]byte("reborn")); err != nil || string(v) != "new" {
		t.Fatalf("reborn should still be alive at +8s, got (%q, %v)", v, err)
	}

	// Reopen and verify exact persistence.
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	if v, err := st2.Get([]byte("k")); err != nil || string(v) != "v2" {
		t.Fatalf("after reopen k = (%q, %v)", v, err)
	}
	if _, err := st2.Get([]byte("delme")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("after reopen delme = %v", err)
	}
	if v, err := st2.Get([]byte("reborn")); err != nil || string(v) != "new" {
		t.Fatalf("after reopen reborn = (%q, %v)", v, err)
	}
	clk.Advance(3 * time.Second) // total +11s > 10s
	if _, err := st2.Get([]byte("reborn")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("reborn should expire at +11s, got %v", err)
	}
}

func TestBatchCrashRecoveryPartialTruncated(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("base"), []byte("intact")); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(baseDir, "wal.log")
	infoBefore, _ := os.Stat(walPath)
	sizeBefore := infoBefore.Size()

	ops := make([]BatchOp, 0, 26)
	ops = append(ops, BatchOp{Type: OpDelete, Key: []byte("base")})
	for i := 0; i < 25; i++ {
		ops = append(ops, BatchOp{
			Type:  OpPut,
			Key:   []byte(fmt.Sprintf("batch:%02d", i)),
			Value: []byte(fmt.Sprintf("val-%02d", i)),
		})
	}
	if err := st.Batch(ops); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	fullWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	sizeAfter := int64(len(fullWAL))
	batchSize := sizeAfter - sizeBefore

	// Test partial truncations across the atomic batch frame: 0% of batch must appear.
	cutPoints := []int64{
		sizeBefore + 1,
		sizeBefore + walHeaderSize - 1,
		sizeBefore + walHeaderSize + 1,
		sizeBefore + batchSize/4,
		sizeBefore + batchSize/2,
		sizeBefore + (3*batchSize)/4,
		sizeAfter - 1,
	}
	for _, cut := range cutPoints {
		subDir := t.TempDir()
		subWAL := filepath.Join(subDir, "wal.log")
		if err := os.WriteFile(subWAL, fullWAL[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		rec, err := Open(subDir, Options{SyncWrites: true})
		if err != nil {
			t.Fatalf("cut=%d: Open failed: %v", cut, err)
		}
		v, err := rec.Get([]byte("base"))
		if err != nil || string(v) != "intact" {
			t.Fatalf("cut=%d: base=(%q,%v), want (intact,nil)", cut, v, err)
		}
		items, err := rec.Scan([]byte("batch:"))
		if err != nil || len(items) != 0 {
			t.Fatalf("cut=%d: partial batch leaked %d items!", cut, len(items))
		}
		_ = rec.Close()
	}

	// Intact WAL recovers ALL 25 batch keys and deletes base.
	intactDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(intactDir, "wal.log"), fullWAL, 0o644); err != nil {
		t.Fatal(err)
	}
	rec, err := Open(intactDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close()
	if _, err := rec.Get([]byte("base")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("intact batch should have deleted base, got %v", err)
	}
	items, err := rec.Scan([]byte("batch:"))
	if err != nil || len(items) != 25 {
		t.Fatalf("intact batch should recover 25 items, got %d err=%v", len(items), err)
	}
}

func TestBatchConcurrentReaderAtomicity(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	const total = 1000
	if err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("acct:a"), Value: []byte("1000")},
		{Type: OpPut, Key: []byte("acct:b"), Value: []byte("0")},
	}); err != nil {
		t.Fatal(err)
	}

	var done atomic.Bool
	var wg sync.WaitGroup
	errCh := make(chan error, 8)

	// 4 concurrent readers check Scan invariant a + b == 1000 continuously.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !done.Load() {
				items, err := st.Scan([]byte("acct:"))
				if err != nil {
					errCh <- err
					return
				}
				if len(items) != 2 {
					errCh <- fmt.Errorf("expected 2 acct keys, got %d", len(items))
					return
				}
				a, err1 := strconv.Atoi(string(items[0].Value))
				b, err2 := strconv.Atoi(string(items[1].Value))
				if err1 != nil || err2 != nil || a+b != total {
					errCh <- fmt.Errorf("torn batch read: a=%q b=%q", items[0].Value, items[1].Value)
					return
				}
			}
		}()
	}

	for i := 0; i <= 500; i++ {
		a := total - i
		b := i
		if err := st.Batch([]BatchOp{
			{Type: OpPut, Key: []byte("acct:a"), Value: []byte(strconv.Itoa(a))},
			{Type: OpPut, Key: []byte("acct:b"), Value: []byte(strconv.Itoa(b))},
		}); err != nil {
			t.Fatal(err)
		}
	}
	done.Store(true)
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestTTLSemanticsPersistenceAndOverwrite(t *testing.T) {
	dir := t.TempDir()
	t0 := time.Date(2026, 6, 1, 10, 0, 0, 0, time.UTC)
	clk := newFakeClock(t0)

	st, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}

	// Invalid TTL rejected without side effects.
	if err := st.Put([]byte("keep"), []byte("v0")); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("keep"), []byte("bad"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("ttl=0 err=%v, want ErrInvalidTTL", err)
	}
	if err := st.PutWithTTL([]byte("keep"), []byte("bad"), -time.Millisecond); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("ttl<0 err=%v, want ErrInvalidTTL", err)
	}
	if v, err := st.Get([]byte("keep")); err != nil || string(v) != "v0" {
		t.Fatalf("keep overwritten on invalid TTL: (%q, %v)", v, err)
	}

	// Set keys with various TTLs and overwrites.
	if err := st.PutWithTTL([]byte("short"), []byte("s"), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("long"), []byte("l"), 20*time.Second); err != nil {
		t.Fatal(err)
	}
	// TTL key overwritten by permanent Put -> TTL must be cleared!
	if err := st.PutWithTTL([]byte("cleared"), []byte("temp"), 3*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("cleared"), []byte("permanent")); err != nil {
		t.Fatal(err)
	}
	// Permanent key overwritten by short TTL -> must NOT resurrect after expiry & reopen!
	if err := st.Put([]byte("no-resurrect"), []byte("old-permanent")); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("no-resurrect"), []byte("new-temp"), 5*time.Second); err != nil {
		t.Fatal(err)
	}

	// Just before expiration: 5s - 1ns -> still alive.
	clk.Advance(5*time.Second - time.Nanosecond)
	if v, err := st.Get([]byte("short")); err != nil || string(v) != "s" {
		t.Fatalf("short should be alive at 5s-1ns, got (%q, %v)", v, err)
	}

	// Close, advance past 5s (total +8s), reopen.
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	clk.Advance(3*time.Second + time.Nanosecond) // total = +8s

	st2, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	if _, err := st2.Get([]byte("short")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("short should be expired after reopen, got %v", err)
	}
	if _, err := st2.Get([]byte("no-resurrect")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("no-resurrect must not resurrect after reopen, got %v", err)
	}
	if v, err := st2.Get([]byte("cleared")); err != nil || string(v) != "permanent" {
		t.Fatalf("cleared should remain permanent after reopen, got (%q, %v)", v, err)
	}
	if v, err := st2.Get([]byte("long")); err != nil || string(v) != "l" {
		t.Fatalf("long should still be alive at +8s, got (%q, %v)", v, err)
	}

	// Scan must not include expired keys.
	items, err := st2.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 3 { // cleared, keep, long
		t.Fatalf("Scan returned %d items (%+v), want 3", len(items), items)
	}

	// Advance to +19.999s: long still alive; +20s: long expired!
	clk.Advance(11*time.Second + 999*time.Millisecond)
	if v, err := st2.Get([]byte("long")); err != nil || string(v) != "l" {
		t.Fatalf("long should be alive at +19.999s, got (%q, %v)", v, err)
	}
	clk.Advance(time.Millisecond) // exact +20s
	if _, err := st2.Get([]byte("long")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("long should expire at exact +20s, got %v", err)
	}
}

func TestTTLActiveBackgroundCleanup(t *testing.T) {
	dir := t.TempDir()
	// Default clock (Now == nil) starts the active background TTL sweeper.
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	for i := 0; i < 20; i++ {
		if err := st.PutWithTTL([]byte(fmt.Sprintf("exp:%d", i)), []byte("v"), 50*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Put([]byte("stay"), []byte("ok")); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st.mu.RLock()
		n := len(st.data)
		st.mu.RUnlock()
		if n == 1 {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	st.mu.RLock()
	n := len(st.data)
	st.mu.RUnlock()
	t.Fatalf("background TTL sweeper did not reclaim expired keys: len(data)=%d want 1", n)
}

func TestCompactReducesSizeAndPreservesTTL(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC))
	st, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}

	payload := bytes.Repeat([]byte("x"), 512)
	// Heavy overwrites of 10 live keys.
	for round := 0; round < 40; round++ {
		for i := 0; i < 10; i++ {
			k := fmt.Sprintf("live:%02d", i)
			v := append([]byte(fmt.Sprintf("r%02d:", round)), payload...)
			if err := st.Put([]byte(k), v); err != nil {
				t.Fatal(err)
			}
		}
	}
	// Many deleted keys.
	for i := 0; i < 100; i++ {
		k := []byte(fmt.Sprintf("dead:%03d", i))
		if err := st.Put(k, payload); err != nil {
			t.Fatal(err)
		}
		if err := st.Delete(k); err != nil {
			t.Fatal(err)
		}
	}
	// Many expired TTL keys + 5 live TTL keys.
	for i := 0; i < 100; i++ {
		if err := st.PutWithTTL([]byte(fmt.Sprintf("exp:%03d", i)), payload, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 5; i++ {
		if err := st.PutWithTTL([]byte(fmt.Sprintf("ttl:%02d", i)), []byte("alive"), 30*time.Second); err != nil {
			t.Fatal(err)
		}
	}

	clk.Advance(10 * time.Second) // expires all exp:* keys, ttl:* still has 20s left

	walPath := filepath.Join(dir, "wal.log")
	beforeInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}

	if err := st.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}

	afterInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if afterInfo.Size() >= beforeInfo.Size()/5 {
		t.Fatalf("Compact did not significantly reduce wal.log: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify exact state and remaining TTL.
	st2, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	items, err := st2.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 15 { // 10 live:* + 5 ttl:*
		t.Fatalf("expected 15 live items after compact+reopen, got %d", len(items))
	}

	clk.Advance(19 * time.Second) // total +29s
	if v, err := st2.Get([]byte("ttl:00")); err != nil || string(v) != "alive" {
		t.Fatalf("ttl:00 should be alive at +29s, got (%q, %v)", v, err)
	}
	clk.Advance(1 * time.Second) // total +30s
	if _, err := st2.Get([]byte("ttl:00")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ttl:00 should expire at +30s, got %v", err)
	}

	// Delete all remaining keys and compact to 0 bytes.
	for i := 0; i < 10; i++ {
		if err := st2.Delete([]byte(fmt.Sprintf("live:%02d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := st2.Compact(); err != nil {
		t.Fatal(err)
	}
	emptyInfo, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if emptyInfo.Size() != 0 {
		t.Fatalf("expected 0-byte wal.log when all keys dead/expired, got %d", emptyInfo.Size())
	}
}

func TestOnlineCompactionUnderHeavyConcurrencyNoLostWrites(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}

	// Pre-populate so snapshot writing takes measurable time.
	blob := bytes.Repeat([]byte("P"), 256)
	for i := 0; i < 300; i++ {
		if err := st.Put([]byte(fmt.Sprintf("seed:%04d", i)), blob); err != nil {
			t.Fatal(err)
		}
	}

	const numWriters = 6
	const opsPerWriter = 150

	expected := make([]map[string]string, numWriters)
	for w := 0; w < numWriters; w++ {
		expected[w] = make(map[string]string)
	}

	var stopReadersAndCompactors atomic.Bool
	var writerWG sync.WaitGroup
	var bgWG sync.WaitGroup
	errCh := make(chan error, 64)

	// 2 concurrent compactors running continuously while writers mutate.
	for c := 0; c < 2; c++ {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			for !stopReadersAndCompactors.Load() {
				if err := st.Compact(); err != nil {
					errCh <- fmt.Errorf("Compact error: %w", err)
					return
				}
			}
		}()
	}

	// 4 concurrent readers running Get and Scan continuously.
	for r := 0; r < 4; r++ {
		bgWG.Add(1)
		go func(id int) {
			defer bgWG.Done()
			for !stopReadersAndCompactors.Load() {
				_, err := st.Get([]byte(fmt.Sprintf("seed:%04d", id%300)))
				if err != nil && !errors.Is(err, ErrNotFound) {
					errCh <- fmt.Errorf("Get error: %w", err)
					return
				}
				items, err := st.Scan([]byte("w"))
				if err != nil {
					errCh <- fmt.Errorf("Scan error: %w", err)
					return
				}
				for i := 1; i < len(items); i++ {
					if bytes.Compare(items[i-1].Key, items[i].Key) >= 0 {
						errCh <- fmt.Errorf("Scan out of order: %q >= %q", items[i-1].Key, items[i].Key)
						return
					}
				}
			}
		}(r)
	}

	// 6 concurrent writers owning disjoint keyspaces mixing Put, PutWithTTL, Delete, Batch.
	for w := 0; w < numWriters; w++ {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			exp := expected[id]
			for i := 0; i < opsPerWriter; i++ {
				k := fmt.Sprintf("w%d:k%03d", id, i%50)
				v := fmt.Sprintf("val-%d-%d", id, i)
				switch i % 5 {
				case 0:
					if err := st.Put([]byte(k), []byte(v)); err != nil {
						errCh <- err
						return
					}
					exp[k] = v
				case 1:
					if err := st.PutWithTTL([]byte(k), []byte(v), time.Hour); err != nil {
						errCh <- err
						return
					}
					exp[k] = v
				case 2:
					if err := st.Delete([]byte(k)); err != nil {
						errCh <- err
						return
					}
					delete(exp, k)
				case 3, 4:
					k2 := fmt.Sprintf("w%d:b%03d", id, i%50)
					v2 := fmt.Sprintf("bval-%d-%d", id, i)
					err := st.Batch([]BatchOp{
						{Type: OpPut, Key: []byte(k), Value: []byte(v)},
						{Type: OpPut, Key: []byte(k2), Value: []byte(v2), TTL: time.Hour},
					})
					if err != nil {
						errCh <- err
						return
					}
					exp[k] = v
					exp[k2] = v2
				}
			}
		}(w)
	}

	writerWG.Wait()
	stopReadersAndCompactors.Store(true)
	bgWG.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	checkAll := func(phase string, store *Store) {
		t.Helper()
		for w := 0; w < numWriters; w++ {
			for i := 0; i < 50; i++ {
				for _, prefix := range []string{"k", "b"} {
					k := fmt.Sprintf("w%d:%s%03d", w, prefix, i)
					want, exists := expected[w][k]
					got, err := store.Get([]byte(k))
					if exists {
						if err != nil || string(got) != want {
							t.Fatalf("[%s] key %s: got (%q, %v), want (%q, nil)", phase, k, got, err, want)
						}
					} else {
						if !errors.Is(err, ErrNotFound) {
							t.Fatalf("[%s] key %s: expected ErrNotFound, got (%q, %v)", phase, k, got, err)
						}
					}
				}
			}
		}
	}

	checkAll("in-memory", st)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen from compacted WAL + delta frames and confirm ZERO lost writes!
	st2, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen after concurrent compaction failed: %v", err)
	}
	defer st2.Close()
	checkAll("reopened", st2)
}

func TestConcurrentCloseSafety(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 64)

	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				k := []byte(fmt.Sprintf("k:%d:%d", id, j))
				if err := st.Put(k, []byte("v")); err != nil && !errors.Is(err, ErrClosed) {
					errCh <- err
					return
				}
				if _, err := st.Get(k); err != nil && !errors.Is(err, ErrNotFound) && !errors.Is(err, ErrClosed) {
					errCh <- err
					return
				}
				if _, err := st.Scan([]byte("k:")); err != nil && !errors.Is(err, ErrClosed) {
					errCh <- err
					return
				}
				if j%25 == 0 {
					if err := st.Compact(); err != nil && !errors.Is(err, ErrClosed) {
						errCh <- err
						return
					}
				}
			}
		}(i)
	}

	time.Sleep(5 * time.Millisecond)
	// Multiple concurrent Close() calls must all succeed cleanly without panic or deadlock.
	var closeWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			if err := st.Close(); err != nil {
				errCh <- err
			}
		}()
	}

	closeWG.Wait()
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}

func TestScanOrderingPrefixAndDefensiveCopy(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Defensive copy on Put and Batch inputs.
	k1 := []byte("p:a")
	v1 := []byte("value-a")
	if err := st.Put(k1, v1); err != nil {
		t.Fatal(err)
	}
	k1[0] = 'X'
	v1[0] = 'X'

	k2 := []byte("p:b")
	v2 := []byte("value-b")
	if err := st.Batch([]BatchOp{{Type: OpPut, Key: k2, Value: v2}}); err != nil {
		t.Fatal(err)
	}
	k2[0] = 'Y'
	v2[0] = 'Y'

	// Defensive copy on Get output.
	gotA, err := st.Get([]byte("p:a"))
	if err != nil || string(gotA) != "value-a" {
		t.Fatalf("Get p:a = (%q, %v)", gotA, err)
	}
	gotA[0] = 'Z'
	gotA2, err := st.Get([]byte("p:a"))
	if err != nil || string(gotA2) != "value-a" {
		t.Fatalf("Get mutated internal value: (%q, %v)", gotA2, err)
	}

	// Binary keys ordering check.
	binaryKeys := [][]byte{
		{0xff, 0x00},
		{0x00, 0x01},
		{0x00, 0x00},
		{0x80, 0x00},
		{0x7f, 0xff},
	}
	for _, bk := range binaryKeys {
		if err := st.Put(bk, []byte("bin")); err != nil {
			t.Fatal(err)
		}
	}

	// Prefix scan + defensive copy on Scan outputs.
	pItems, err := st.Scan([]byte("p:"))
	if err != nil {
		t.Fatal(err)
	}
	if len(pItems) != 2 || string(pItems[0].Key) != "p:a" || string(pItems[1].Key) != "p:b" ||
		string(pItems[0].Value) != "value-a" || string(pItems[1].Value) != "value-b" {
		t.Fatalf("unexpected prefix scan: %+v", pItems)
	}
	pItems[0].Key[0] = 'Q'
	pItems[0].Value[0] = 'Q'

	gotA3, err := st.Get([]byte("p:a"))
	if err != nil || string(gotA3) != "value-a" {
		t.Fatalf("Scan mutated internal value: (%q, %v)", gotA3, err)
	}

	// Empty prefix / nil prefix returns all keys in strict bytes.Compare ascending order.
	allNil, err := st.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	allEmpty, err := st.Scan([]byte{})
	if err != nil {
		t.Fatal(err)
	}
	if len(allNil) != 7 || len(allEmpty) != 7 {
		t.Fatalf("expected 7 items, got nil=%d empty=%d", len(allNil), len(allEmpty))
	}
	for i := 1; i < len(allNil); i++ {
		if bytes.Compare(allNil[i-1].Key, allNil[i].Key) >= 0 {
			t.Fatalf("Scan not sorted at %d: %x >= %x", i, allNil[i-1].Key, allNil[i].Key)
		}
	}

	// Non-matching prefix returns empty slice.
	none, err := st.Scan([]byte("nope:"))
	if err != nil || len(none) != 0 {
		t.Fatalf("expected empty scan, got (%+v, %v)", none, err)
	}
}

func TestDirLockAndLifecycle(t *testing.T) {
	dir := t.TempDir()
	st1, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("first Open failed: %v", err)
	}

	// Second Open on same directory must fail with ErrDirLocked.
	if st2, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		if st2 != nil {
			_ = st2.Close()
		}
		t.Fatalf("second Open err = %v, want ErrDirLocked", err)
	}

	// Non-canonical path pointing to same directory must also fail with ErrDirLocked.
	altPath := filepath.Join(dir, ".", "")
	if st2, err := Open(altPath, Options{}); !errors.Is(err, ErrDirLocked) {
		if st2 != nil {
			_ = st2.Close()
		}
		t.Fatalf("altPath Open err = %v, want ErrDirLocked", err)
	}

	// Close is idempotent.
	if err := st1.Close(); err != nil {
		t.Fatalf("Close #1 failed: %v", err)
	}
	if err := st1.Close(); err != nil {
		t.Fatalf("Close #2 failed: %v", err)
	}
	if err := st1.Close(); err != nil {
		t.Fatalf("Close #3 failed: %v", err)
	}

	// Every operation after Close must return ErrClosed.
	if err := st1.Put([]byte("k"), []byte("v")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after Close = %v, want ErrClosed", err)
	}
	if err := st1.PutWithTTL([]byte("k"), []byte("v"), time.Second); !errors.Is(err, ErrClosed) {
		t.Fatalf("PutWithTTL after Close = %v, want ErrClosed", err)
	}
	if err := st1.PutWithTTL([]byte("k"), []byte("v"), -time.Second); !errors.Is(err, ErrClosed) {
		t.Fatalf("PutWithTTL(bad ttl) after Close = %v, want ErrClosed", err)
	}
	if _, err := st1.Get([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close = %v, want ErrClosed", err)
	}
	if err := st1.Delete([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Delete after Close = %v, want ErrClosed", err)
	}
	if err := st1.Batch(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Batch(nil) after Close = %v, want ErrClosed", err)
	}
	if err := st1.Batch([]BatchOp{{Type: OpPut, Key: []byte("k"), Value: []byte("v")}}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Batch after Close = %v, want ErrClosed", err)
	}
	if _, err := st1.Scan(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Scan after Close = %v, want ErrClosed", err)
	}
	if err := st1.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Compact after Close = %v, want ErrClosed", err)
	}

	// Reopening after Close succeeds.
	st3, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen after Close failed: %v", err)
	}
	if err := st3.Close(); err != nil {
		t.Fatalf("st3 Close failed: %v", err)
	}
}
