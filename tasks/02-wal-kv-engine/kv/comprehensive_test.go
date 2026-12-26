package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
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
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func TestBinarySafetyAndEdgeKeysValues(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	largeVal := bytes.Repeat([]byte{0x00, 0x0a, 0x0d, 0xff, 0xfe, 0x80, 'A'}, 300*1024) // ~2.1 MiB
	cases := []struct {
		key []byte
		val []byte
	}{
		{[]byte("a\nb\rc\t\x00d"), []byte("line1\nline2\r\n\x00\xff\xfe\x80")},
		{[]byte{0x00}, []byte{}},
		{[]byte{0x00, 0x00, 0x00}, nil},
		{[]byte{0xff, 0xfe, 0x80, 0x01}, []byte{0x01, 0x02, 0x00, 0x03}},
		{[]byte("WAL1\x01\x01\x00\x00embedded-magic"), []byte("WAL1WAL1\x00\xff")},
		{[]byte("large"), largeVal},
	}

	if !errors.Is(st.Put(nil, []byte("v")), ErrEmptyKey) {
		t.Fatal("Put(nil) expected ErrEmptyKey")
	}
	if !errors.Is(st.Put([]byte{}, []byte("v")), ErrEmptyKey) {
		t.Fatal("Put(empty) expected ErrEmptyKey")
	}
	if !errors.Is(st.PutWithTTL([]byte{}, []byte("v"), time.Second), ErrEmptyKey) {
		t.Fatal("PutWithTTL(empty) expected ErrEmptyKey")
	}
	if !errors.Is(st.Delete(nil), ErrEmptyKey) {
		t.Fatal("Delete(nil) expected ErrEmptyKey")
	}
	if !errors.Is(st.Delete([]byte{}), ErrEmptyKey) {
		t.Fatal("Delete(empty) expected ErrEmptyKey")
	}

	for i, tc := range cases {
		if err := st.Put(tc.key, tc.val); err != nil {
			t.Fatalf("case %d Put: %v", i, err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()

	for i, tc := range cases {
		got, err := st2.Get(tc.key)
		if err != nil {
			t.Fatalf("case %d Get: %v", i, err)
		}
		if !bytes.Equal(got, tc.val) {
			t.Fatalf("case %d mismatch: len got=%d want=%d", i, len(got), len(tc.val))
		}
	}

	// Empty key lookup returns ErrNotFound.
	if _, err := st2.Get([]byte{}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("Get empty key = %v, want ErrNotFound", err)
	}
}

func TestWALRecoveryTailTruncationEveryByte(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := st.Put([]byte("k1"), []byte("v1-committed")); err != nil {
		t.Fatalf("Put k1: %v", err)
	}
	if err := st.Put([]byte("k2"), []byte("v2-committed")); err != nil {
		t.Fatalf("Put k2: %v", err)
	}
	walPath := filepath.Join(baseDir, "wal.log")
	info1, err := os.Stat(walPath)
	if err != nil {
		t.Fatalf("Stat after k2: %v", err)
	}
	endOfK2 := info1.Size()

	if err := st.Put([]byte("k3"), []byte("v3-will-be-torn-during-write")); err != nil {
		t.Fatalf("Put k3: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	fullWAL, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if int64(len(fullWAL)) <= endOfK2 {
		t.Fatalf("expected WAL growth: %d <= %d", len(fullWAL), endOfK2)
	}

	for cut := endOfK2 + 1; cut < int64(len(fullWAL)); cut++ {
		dir := t.TempDir()
		p := filepath.Join(dir, "wal.log")
		if err := os.WriteFile(p, fullWAL[:cut], 0o644); err != nil {
			t.Fatalf("cut=%d WriteFile: %v", cut, err)
		}
		r, err := Open(dir, Options{SyncWrites: true})
		if err != nil {
			t.Fatalf("cut=%d Open failed: %v", cut, err)
		}
		if got, err := r.Get([]byte("k1")); err != nil || string(got) != "v1-committed" {
			t.Fatalf("cut=%d k1 = (%q, %v)", cut, got, err)
		}
		if got, err := r.Get([]byte("k2")); err != nil || string(got) != "v2-committed" {
			t.Fatalf("cut=%d k2 = (%q, %v)", cut, got, err)
		}
		if _, err := r.Get([]byte("k3")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("cut=%d k3 expected ErrNotFound, got %v", cut, err)
		}

		// File must be truncated cleanly to endOfK2 so future appends remain valid.
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("cut=%d Stat: %v", cut, err)
		}
		if info.Size() != endOfK2 {
			t.Fatalf("cut=%d WAL size after recovery = %d, want %d", cut, info.Size(), endOfK2)
		}

		if err := r.Put([]byte("k4"), []byte("after-recovery")); err != nil {
			t.Fatalf("cut=%d Put k4: %v", cut, err)
		}
		if err := r.Close(); err != nil {
			t.Fatalf("cut=%d Close: %v", cut, err)
		}

		r2, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("cut=%d second Open: %v", cut, err)
		}
		if got, err := r2.Get([]byte("k4")); err != nil || string(got) != "after-recovery" {
			t.Fatalf("cut=%d k4 after reopen = (%q, %v)", cut, got, err)
		}
		_ = r2.Close()
	}
}

func TestWALRecoveryFirstFrameTruncated(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := st.Put([]byte("only"), []byte("record")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	_ = st.Close()
	full, err := os.ReadFile(filepath.Join(baseDir, "wal.log"))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	for cut := 1; cut < len(full); cut++ {
		dir := t.TempDir()
		p := filepath.Join(dir, "wal.log")
		if err := os.WriteFile(p, full[:cut], 0o644); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
		r, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("cut=%d Open: %v", cut, err)
		}
		items, err := r.Scan(nil)
		if err != nil || len(items) != 0 {
			t.Fatalf("cut=%d expected empty store, got (%v, %v)", cut, items, err)
		}
		info, _ := os.Stat(p)
		if info.Size() != 0 {
			t.Fatalf("cut=%d expected truncated size 0, got %d", cut, info.Size())
		}
		_ = r.Close()
	}
}

func TestWALRecoveryTailGarbageAndTailCRC(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := st.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatalf("Put a: %v", err)
	}
	if err := st.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatalf("Put b: %v", err)
	}
	walPath := filepath.Join(baseDir, "wal.log")
	endOfB := mustStatSize(t, walPath)
	if err := st.Put([]byte("c"), []byte("3")); err != nil {
		t.Fatalf("Put c: %v", err)
	}
	_ = st.Close()
	full, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	garbages := [][]byte{
		{0xde},
		{0xde, 0xad, 0xbe},
		[]byte("WAL1bad"),
		bytes.Repeat([]byte{0x00}, 200),
		bytes.Repeat([]byte{0xab, 0xcd, 0xef}, 100),
	}
	for i, g := range garbages {
		dir := t.TempDir()
		p := filepath.Join(dir, "wal.log")
		data := append(slices.Clone(full), g...)
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatalf("garbage %d WriteFile: %v", i, err)
		}
		r, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("garbage %d Open: %v", i, err)
		}
		if got, err := r.Get([]byte("c")); err != nil || string(got) != "3" {
			t.Fatalf("garbage %d Get c = (%q, %v)", i, got, err)
		}
		if sz := mustStatSize(t, p); sz != int64(len(full)) {
			t.Fatalf("garbage %d size = %d, want %d", i, sz, len(full))
		}
		_ = r.Close()
	}

	// Bit flip in last frame's CRC and payload treated as torn tail.
	for _, flipOff := range []int{int(endOfB) + 12, len(full) - 1} {
		dir := t.TempDir()
		p := filepath.Join(dir, "wal.log")
		data := slices.Clone(full)
		data[flipOff] ^= 0x01
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatalf("flip %d WriteFile: %v", flipOff, err)
		}
		r, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("flip %d Open: %v", flipOff, err)
		}
		if got, err := r.Get([]byte("b")); err != nil || string(got) != "2" {
			t.Fatalf("flip %d Get b = (%q, %v)", flipOff, got, err)
		}
		if _, err := r.Get([]byte("c")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("flip %d Get c expected ErrNotFound, got %v", flipOff, err)
		}
		if sz := mustStatSize(t, p); sz != endOfB {
			t.Fatalf("flip %d size = %d, want %d", flipOff, sz, endOfB)
		}
		_ = r.Close()
	}
}

func TestWALMidLogCorruptionDetected(t *testing.T) {
	baseDir := t.TempDir()
	st, err := Open(baseDir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	var frameStarts []int
	walPath := filepath.Join(baseDir, "wal.log")
	for i := 0; i < 5; i++ {
		frameStarts = append(frameStarts, int(mustStatSize(t, walPath)))
		if err := st.Put([]byte(fmt.Sprintf("k%d", i)), []byte(fmt.Sprintf("value-%d-payload", i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	_ = st.Close()
	full, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	// Corrupt different fields of frame 2 (middle) and byte 0 of frame 0.
	f2 := frameStarts[2]
	corruptions := []struct {
		name string
		off  int
		xor  byte
	}{
		{"frame0_magic", 0, 0xFF},
		{"frame2_magic", f2 + 0, 0x01},
		{"frame2_version", f2 + 4, 0x01},
		{"frame2_type", f2 + 5, 0x10},
		{"frame2_reserved", f2 + 6, 0x01},
		{"frame2_len_msb_huge", f2 + 11, 0x70},
		{"frame2_len_lsb_smaller", f2 + 8, 0x04},
		{"frame2_crc", f2 + 13, 0x80},
		{"frame2_payload", frameStarts[3] - 2, 0x01},
	}

	for _, tc := range corruptions {
		dir := t.TempDir()
		p := filepath.Join(dir, "wal.log")
		data := slices.Clone(full)
		data[tc.off] ^= tc.xor
		if err := os.WriteFile(p, data, 0o644); err != nil {
			t.Fatalf("%s WriteFile: %v", tc.name, err)
		}
		r, err := Open(dir, Options{})
		if !errors.Is(err, ErrCorruptedWAL) {
			if r != nil {
				_ = r.Close()
			}
			t.Fatalf("%s: Open err = %v, want ErrCorruptedWAL", tc.name, err)
		}
		// Ensure directory lock was released on Open failure.
		if err := os.WriteFile(p, full, 0o644); err != nil {
			t.Fatalf("%s restore: %v", tc.name, err)
		}
		r2, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("%s reopen after restore failed: %v", tc.name, err)
		}
		_ = r2.Close()
	}

	// Completely bogus non-empty file.
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "wal.log"), []byte("this is not a valid wal file"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("bogus file: got %v, want ErrCorruptedWAL", err)
	}

	// Valid CRC over structurally invalid payload (empty key).
	dir2 := t.TempDir()
	badPayload := make([]byte, putMetaSize+1)
	// hasTTL=0, expireAt=0, keyLen=0, valLen=1
	binary.LittleEndian.PutUint32(badPayload[13:17], 1)
	badFrame := make([]byte, walHeaderSize+len(badPayload))
	copy(badFrame[0:4], walMagic)
	badFrame[4] = walVersion
	badFrame[5] = recPut
	binary.LittleEndian.PutUint32(badFrame[8:12], uint32(len(badPayload)))
	copy(badFrame[walHeaderSize:], badPayload)
	c := crc32.Update(crc32.Update(0, crcTable, badFrame[:12]), crcTable, badPayload)
	binary.LittleEndian.PutUint32(badFrame[12:16], c)
	if err := os.WriteFile(filepath.Join(dir2, "wal.log"), badFrame, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir2, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("malformed valid-CRC frame: got %v, want ErrCorruptedWAL", err)
	}
}

func TestBatchValidationDuplicatesAndCrashAtomicity(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	st, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	walPath := filepath.Join(dir, "wal.log")

	if err := st.Batch(nil); err != nil {
		t.Fatalf("empty Batch: %v", err)
	}
	if err := st.Put([]byte("base"), []byte("ok")); err != nil {
		t.Fatalf("Put base: %v", err)
	}
	sizeBefore := mustStatSize(t, walPath)

	// Invalid batches must produce zero side effects.
	invalidBatches := [][]BatchOp{
		{
			{Type: OpPut, Key: []byte("should-not-exist"), Value: []byte("1")},
			{Type: OpPut, Key: []byte(""), Value: []byte("bad")},
		},
		{
			{Type: OpPut, Key: []byte("should-not-exist"), Value: []byte("1")},
			{Type: OpPut, Key: []byte("neg"), Value: []byte("bad"), TTL: -time.Millisecond},
		},
		{
			{Type: OpPut, Key: []byte("should-not-exist"), Value: []byte("1")},
			{Type: OpType(99), Key: []byte("x"), Value: []byte("y")},
		},
	}
	for i, ops := range invalidBatches {
		if err := st.Batch(ops); err == nil {
			t.Fatalf("invalid batch %d succeeded", i)
		}
		if _, err := st.Get([]byte("should-not-exist")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("invalid batch %d mutated state", i)
		}
		if sz := mustStatSize(t, walPath); sz != sizeBefore {
			t.Fatalf("invalid batch %d grew WAL: %d -> %d", i, sizeBefore, sz)
		}
	}

	// Duplicate keys & TTL semantics in one batch.
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("dup"), Value: []byte("v1"), TTL: time.Second},
		{Type: OpPut, Key: []byte("dup"), Value: []byte("v2"), TTL: 0}, // clears TTL
		{Type: OpPut, Key: []byte("gone"), Value: []byte("temp")},
		{Type: OpDelete, Key: []byte("gone"), TTL: -time.Second}, // TTL ignored for OpDelete
		{Type: OpPut, Key: []byte("ttl"), Value: []byte("alive"), TTL: 10 * time.Second},
		{Type: OpDelete, Key: []byte("revive")},
		{Type: OpPut, Key: []byte("revive"), Value: []byte("born")},
	})
	if err != nil {
		t.Fatalf("valid Batch: %v", err)
	}
	clk.Advance(5 * time.Second)
	if got, err := st.Get([]byte("dup")); err != nil || string(got) != "v2" {
		t.Fatalf("dup = (%q, %v)", got, err)
	}
	if _, err := st.Get([]byte("gone")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("gone = %v", err)
	}
	if got, err := st.Get([]byte("revive")); err != nil || string(got) != "born" {
		t.Fatalf("revive = (%q, %v)", got, err)
	}

	// Crash atomicity: commit a 100-op batch and truncate inside its frame.
	baseEnd := mustStatSize(t, walPath)
	bigOps := make([]BatchOp, 100)
	for i := range bigOps {
		bigOps[i] = BatchOp{
			Type:  OpPut,
			Key:   []byte(fmt.Sprintf("tx:%03d", i)),
			Value: bytes.Repeat([]byte{byte(i)}, 64),
		}
	}
	if err := st.Batch(bigOps); err != nil {
		t.Fatalf("big Batch: %v", err)
	}
	_ = st.Close()

	full, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	cuts := []int64{
		baseEnd + 3,
		baseEnd + walHeaderSize + 10,
		(baseEnd + int64(len(full))) / 2,
		int64(len(full)) - 1,
	}
	for _, cut := range cuts {
		cdir := t.TempDir()
		if err := os.WriteFile(filepath.Join(cdir, "wal.log"), full[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		r, err := Open(cdir, Options{Now: clk.Now})
		if err != nil {
			t.Fatalf("cut=%d Open: %v", cut, err)
		}
		items, err := r.Scan([]byte("tx:"))
		if err != nil || len(items) != 0 {
			t.Fatalf("cut=%d torn batch leaked %d keys (err=%v)", cut, len(items), err)
		}
		if got, err := r.Get([]byte("base")); err != nil || string(got) != "ok" {
			t.Fatalf("cut=%d base missing: (%q, %v)", cut, got, err)
		}
		_ = r.Close()
	}
}

func TestBatchReaderIsolationUnderConcurrency(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	const numKeys = 20
	var stop atomic.Bool
	var wg sync.WaitGroup

	// Writer commits atomic generations.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for gen := uint64(1); gen <= 500; gen++ {
			ops := make([]BatchOp, numKeys)
			val := make([]byte, 8)
			binary.LittleEndian.PutUint64(val, gen)
			for i := 0; i < numKeys; i++ {
				ops[i] = BatchOp{
					Type:  OpPut,
					Key:   []byte(fmt.Sprintf("g:%02d", i)),
					Value: val,
				}
			}
			if err := st.Batch(ops); err != nil {
				t.Errorf("Batch gen=%d: %v", gen, err)
				return
			}
		}
		stop.Store(true)
	}()

	// Readers must never observe mixed generations.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				items, err := st.Scan([]byte("g:"))
				if err != nil {
					t.Errorf("Scan: %v", err)
					return
				}
				if len(items) == 0 {
					continue
				}
				if len(items) != numKeys {
					t.Errorf("saw partial batch count %d, want %d", len(items), numKeys)
					return
				}
				first := binary.LittleEndian.Uint64(items[0].Value)
				for _, kv := range items[1:] {
					v := binary.LittleEndian.Uint64(kv.Value)
					if v != first {
						t.Errorf("saw mixed generations: %d vs %d", first, v)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
}

func TestTTLExactBoundaryPersistenceAndClear(t *testing.T) {
	dir := t.TempDir()
	// Start at -5s so expireAt for TTL=5s equals UnixNano 0 (tests no sentinel bug).
	clk := newFakeClock(time.Unix(0, -5*int64(time.Second)))
	st, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	if !errors.Is(st.PutWithTTL([]byte("k"), []byte("v"), 0), ErrInvalidTTL) {
		t.Fatal("TTL=0 expected ErrInvalidTTL")
	}
	if !errors.Is(st.PutWithTTL([]byte("k"), []byte("v"), -time.Nanosecond), ErrInvalidTTL) {
		t.Fatal("TTL<0 expected ErrInvalidTTL")
	}
	if _, err := st.Get([]byte("k")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("invalid TTL should not write: %v", err)
	}

	if err := st.PutWithTTL([]byte("epoch0"), []byte("val0"), 5*time.Second); err != nil {
		t.Fatalf("PutWithTTL epoch0: %v", err)
	}
	if err := st.PutWithTTL([]byte("stay"), []byte("v1"), 3*time.Second); err != nil {
		t.Fatalf("PutWithTTL stay: %v", err)
	}
	// Overwrite with plain Put clears TTL.
	if err := st.Put([]byte("stay"), []byte("forever")); err != nil {
		t.Fatalf("Put stay: %v", err)
	}
	if err := st.PutWithTTL([]byte("huge"), []byte("far"), math.MaxInt64); err != nil {
		t.Fatalf("PutWithTTL huge: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen 1ns before epoch0 expires.
	clk.Advance(5*time.Second - time.Nanosecond)
	st2, err := Open(dir, Options{SyncWrites: true, Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen 1: %v", err)
	}
	if got, err := st2.Get([]byte("epoch0")); err != nil || string(got) != "val0" {
		t.Fatalf("epoch0 at -1ns = (%q, %v)", got, err)
	}
	if got, err := st2.Get([]byte("huge")); err != nil || string(got) != "far" {
		t.Fatalf("huge = (%q, %v)", got, err)
	}

	// Advance 1ns -> epoch0 expires exactly now.
	clk.Advance(time.Nanosecond)
	if _, err := st2.Get([]byte("epoch0")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("epoch0 at boundary expected ErrNotFound, got %v", err)
	}
	items, err := st2.Scan(nil)
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	if len(items) != 2 || string(items[0].Key) != "huge" || string(items[1].Key) != "stay" {
		t.Fatalf("unexpected Scan after expiry: %+v", items)
	}
	_ = st2.Close()

	// Reopen far in the future: stay (TTL cleared) and huge must survive; epoch0 gone.
	clk.Advance(365 * 24 * time.Hour)
	st3, err := Open(dir, Options{Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen 2: %v", err)
	}
	defer st3.Close()
	if _, err := st3.Get([]byte("epoch0")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("epoch0 after reopen expected ErrNotFound, got %v", err)
	}
	if got, err := st3.Get([]byte("stay")); err != nil || string(got) != "forever" {
		t.Fatalf("stay after reopen = (%q, %v)", got, err)
	}
	if got, err := st3.Get([]byte("huge")); err != nil || string(got) != "far" {
		t.Fatalf("huge after reopen = (%q, %v)", got, err)
	}
}

func TestTTLWithDefaultClock(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := st.PutWithTTL([]byte("short"), []byte("123"), 80*time.Millisecond); err != nil {
		t.Fatalf("PutWithTTL: %v", err)
	}
	if got, err := st.Get([]byte("short")); err != nil || string(got) != "123" {
		t.Fatalf("before expiry: (%q, %v)", got, err)
	}
	time.Sleep(120 * time.Millisecond)
	if _, err := st.Get([]byte("short")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("after expiry expected ErrNotFound, got %v", err)
	}
	_ = st.Close()
}

func TestCompactShrinksAndPreservesTTL(t *testing.T) {
	dir := t.TempDir()
	clk := newFakeClock(time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC))
	walPath := filepath.Join(dir, "wal.log")
	// Leave a stale temp file behind to verify Open cleans it up.
	if err := os.WriteFile(filepath.Join(dir, compactTmpName), []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir, Options{SyncWrites: false, Now: clk.Now})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, compactTmpName)); !os.IsNotExist(err) {
		t.Fatalf("expected stale compact tmp removed on Open, err=%v", err)
	}

	payload := bytes.Repeat([]byte("x"), 1024)
	for i := 0; i < 500; i++ {
		if err := st.Put([]byte("hot"), payload); err != nil {
			t.Fatal(err)
		}
		if err := st.Put([]byte(fmt.Sprintf("del:%d", i)), payload); err != nil {
			t.Fatal(err)
		}
		if err := st.Delete([]byte(fmt.Sprintf("del:%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.PutWithTTL([]byte("exp_soon"), []byte("bye"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("exp_later"), []byte("hi"), 60*time.Second); err != nil {
		t.Fatal(err)
	}

	before := mustStatSize(t, walPath)
	clk.Advance(20 * time.Second)
	if err := st.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	after := mustStatSize(t, walPath)
	if after >= before/10 {
		t.Fatalf("Compact did not shrink WAL enough: before=%d after=%d", before, after)
	}
	_ = st.Close()

	st2, err := Open(dir, Options{Now: clk.Now})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	if got, err := st2.Get([]byte("hot")); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("hot mismatch after compact+reopen: err=%v len=%d", err, len(got))
	}
	if _, err := st2.Get([]byte("exp_soon")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("exp_soon should be gone: %v", err)
	}
	if got, err := st2.Get([]byte("exp_later")); err != nil || string(got) != "hi" {
		t.Fatalf("exp_later = (%q, %v)", got, err)
	}
	// Advance past exp_later and compact down to 0 bytes after deleting hot.
	clk.Advance(50 * time.Second)
	if err := st2.Delete([]byte("hot")); err != nil {
		t.Fatal(err)
	}
	if err := st2.Compact(); err != nil {
		t.Fatalf("second Compact: %v", err)
	}
	if sz := mustStatSize(t, walPath); sz != 0 {
		t.Fatalf("expected 0-byte WAL after deleting/expiring all keys, got %d", sz)
	}
	_ = st2.Close()
}

func TestOnlineCompactionConcurrencyZeroLoss(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Seed bulk data so Compact does real I/O concurrently with writers/readers.
	seedVal := bytes.Repeat([]byte("S"), 4096)
	for i := 0; i < 400; i++ {
		if err := st.Put([]byte(fmt.Sprintf("seed:%04d", i)), seedVal); err != nil {
			t.Fatal(err)
		}
	}

	const writers = 6
	const opsPerWriter = 300
	expected := make(map[string][]byte)
	var expMu sync.Mutex
	var stop atomic.Bool
	var wg sync.WaitGroup

	// Concurrent compactors.
	for c := 0; c < 2; c++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				if err := st.Compact(); err != nil {
					t.Errorf("Compact: %v", err)
					return
				}
			}
		}()
	}

	// Concurrent readers.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for !stop.Load() {
				_, err := st.Get([]byte(fmt.Sprintf("seed:%04d", id%400)))
				if err != nil {
					t.Errorf("reader Get seed: %v", err)
					return
				}
				if _, err := st.Scan([]byte("w:")); err != nil {
					t.Errorf("reader Scan: %v", err)
					return
				}
			}
		}(r)
	}

	// Concurrent writers owning disjoint keyspaces.
	var writerWG sync.WaitGroup
	for w := 0; w < writers; w++ {
		writerWG.Add(1)
		go func(id int) {
			defer writerWG.Done()
			for i := 0; i < opsPerWriter; i++ {
				k := []byte(fmt.Sprintf("w:%d:%03d", id, i%50))
				v := []byte(fmt.Sprintf("val-%d-%d", id, i))
				switch i % 5 {
				case 0:
					err := st.Batch([]BatchOp{
						{Type: OpPut, Key: k, Value: v},
						{Type: OpPut, Key: []byte(fmt.Sprintf("w:%d:b:%03d", id, i%25)), Value: v},
					})
					if err != nil {
						t.Errorf("writer %d Batch: %v", id, err)
						return
					}
					expMu.Lock()
					expected[string(k)] = v
					expected[fmt.Sprintf("w:%d:b:%03d", id, i%25)] = v
					expMu.Unlock()
				case 3:
					if err := st.Delete(k); err != nil {
						t.Errorf("writer %d Delete: %v", id, err)
						return
					}
					expMu.Lock()
					delete(expected, string(k))
					expMu.Unlock()
				case 4:
					if err := st.PutWithTTL(k, v, time.Hour); err != nil {
						t.Errorf("writer %d PutWithTTL: %v", id, err)
						return
					}
					expMu.Lock()
					expected[string(k)] = v
					expMu.Unlock()
				default:
					if err := st.Put(k, v); err != nil {
						t.Errorf("writer %d Put: %v", id, err)
						return
					}
					expMu.Lock()
					expected[string(k)] = v
					expMu.Unlock()
				}
			}
		}(w)
	}

	writerWG.Wait()
	stop.Store(true)
	wg.Wait()

	// Verify in-memory state.
	verifyExpected := func(label string, s *Store) {
		t.Helper()
		items, err := s.Scan([]byte("w:"))
		if err != nil {
			t.Fatalf("%s Scan: %v", label, err)
		}
		if len(items) != len(expected) {
			t.Fatalf("%s count mismatch: got %d want %d", label, len(items), len(expected))
		}
		for _, kv := range items {
			want, ok := expected[string(kv.Key)]
			if !ok || !bytes.Equal(kv.Value, want) {
				t.Fatalf("%s key %q = %q, want (%q, %v)", label, kv.Key, kv.Value, want, ok)
			}
		}
		for i := 0; i < 400; i++ {
			got, err := s.Get([]byte(fmt.Sprintf("seed:%04d", i)))
			if err != nil || !bytes.Equal(got, seedVal) {
				t.Fatalf("%s seed:%04d lost or corrupt: err=%v len=%d", label, i, err, len(got))
			}
		}
	}

	verifyExpected("in-memory", st)
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer st2.Close()
	verifyExpected("after-reopen", st2)
}

func TestDefensiveCopyScanOrderAndLifecycle(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Input aliasing on Put & Batch.
	k := []byte("key1")
	v := []byte("val1")
	if err := st.Put(k, v); err != nil {
		t.Fatal(err)
	}
	k[0], v[0] = 'X', 'Z'

	bk := []byte("bkey")
	bv := []byte("bval")
	if err := st.Batch([]BatchOp{{Type: OpPut, Key: bk, Value: bv}}); err != nil {
		t.Fatal(err)
	}
	bk[0], bv[0] = 'Q', 'W'

	got, err := st.Get([]byte("key1"))
	if err != nil || string(got) != "val1" {
		t.Fatalf("input aliasing corrupted key1: (%q, %v)", got, err)
	}
	got[0] = '!'
	got2, err := st.Get([]byte("key1"))
	if err != nil || string(got2) != "val1" {
		t.Fatalf("Get return aliasing corrupted key1: (%q, %v)", got2, err)
	}

	items, err := st.Scan(nil)
	if err != nil || len(items) != 2 {
		t.Fatalf("Scan(nil) = (%+v, %v)", items, err)
	}
	items[0].Key[0] = '#'
	items[0].Value[0] = '$'
	if g, err := st.Get([]byte("bkey")); err != nil || string(g) != "bval" {
		t.Fatalf("Scan return aliasing corrupted bkey: (%q, %v)", g, err)
	}

	// Directory locking via equivalent paths.
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		t.Fatalf("duplicate Open same dir = %v, want ErrDirLocked", err)
	}
	altPath := filepath.Join(dir, ".", "..", filepath.Base(dir))
	if _, err := Open(altPath, Options{}); !errors.Is(err, ErrDirLocked) {
		t.Fatalf("duplicate Open alt path = %v, want ErrDirLocked", err)
	}

	// Concurrent idempotent Close.
	var closeWG sync.WaitGroup
	for i := 0; i < 8; i++ {
		closeWG.Add(1)
		go func() {
			defer closeWG.Done()
			if err := st.Close(); err != nil {
				t.Errorf("concurrent Close: %v", err)
			}
		}()
	}
	closeWG.Wait()

	// Every method returns ErrClosed after Close.
	if !errors.Is(st.Put([]byte("a"), []byte("b")), ErrClosed) {
		t.Fatal("Put after Close")
	}
	if !errors.Is(st.PutWithTTL([]byte("a"), []byte("b"), -1), ErrClosed) {
		t.Fatal("PutWithTTL(-1) after Close should return ErrClosed")
	}
	if _, err := st.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatal("Get after Close")
	}
	if !errors.Is(st.Delete([]byte("a")), ErrClosed) {
		t.Fatal("Delete after Close")
	}
	if !errors.Is(st.Batch(nil), ErrClosed) {
		t.Fatal("Batch(nil) after Close")
	}
	if _, err := st.Scan(nil); !errors.Is(err, ErrClosed) {
		t.Fatal("Scan after Close")
	}
	if !errors.Is(st.Compact(), ErrClosed) {
		t.Fatal("Compact after Close")
	}

	// Reopen succeeds after Close.
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen after Close failed: %v", err)
	}
	_ = st2.Close()
}

func TestCrossProcessDirLockHelper(t *testing.T) {
	dir := os.Getenv("KV_LOCK_HELPER_DIR")
	if dir == "" {
		t.Skip("helper subprocess only")
	}
	_, err := Open(dir, Options{})
	if errors.Is(err, ErrDirLocked) {
		os.Exit(42)
	}
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	os.Exit(0)
}

func TestCrossProcessDirLock(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st.Close()

	cmd := exec.Command(os.Args[0], "-test.run=^TestCrossProcessDirLockHelper$")
	cmd.Env = append(os.Environ(), "KV_LOCK_HELPER_DIR="+dir)
	err = cmd.Run()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 42 {
		t.Fatalf("expected child exit code 42 (ErrDirLocked), got err=%v", err)
	}
}

func TestPerformanceSLA(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	const n = 20000
	val := bytes.Repeat([]byte("v"), 64)
	t0 := time.Now()
	for i := 0; i < n; i++ {
		if err := st.Put([]byte(fmt.Sprintf("p:%06d", i)), val); err != nil {
			t.Fatal(err)
		}
	}
	putDur := time.Since(t0)

	t1 := time.Now()
	for i := 0; i < n; i++ {
		if _, err := st.Get([]byte(fmt.Sprintf("p:%06d", i))); err != nil {
			t.Fatal(err)
		}
	}
	getDur := time.Since(t1)

	batchOps := make([]BatchOp, 1000)
	for i := range batchOps {
		batchOps[i] = BatchOp{Type: OpPut, Key: []byte(fmt.Sprintf("b:%04d", i)), Value: val}
	}
	t2 := time.Now()
	if err := st.Batch(batchOps); err != nil {
		t.Fatal(err)
	}
	batchDur := time.Since(t2)

	t3 := time.Now()
	items, err := st.Scan([]byte("p:"))
	if err != nil || len(items) != n {
		t.Fatalf("Scan: len=%d err=%v", len(items), err)
	}
	scanDur := time.Since(t3)

	t4 := time.Now()
	if err := st.Compact(); err != nil {
		t.Fatal(err)
	}
	compactDur := time.Since(t4)
	_ = st.Close()

	t5 := time.Now()
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	reopenDur := time.Since(t5)
	_ = st2.Close()

	t.Logf("Perf (N=%d): Put=%v Get=%v Batch(1k)=%v Scan=%v Compact=%v Reopen=%v",
		n, putDur, getDur, batchDur, scanDur, compactDur, reopenDur)
}

func mustStatSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("Stat %s: %v", path, err)
	}
	return info.Size()
}
