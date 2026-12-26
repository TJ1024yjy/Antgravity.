package kv

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBinaryPayloadsAndAliasing(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	rawKey := []byte{0x00, '\n', '\r', '\t', 0xff, 0xfe, 'k'}
	rawVal := []byte{'v', 0x00, '\n', '\r', 0x80, 0x99, 0xff}
	keyInput := append([]byte(nil), rawKey...)
	valInput := append([]byte(nil), rawVal...)

	if err := st.Put(keyInput, valInput); err != nil {
		t.Fatalf("Put binary: %v", err)
	}
	// Mutate caller slices after Put
	keyInput[0] = 'X'
	valInput[0] = 'Y'

	// Empty value allowed, empty key rejected
	if err := st.Put([]byte("empty-val"), []byte{}); err != nil {
		t.Fatalf("Put empty val: %v", err)
	}
	if err := st.Put(nil, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if err := st.Delete([]byte{}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey on Delete, got %v", err)
	}

	got, err := st.Get(rawKey)
	if err != nil || !bytes.Equal(got, rawVal) {
		t.Fatalf("Get binary mismatch: got %x err=%v", got, err)
	}
	// Mutate returned slice and ensure internal value unaffected
	got[0] = 'Z'
	got2, err := st.Get(rawKey)
	if err != nil || !bytes.Equal(got2, rawVal) {
		t.Fatalf("Get aliasing leak: got %x", got2)
	}

	emptyGot, err := st.Get([]byte("empty-val"))
	if err != nil || len(emptyGot) != 0 {
		t.Fatalf("Get empty-val = (%v, %v)", emptyGot, err)
	}

	scanRes, err := st.Scan(nil)
	if err != nil || len(scanRes) != 2 {
		t.Fatalf("Scan all: len=%d err=%v", len(scanRes), err)
	}
	scanRes[0].Key[0] ^= 0xff
	scanRes[0].Value[0] ^= 0xff

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()

	got3, err := st2.Get(rawKey)
	if err != nil || !bytes.Equal(got3, rawVal) {
		t.Fatalf("After reopen binary mismatch: %x, %v", got3, err)
	}
}

func TestCrashRecoveryTornTailAndMidLogCorruption(t *testing.T) {
	// 1. Torn tail truncation (both mid-payload and mid-header)
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for i := 0; i < 5; i++ {
		if err := st.Put([]byte(fmt.Sprintf("k%d", i)), []byte(fmt.Sprintf("val-%04d", i))); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	_ = st.Close()

	walPath := filepath.Join(dir, "wal.log")
	origBytes, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}

	// Cut 5 bytes off last record -> k0..k3 must survive, k4 ignored
	if err := os.WriteFile(walPath, origBytes[:len(origBytes)-5], 0o644); err != nil {
		t.Fatalf("WriteFile truncated: %v", err)
	}
	st2, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open after tail truncation should succeed, got %v", err)
	}
	for i := 0; i < 4; i++ {
		v, err := st2.Get([]byte(fmt.Sprintf("k%d", i)))
		if err != nil || string(v) != fmt.Sprintf("val-%04d", i) {
			t.Fatalf("expected k%d intact, got %q err=%v", i, v, err)
		}
	}
	if _, err := st2.Get([]byte("k4")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected torn k4 discarded, got %v", err)
	}
	_ = st2.Close()

	// 2. Tail garbage injection -> ignored and truncated cleanly
	afterTrunc, _ := os.ReadFile(walPath)
	withGarbage := append(append([]byte(nil), afterTrunc...), []byte("GARBAGE_TAIL_BYTES_1234567890")...)
	if err := os.WriteFile(walPath, withGarbage, 0o644); err != nil {
		t.Fatalf("WriteFile garbage: %v", err)
	}
	st3, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open after tail garbage failed: %v", err)
	}
	_ = st3.Close()
	cleanSize, _ := os.Stat(walPath)
	if cleanSize.Size() != int64(len(afterTrunc)) {
		t.Fatalf("expected wal truncated to %d, got %d", len(afterTrunc), cleanSize.Size())
	}

	// 3. Mid-log bit flip (payload, header magic, and header length) -> MUST return ErrCorruptedWAL
	for _, flipPos := range []int{0, 10, 13, 22, len(afterTrunc)/2 + 3} {
		corrupted := append([]byte(nil), afterTrunc...)
		corrupted[flipPos] ^= 0x01
		badDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(badDir, "wal.log"), corrupted, 0o644); err != nil {
			t.Fatalf("WriteFile mid-corrupt: %v", err)
		}
		badSt, err := Open(badDir, Options{})
		if badSt != nil {
			_ = badSt.Close()
		}
		if !errors.Is(err, ErrCorruptedWAL) {
			t.Fatalf("flipPos=%d: expected ErrCorruptedWAL, got %v", flipPos, err)
		}
	}
}

func TestAtomicBatchAndTornBatchCrash(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	_ = st.Put([]byte("base"), []byte("v0"))

	// Invalid batch (second op has empty key) must fail atomically with zero side effects
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("base"), Value: []byte("dirty")},
		{Type: OpPut, Key: []byte{}, Value: []byte("bad")},
	})
	if !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if got, _ := st.Get([]byte("base")); string(got) != "v0" {
		t.Fatalf("failed batch mutated state: %q", got)
	}

	// Invalid negative TTL in batch
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("base"), Value: []byte("dirty")},
		{Type: OpPut, Key: []byte("k2"), Value: []byte("v2"), TTL: -time.Second},
	})
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}

	// Valid multi-op batch, then simulate torn write inside the batch frame
	walPath := filepath.Join(dir, "wal.log")
	_ = st.Close()
	beforeBatch, _ := os.ReadFile(walPath)

	st, err = Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("b1"), Value: []byte("1111111111")},
		{Type: OpPut, Key: []byte("b2"), Value: []byte("2222222222")},
		{Type: OpDelete, Key: []byte("base")},
	})
	if err != nil {
		t.Fatalf("Valid batch: %v", err)
	}
	_ = st.Close()

	afterBatch, _ := os.ReadFile(walPath)
	// Truncate right in the middle of the batch frame (after b1 bytes, before end of frame)
	midBatch := len(beforeBatch) + (len(afterBatch)-len(beforeBatch))/2
	if err := os.WriteFile(walPath, afterBatch[:midBatch], 0o644); err != nil {
		t.Fatalf("WriteFile midBatch: %v", err)
	}

	stRecovered, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open after torn batch: %v", err)
	}
	defer stRecovered.Close()

	if _, err := stRecovered.Get([]byte("b1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("partial batch leaked b1! err=%v", err)
	}
	if got, err := stRecovered.Get([]byte("base")); err != nil || string(got) != "v0" {
		t.Fatalf("base should still be v0 after torn batch, got %q err=%v", got, err)
	}
}

func TestTTLSemanticsAndPersistence(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(1_700_000_000, 0)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		mu.Lock()
		now = now.Add(d)
		mu.Unlock()
	}

	st, err := Open(dir, Options{SyncWrites: true, Now: clock})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := st.PutWithTTL([]byte("zero"), []byte("v"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}
	if err := st.PutWithTTL([]byte("short"), []byte("s"), 5*time.Second); err != nil {
		t.Fatalf("PutWithTTL short: %v", err)
	}
	if err := st.PutWithTTL([]byte("long"), []byte("l"), 20*time.Second); err != nil {
		t.Fatalf("PutWithTTL long: %v", err)
	}
	if err := st.PutWithTTL([]byte("cleared"), []byte("c1"), 5*time.Second); err != nil {
		t.Fatalf("PutWithTTL cleared: %v", err)
	}
	// Overwrite with plain Put clears TTL
	if err := st.Put([]byte("cleared"), []byte("c2")); err != nil {
		t.Fatalf("Put cleared: %v", err)
	}
	_ = st.Close()

	// Advance 10s while closed -> "short" expired, "long" has 10s left, "cleared" never expires
	advance(10 * time.Second)
	st2, err := Open(dir, Options{SyncWrites: true, Now: clock})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()

	if _, err := st2.Get([]byte("short")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("short should be expired after reopen, got %v", err)
	}
	if got, err := st2.Get([]byte("long")); err != nil || string(got) != "l" {
		t.Fatalf("long should still be alive: %q %v", got, err)
	}
	if got, err := st2.Get([]byte("cleared")); err != nil || string(got) != "c2" {
		t.Fatalf("cleared should never expire: %q %v", got, err)
	}

	items, err := st2.Scan(nil)
	if err != nil || len(items) != 2 {
		t.Fatalf("Scan expected 2 live items, got %d (%v)", len(items), err)
	}

	// Advance another 11s -> "long" now expires
	advance(11 * time.Second)
	if _, err := st2.Get([]byte("long")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("long should have expired at +21s, got %v", err)
	}
}

func TestOnlineCompactionConcurrentWritesAndLocking(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	// Directory lock check
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		t.Fatalf("expected ErrDirLocked on duplicate Open, got %v", err)
	}

	// Seed heavy overwrite & tombstone history
	for round := 0; round < 20; round++ {
		for k := 0; k < 100; k++ {
			_ = st.Put([]byte(fmt.Sprintf("seed:%03d", k)), bytes.Repeat([]byte("x"), 256))
		}
	}
	for k := 50; k < 100; k++ {
		_ = st.Delete([]byte(fmt.Sprintf("seed:%03d", k)))
	}

	walPath := filepath.Join(dir, "wal.log")
	beforeInfo, _ := os.Stat(walPath)
	if err := st.Compact(); err != nil {
		t.Fatalf("initial Compact: %v", err)
	}
	afterInfo, _ := os.Stat(walPath)
	if afterInfo.Size() >= beforeInfo.Size()/4 {
		t.Fatalf("expected Compact to shrink WAL significantly: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}

	// Hammer concurrent writes, reads, scans, and compactions simultaneously
	var wg sync.WaitGroup
	const writers = 6
	const opsPerWriter = 150
	var stopReaders atomic.Bool

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < opsPerWriter; i++ {
				k := []byte(fmt.Sprintf("conc:w%d:%04d", id, i))
				v := []byte(fmt.Sprintf("val-%d-%d", id, i))
				if i%3 == 0 {
					if err := st.Batch([]BatchOp{
						{Type: OpPut, Key: k, Value: v},
						{Type: OpPut, Key: []byte(fmt.Sprintf("batch:w%d:%04d", id, i)), Value: v},
					}); err != nil {
						t.Errorf("Batch err: %v", err)
					}
				} else {
					if err := st.Put(k, v); err != nil {
						t.Errorf("Put err: %v", err)
					}
				}
			}
		}(w)
	}

	// Concurrent compactor
	wg.Add(1)
	go func() {
		defer wg.Done()
		for c := 0; c < 12; c++ {
			if err := st.Compact(); err != nil {
				t.Errorf("concurrent Compact err: %v", err)
			}
			time.Sleep(2 * time.Millisecond)
		}
	}()

	// Concurrent readers
	var rwg sync.WaitGroup
	for r := 0; r < 4; r++ {
		rwg.Add(1)
		go func() {
			defer rwg.Done()
			for !stopReaders.Load() {
				_, _ = st.Get([]byte("seed:001"))
				_, _ = st.Scan([]byte("conc:"))
			}
		}()
	}

	wg.Wait()
	stopReaders.Store(true)
	rwg.Wait()

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	// Idempotent Close and ErrClosed checks
	if err := st.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := st.Get([]byte("seed:001")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Get, got %v", err)
	}
	if err := st.Put([]byte("a"), []byte("b")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Put, got %v", err)
	}
	if err := st.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Compact, got %v", err)
	}

	// Reopen and verify EVERY single concurrent write survived compaction + restart!
	stReopen, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Reopen after concurrent compaction: %v", err)
	}
	defer stReopen.Close()

	for w := 0; w < writers; w++ {
		for i := 0; i < opsPerWriter; i++ {
			k := []byte(fmt.Sprintf("conc:w%d:%04d", w, i))
			want := fmt.Sprintf("val-%d-%d", w, i)
			got, err := stReopen.Get(k)
			if err != nil || string(got) != want {
				t.Fatalf("lost concurrent write %s: got=%q err=%v", k, got, err)
			}
			if i%3 == 0 {
				bk := []byte(fmt.Sprintf("batch:w%d:%04d", w, i))
				bgot, err := stReopen.Get(bk)
				if err != nil || string(bgot) != want {
					t.Fatalf("lost concurrent batch write %s: got=%q err=%v", bk, bgot, err)
				}
			}
		}
	}
}
