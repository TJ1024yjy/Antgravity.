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

func TestBinarySafetyAndDefensiveCopy(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}

	k := []byte{0x00, '\n', '\r', 0xff, 0xfe, 'a'}
	v := []byte{'x', '\n', 0x00, '\t', 0x80, 0xff}
	kCopy := cloneBytes(k)
	vCopy := cloneBytes(v)

	if err := st.Put(k, v); err != nil {
		t.Fatalf("Put binary: %v", err)
	}
	if err := st.Put([]byte("emptyval"), []byte{}); err != nil {
		t.Fatalf("Put emptyval: %v", err)
	}
	// Mutate caller slices
	k[0] = 'Z'
	v[0] = 'Z'

	got, err := st.Get(kCopy)
	if err != nil || !bytes.Equal(got, vCopy) {
		t.Fatalf("Get binary = (%v, %v), want %v", got, err, vCopy)
	}
	got[0] = 'Q'
	got2, err := st.Get(kCopy)
	if err != nil || !bytes.Equal(got2, vCopy) {
		t.Fatalf("Get leaked aliasing: %v", got2)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Reopen: %v", err)
	}
	defer st2.Close()

	got3, err := st2.Get(kCopy)
	if err != nil || !bytes.Equal(got3, vCopy) {
		t.Fatalf("After reopen Get binary = (%v, %v), want %v", got3, err, vCopy)
	}
	ev, err := st2.Get([]byte("emptyval"))
	if err != nil || len(ev) != 0 {
		t.Fatalf("After reopen emptyval = (%v, %v)", ev, err)
	}

	if err := st2.Put([]byte{}, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if err := st2.Delete([]byte{}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey on Delete, got %v", err)
	}
}

func TestCrashRecoveryTailAndMidCorruption(t *testing.T) {
	// 1. Tail truncation + tail garbage + tail torn CRC
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	walPath := filepath.Join(dir, "wal.log")
	orig, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}

	// Inject garbage at tail
	if err := os.WriteFile(walPath, append(cloneBytes(orig), []byte("GARBAGE")...), 0o644); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open with tail garbage failed: %v", err)
	}
	if v, err := st2.Get([]byte("k2")); err != nil || string(v) != "v2" {
		t.Fatalf("expected k2=v2, got %q %v", v, err)
	}
	_ = st2.Close()

	// Append atomic batch then truncate mid-batch
	st3, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st3.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("b1"), Value: []byte("val1")},
		{Type: OpPut, Key: []byte("b2"), Value: []byte("val2")},
		{Type: OpPut, Key: []byte("k1"), Value: []byte("overwritten")},
	}); err != nil {
		t.Fatal(err)
	}
	_ = st3.Close()

	withBatch, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	// Truncate halfway through batch frame
	if err := os.WriteFile(walPath, withBatch[:len(withBatch)-15], 0o644); err != nil {
		t.Fatal(err)
	}
	st4, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open with torn batch failed: %v", err)
	}
	if _, err := st4.Get([]byte("b1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected b1 rolled back, got %v", err)
	}
	if v, err := st4.Get([]byte("k1")); err != nil || string(v) != "v1" {
		t.Fatalf("expected k1=v1 preserved, got %q %v", v, err)
	}
	_ = st4.Close()

	// Tail CRC bit-flip on last frame
	reRead, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	reRead[len(reRead)-1] ^= 0xff
	if err := os.WriteFile(walPath, reRead, 0o644); err != nil {
		t.Fatal(err)
	}
	st5, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open with tail CRC flip failed: %v", err)
	}
	if v, err := st5.Get([]byte("k1")); err != nil || string(v) != "v1" {
		t.Fatalf("expected k1=v1, got %q %v", v, err)
	}
	if _, err := st5.Get([]byte("k2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected last torn frame k2 dropped, got %v", err)
	}
	_ = st5.Close()

	// 2. Mid-log bit flip MUST return ErrCorruptedWAL
	dir2 := t.TempDir()
	sm, err := Open(dir2, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := sm.Put([]byte(fmt.Sprintf("m%d", i)), []byte("payload-data-12345")); err != nil {
			t.Fatal(err)
		}
	}
	_ = sm.Close()

	wp2 := filepath.Join(dir2, "wal.log")
	raw2, err := os.ReadFile(wp2)
	if err != nil {
		t.Fatal(err)
	}
	// Flip byte inside first record payload
	raw2[walHeaderSize+10] ^= 0x01
	if err := os.WriteFile(wp2, raw2, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir2, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("expected ErrCorruptedWAL on mid-log corruption, got %v", err)
	}
}

func TestTTLAcrossRestartAndClear(t *testing.T) {
	dir := t.TempDir()
	nowNs := atomic.Int64{}
	nowNs.Store(time.Unix(1_700_000_000, 0).UnixNano())
	clock := func() time.Time { return time.Unix(0, nowNs.Load()) }

	st, err := Open(dir, Options{SyncWrites: true, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("a"), []byte("1"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}
	if err := st.PutWithTTL([]byte("temp"), []byte("hello"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("perm"), []byte("v1"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	// Put without TTL clears TTL
	if err := st.Put([]byte("perm"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Advance 5 seconds and reopen
	nowNs.Add(int64(5 * time.Second))
	st2, err := Open(dir, Options{Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := st2.Get([]byte("temp")); err != nil || string(v) != "hello" {
		t.Fatalf("temp should still exist: %q %v", v, err)
	}
	_ = st2.Close()

	// Advance another 6 seconds (total 11s > 10s) and reopen
	nowNs.Add(int64(6 * time.Second))
	st3, err := Open(dir, Options{Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer st3.Close()
	if _, err := st3.Get([]byte("temp")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("temp should have expired, got %v", err)
	}
	if v, err := st3.Get([]byte("perm")); err != nil || string(v) != "v2" {
		t.Fatalf("perm should persist with cleared TTL, got %q %v", v, err)
	}
	items, err := st3.Scan(nil)
	if err != nil || len(items) != 1 || string(items[0].Key) != "perm" {
		t.Fatalf("unexpected Scan after expiration: %+v %v", items, err)
	}
}

func TestBatchAtomicityAndValidation(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Validation failure must have zero side effects
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("ok"), Value: []byte("1")},
		{Type: OpPut, Key: []byte(""), Value: []byte("bad")},
	})
	if !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if _, err := st.Get([]byte("ok")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("batch validation leaked partial write")
	}

	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("ok"), Value: []byte("1")},
		{Type: OpPut, Key: []byte("badttl"), Value: []byte("2"), TTL: -time.Second},
	})
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}
	if _, err := st.Get([]byte("ok")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("batch TTL validation leaked partial write")
	}

	// Same key overwritten in order inside batch
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("x"), Value: []byte("1")},
		{Type: OpDelete, Key: []byte("x")},
		{Type: OpPut, Key: []byte("x"), Value: []byte("final")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if v, err := st.Get([]byte("x")); err != nil || string(v) != "final" {
		t.Fatalf("expected final, got %q %v", v, err)
	}
}

func TestConcurrentCompactAndAtomicityRace(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}

	// Inflate log first
	for i := 0; i < 300; i++ {
		if err := st.Put([]byte("hot"), bytes.Repeat([]byte("A"), 256)); err != nil {
			t.Fatal(err)
		}
	}
	beforeInfo, err := os.Stat(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})

	// Concurrent compactor
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if err := st.Compact(); err != nil {
					t.Errorf("Compact failed: %v", err)
					return
				}
			}
		}
	}()

	// Concurrent readers checking batch atomicity
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				items, err := st.Scan([]byte("pair:"))
				if err == nil && len(items) == 2 && !bytes.Equal(items[0].Value, items[1].Value) {
					t.Errorf("torn batch observed in Scan: %q vs %q", items[0].Value, items[1].Value)
					return
				}
				_, _ = st.Scan([]byte("w:"))
			}
		}
	}()

	// Concurrent writers
	expected := make(map[string]string)
	var expMu sync.Mutex
	var writers sync.WaitGroup
	for w := 0; w < 6; w++ {
		writers.Add(1)
		go func(id int) {
			defer writers.Done()
			for i := 0; i < 200; i++ {
				k := fmt.Sprintf("w:%d:%d", id, i)
				v := fmt.Sprintf("val-%d-%d", id, i)
				if err := st.Put([]byte(k), []byte(v)); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				expMu.Lock()
				expected[k] = v
				expMu.Unlock()
				if i%10 == 0 {
					tag := []byte(fmt.Sprintf("p-%d-%d", id, i))
					if err := st.Batch([]BatchOp{
						{Type: OpPut, Key: []byte("pair:1"), Value: tag},
						{Type: OpPut, Key: []byte("pair:2"), Value: tag},
					}); err != nil {
						t.Errorf("Batch: %v", err)
						return
					}
				}
			}
		}(w)
	}
	writers.Wait()
	close(stop)
	wg.Wait()

	// Final compact should shrink hot key history
	if err := st.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	afterInfo, err := os.Stat(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("expected compacted wal.log (%d) to be smaller than inflated wal.log (%d)", afterInfo.Size(), beforeInfo.Size())
	}

	// Reopen and verify zero lost writes!
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	for k, want := range expected {
		got, err := st2.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("after reopen key %s = (%q, %v), want %q", k, got, err, want)
		}
	}
}

func TestDirLockAndCloseSemantics(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		t.Fatalf("expected ErrDirLocked, got %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	// Idempotent close
	if err := st.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}
	if err := st.Put([]byte("a"), []byte("b")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Put, got %v", err)
	}
	if _, err := st.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Get, got %v", err)
	}
	if err := st.Batch(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on empty Batch, got %v", err)
	}
	if err := st.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed on Compact, got %v", err)
	}

	// Can reopen after close
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen after close failed: %v", err)
	}
	_ = st2.Close()
}
