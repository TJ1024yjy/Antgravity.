package kv

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock {
	return &fakeClock{t: time.Unix(1_700_000_000, 0)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func mustOpen(t *testing.T, dir string, opts Options) *Store {
	t.Helper()
	st, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return st
}

func TestBinarySafetyAndEmptyKey(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})
	key := []byte{0x00, '\n', '\r', '\t', 0xff, 0xfe, 'x'}
	val := []byte{0x00, 0x01, '\n', 'a', 0x80, 0xff, 0x00}
	if err := st.Put(key, val); err != nil {
		t.Fatalf("Put binary: %v", err)
	}
	if err := st.Put([]byte("empty-val"), []byte{}); err != nil {
		t.Fatalf("Put empty value: %v", err)
	}
	if err := st.Put(nil, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty key: want ErrEmptyKey, got %v", err)
	}
	if err := st.Delete(nil); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty delete key: want ErrEmptyKey, got %v", err)
	}
	st.Close()

	st2 := mustOpen(t, dir, Options{SyncWrites: true})
	defer st2.Close()
	got, err := st2.Get(key)
	if err != nil || !bytes.Equal(got, val) {
		t.Fatalf("binary roundtrip failed: %v %x", err, got)
	}
	got, err = st2.Get([]byte("empty-val"))
	if err != nil || len(got) != 0 {
		t.Fatalf("empty value roundtrip: %v %x", err, got)
	}
}

func TestTornTailTruncation(t *testing.T) {
	for _, cut := range []int{1, 5, 13, 30} {
		dir := t.TempDir()
		st := mustOpen(t, dir, Options{SyncWrites: true})
		for i := 0; i < 3; i++ {
			if err := st.Put([]byte(fmt.Sprintf("k%d", i)), bytes.Repeat([]byte{byte('a' + i)}, 64)); err != nil {
				t.Fatal(err)
			}
		}
		st.Close()
		wal := filepath.Join(dir, "wal.log")
		fi, _ := os.Stat(wal)
		if err := os.Truncate(wal, fi.Size()-int64(cut)); err != nil {
			t.Fatal(err)
		}
		st2 := mustOpen(t, dir, Options{SyncWrites: true})
		for i := 0; i < 2; i++ {
			if _, err := st2.Get([]byte(fmt.Sprintf("k%d", i))); err != nil {
				t.Fatalf("cut=%d lost k%d: %v", cut, i, err)
			}
		}
		if _, err := st2.Get([]byte("k2")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("cut=%d torn k2 should be gone, got %v", cut, err)
		}
		// WAL must have been truncated to the last good frame boundary.
		// Each frame here is 12-byte header + (1+1+8+4+2+4+64) = 96 bytes.
		fi2, _ := os.Stat(wal)
		if fi2.Size() != fi.Size()-96 {
			t.Fatalf("wal not truncated to last good boundary: %d -> %d", fi.Size(), fi2.Size())
		}
		// New writes after recovery still work and persist.
		if err := st2.Put([]byte("after"), []byte("ok")); err != nil {
			t.Fatal(err)
		}
		st2.Close()
		st3 := mustOpen(t, dir, Options{})
		if v, err := st3.Get([]byte("after")); err != nil || string(v) != "ok" {
			t.Fatalf("post-recovery write lost: %v", err)
		}
		st3.Close()
	}
}

func TestTailGarbageIgnored(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})
	st.Put([]byte("a"), []byte("1"))
	st.Close()
	wal := filepath.Join(dir, "wal.log")
	f, _ := os.OpenFile(wal, os.O_APPEND|os.O_WRONLY, 0o644)
	f.Write([]byte{0xde, 0xad, 0xbe, 0xef, 0x00, 0x01, 0x02})
	f.Close()
	st2 := mustOpen(t, dir, Options{})
	defer st2.Close()
	if v, err := st2.Get([]byte("a")); err != nil || string(v) != "1" {
		t.Fatalf("tail garbage broke recovery: %v", err)
	}
}

func TestMidLogCorruptionDetected(t *testing.T) {
	for _, flip := range []int{0, headerSize + 3, headerSize + 10} {
		dir := t.TempDir()
		st := mustOpen(t, dir, Options{SyncWrites: true})
		for i := 0; i < 4; i++ {
			st.Put([]byte(fmt.Sprintf("k%d", i)), bytes.Repeat([]byte{'v'}, 32))
		}
		st.Close()
		wal := filepath.Join(dir, "wal.log")
		data, _ := os.ReadFile(wal)
		data[flip] ^= 0x40 // bit flip in first frame (header or payload)
		os.WriteFile(wal, data, 0o644)
		_, err := Open(dir, Options{})
		if !errors.Is(err, ErrCorruptedWAL) {
			t.Fatalf("flip at %d: want ErrCorruptedWAL, got %v", flip, err)
		}
	}
}

func TestBatchAtomicCrash(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})
	st.Put([]byte("base"), []byte("0"))
	ops := make([]BatchOp, 0, 6)
	for i := 0; i < 6; i++ {
		ops = append(ops, BatchOp{Type: OpPut, Key: []byte(fmt.Sprintf("b%d", i)), Value: bytes.Repeat([]byte{'x'}, 40)})
	}
	if err := st.Batch(ops); err != nil {
		t.Fatal(err)
	}
	st.Close()
	wal := filepath.Join(dir, "wal.log")
	fi, _ := os.Stat(wal)
	// Cut the batch frame in half.
	os.Truncate(wal, fi.Size()-120)
	st2 := mustOpen(t, dir, Options{})
	defer st2.Close()
	if _, err := st2.Get([]byte("base")); err != nil {
		t.Fatalf("base lost: %v", err)
	}
	for i := 0; i < 6; i++ {
		if _, err := st2.Get([]byte(fmt.Sprintf("b%d", i))); !errors.Is(err, ErrNotFound) {
			t.Fatalf("partial batch recovered b%d (err=%v), want whole batch dropped", i, err)
		}
	}
}

func TestBatchValidationAndOrdering(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})
	defer st.Close()
	err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("ok"), Value: []byte("1")},
		{Type: OpPut, Key: nil, Value: []byte("2")},
	})
	if !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("want ErrEmptyKey, got %v", err)
	}
	if _, err := st.Get([]byte("ok")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("rejected batch had side effects")
	}
	err = st.Batch([]BatchOp{{Type: OpPut, Key: []byte("x"), Value: []byte("1"), TTL: -time.Second}})
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("want ErrInvalidTTL, got %v", err)
	}
	if err := st.Batch(nil); err != nil {
		t.Fatalf("empty batch: %v", err)
	}
	// Last write wins within one batch; delete then put resurrects.
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k"), Value: []byte("old")},
		{Type: OpDelete, Key: []byte("k")},
		{Type: OpPut, Key: []byte("k"), Value: []byte("new")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := st.Get([]byte("k")); string(v) != "new" {
		t.Fatalf("batch ordering wrong: %q", v)
	}
}

func TestTTLAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	clock := newFakeClock()
	st := mustOpen(t, dir, Options{SyncWrites: true, Now: clock.Now})
	if err := st.PutWithTTL([]byte("t"), []byte("v"), 100*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("bad"), []byte("v"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("want ErrInvalidTTL, got %v", err)
	}
	clock.Advance(60 * time.Millisecond)
	st.Close()

	st2 := mustOpen(t, dir, Options{SyncWrites: true, Now: clock.Now})
	if _, err := st2.Get([]byte("t")); err != nil {
		t.Fatalf("TTL did not survive restart: %v", err)
	}
	clock.Advance(50 * time.Millisecond)
	if _, err := st2.Get([]byte("t")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired key visible: %v", err)
	}
	items, _ := st2.Scan(nil)
	for _, it := range items {
		if string(it.Key) == "t" {
			t.Fatalf("Scan returned expired key")
		}
	}
	// Put clears TTL.
	st2.PutWithTTL([]byte("p"), []byte("1"), time.Minute)
	st2.Put([]byte("p"), []byte("2"))
	clock.Advance(2 * time.Minute)
	if v, err := st2.Get([]byte("p")); err != nil || string(v) != "2" {
		t.Fatalf("Put should clear TTL: %v %q", err, v)
	}
	st2.Close()
}

func TestDefensiveCopies(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	defer st.Close()
	key := []byte("key")
	val := []byte("value")
	st.Put(key, val)
	key[0] = 'X'
	val[0] = 'X'
	got, _ := st.Get([]byte("key"))
	if string(got) != "value" {
		t.Fatalf("input aliasing polluted store: %q", got)
	}
	got[0] = 'Y'
	got2, _ := st.Get([]byte("key"))
	if string(got2) != "value" {
		t.Fatalf("Get result aliases internal state")
	}
	st.Batch([]BatchOp{{Type: OpPut, Key: key, Value: val}})
	items, _ := st.Scan(nil)
	for i := range items {
		items[i].Key[0] = 'Z'
		items[i].Value[0] = 'Z'
	}
	got3, _ := st.Get([]byte("key"))
	if string(got3) != "value" {
		t.Fatalf("Scan result aliases internal state")
	}
}

func TestScanOrderAndPrefix(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	defer st.Close()
	st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("b"), Value: []byte("2")},
		{Type: OpPut, Key: []byte("a"), Value: []byte("1")},
		{Type: OpPut, Key: []byte("c:2"), Value: []byte("4")},
		{Type: OpPut, Key: []byte("c:1"), Value: []byte("3")},
	})
	items, _ := st.Scan(nil)
	if len(items) != 4 || string(items[0].Key) != "a" || string(items[3].Key) != "c:2" {
		t.Fatalf("scan order wrong: %+v", items)
	}
	items, _ = st.Scan([]byte("c:"))
	if len(items) != 2 || string(items[0].Key) != "c:1" || string(items[1].Key) != "c:2" {
		t.Fatalf("prefix scan wrong: %+v", items)
	}
}

func TestDirLockAndCloseSemantics(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		t.Fatalf("want ErrDirLocked, got %v", err)
	}
	st.Close()
	st.Close() // idempotent
	st2 := mustOpen(t, dir, Options{})
	if err := st2.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	st2.Close()
	if err := st2.Put([]byte("a"), []byte("1")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after close: %v", err)
	}
	if _, err := st2.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after close: %v", err)
	}
	if err := st2.Delete([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Delete after close: %v", err)
	}
	if err := st2.Batch(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Batch after close: %v", err)
	}
	if _, err := st2.Scan(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Scan after close: %v", err)
	}
	if err := st2.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Compact after close: %v", err)
	}
	if err := st2.PutWithTTL([]byte("a"), []byte("1"), time.Second); !errors.Is(err, ErrClosed) {
		t.Fatalf("PutWithTTL after close: %v", err)
	}
}

func TestCompactShrinksAndPreservesState(t *testing.T) {
	dir := t.TempDir()
	clock := newFakeClock()
	st := mustOpen(t, dir, Options{SyncWrites: true, Now: clock.Now})
	for i := 0; i < 200; i++ {
		st.Put([]byte("hot"), bytes.Repeat([]byte{'x'}, 256))
	}
	st.Put([]byte("gone"), []byte("x"))
	st.Delete([]byte("gone"))
	st.PutWithTTL([]byte("exp"), []byte("x"), time.Minute)
	st.Put([]byte("keep"), []byte("final"))
	clock.Advance(2 * time.Minute)
	wal := filepath.Join(dir, "wal.log")
	before, _ := os.Stat(wal)
	if err := st.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	after, _ := os.Stat(wal)
	if after.Size() >= before.Size()/10 {
		t.Fatalf("compaction did not shrink: %d -> %d", before.Size(), after.Size())
	}
	st.Close()
	st2 := mustOpen(t, dir, Options{Now: clock.Now})
	defer st2.Close()
	if v, err := st2.Get([]byte("hot")); err != nil || len(v) != 256 {
		t.Fatalf("hot lost after compact: %v", err)
	}
	if v, err := st2.Get([]byte("keep")); err != nil || string(v) != "final" {
		t.Fatalf("keep lost: %v", err)
	}
	if _, err := st2.Get([]byte("gone")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tombstoned key resurrected")
	}
	if _, err := st2.Get([]byte("exp")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired key resurrected")
	}
}

func TestConcurrentCompactNoLostWrites(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: false})
	const writers = 8
	const perWriter = 150
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				k := []byte(fmt.Sprintf("w%d-k%03d", w, i))
				if err := st.Put(k, []byte("v")); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if i%10 == 0 {
					st.Batch([]BatchOp{{Type: OpPut, Key: []byte(fmt.Sprintf("w%d-b%03d", w, i)), Value: []byte("b")}})
				}
				if i%25 == 0 {
					st.Get(k)
					st.Scan([]byte(fmt.Sprintf("w%d-", w)))
				}
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			if err := st.Compact(); err != nil {
				t.Errorf("Compact: %v", err)
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	if err := st.Compact(); err != nil {
		t.Fatal(err)
	}
	st.Close()

	st2 := mustOpen(t, dir, Options{})
	defer st2.Close()
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			k := []byte(fmt.Sprintf("w%d-k%03d", w, i))
			if _, err := st2.Get(k); err != nil {
				t.Fatalf("lost write %s after concurrent compaction: %v", k, err)
			}
			if i%10 == 0 {
				bk := []byte(fmt.Sprintf("w%d-b%03d", w, i))
				if _, err := st2.Get(bk); err != nil {
					t.Fatalf("lost batch write %s: %v", bk, err)
				}
			}
		}
	}
}