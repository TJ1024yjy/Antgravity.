package kv

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mustOpen(t *testing.T, dir string, opts Options) *Store {
	t.Helper()
	s, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open(%q): %v", dir, err)
	}
	return s
}

func TestHardeningBinarySafetyAndCopies(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir, Options{SyncWrites: true})
	defer s.Close()

	key := []byte{'k', '\n', '\r', 0x00, 0xff, 0xfe}
	value := []byte("line1\nline2\r\n\x00\xff\xfe\x80")
	if err := s.Put(key, value); err != nil {
		t.Fatal(err)
	}
	key[0] = 'X'
	value[0] = 'X'

	got, err := s.Get([]byte{'k', '\n', '\r', 0x00, 0xff, 0xfe})
	if err != nil || !bytes.Equal(got, []byte("line1\nline2\r\n\x00\xff\xfe\x80")) {
		t.Fatalf("aliasing or binary corruption: got %q, err %v", got, err)
	}
	got[0] = 'Z'
	again, err := s.Get([]byte{'k', '\n', '\r', 0x00, 0xff, 0xfe})
	if err != nil || again[0] != 'l' {
		t.Fatalf("Get returned internal slice: %q, %v", again, err)
	}
	if err := s.Put([]byte("empty"), []byte{}); err != nil {
		t.Fatal(err)
	}
	v, err := s.Get([]byte("empty"))
	if err != nil || len(v) != 0 {
		t.Fatalf("empty value: %q, %v", v, err)
	}
	if err := s.Put(nil, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Put([]byte("a"), []byte("b")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed, got %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close must be idempotent: %v", err)
	}
	s2 := mustOpen(t, dir, Options{})
	if err := s2.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHardeningTornTailAndMidLogCorruption(t *testing.T) {
	build := func(t *testing.T) (string, int64) {
		dir := t.TempDir()
		s := mustOpen(t, dir, Options{SyncWrites: true})
		for _, k := range []string{"a", "b", "c"} {
			if err := s.Put([]byte(k), []byte("value-"+k)); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(filepath.Join(dir, "wal.log"))
		if err != nil {
			t.Fatal(err)
		}
		return dir, info.Size()
	}

	// Truncate in the middle of the last frame (both header and payload cuts).
	for _, cut := range []int64{1, 6, 12, 20} {
		dir, size := build(t)
		wal := filepath.Join(dir, "wal.log")
		if err := os.Truncate(wal, size-cut); err != nil {
			t.Fatal(err)
		}
		s := mustOpen(t, dir, Options{})
		for _, k := range []string{"a", "b"} {
			v, err := s.Get([]byte(k))
			if err != nil || string(v) != "value-"+k {
				t.Fatalf("cut=%d lost %s: %q, %v", cut, k, v, err)
			}
		}
		if _, err := s.Get([]byte("c")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("cut=%d: torn record should be ignored, got %v", cut, err)
		}
		info, _ := os.Stat(wal)
		if info.Size() > size-cut {
			t.Fatalf("cut=%d: tail was not truncated", cut)
		}
		s.Close()
	}

	// Append garbage to the tail.
	dir, _ := build(t)
	wal := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(wal, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte("garbage\ntail-junk"))
	f.Close()
	s := mustOpen(t, dir, Options{})
	if v, err := s.Get([]byte("c")); err != nil || string(v) != "value-c" {
		t.Fatalf("tail garbage lost data: %q, %v", v, err)
	}
	s.Close()

	// Bit flip in a middle frame -> ErrCorruptedWAL.
	dir, _ = build(t)
	wal = filepath.Join(dir, "wal.log")
	data, _ := os.ReadFile(wal)
	data[20] ^= 0x01
	_ = os.WriteFile(wal, data, 0o644)
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("mid-log bit flip: expected ErrCorruptedWAL, got %v", err)
	}

	// Invalid magic on first frame followed by valid frames -> ErrCorruptedWAL.
	dir, _ = build(t)
	wal = filepath.Join(dir, "wal.log")
	data, _ = os.ReadFile(wal)
	data[0] = 0x00
	_ = os.WriteFile(wal, data, 0o644)
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("bad leading magic with subsequent frames: expected ErrCorruptedWAL, got %v", err)
	}
}

func TestHardeningAtomicBatchAndPersistentTTL(t *testing.T) {
	dir := t.TempDir()
	now := int64(1_700_000_000_000_000_000)
	var clock atomic.Int64
	clock.Store(now)
	s := mustOpen(t, dir, Options{
		SyncWrites: true,
		Now:        func() time.Time { return time.Unix(0, clock.Load()) },
	})

	// Invalid batch must not mutate state or WAL.
	infoBefore, _ := os.Stat(filepath.Join(dir, "wal.log"))
	err := s.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("x"), Value: []byte("1")},
		{Type: OpPut, Key: []byte{}, Value: []byte("2")},
	})
	if !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if _, err := s.Get([]byte("x")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("invalid batch had side effects: %v", err)
	}
	infoAfter, _ := os.Stat(filepath.Join(dir, "wal.log"))
	if infoAfter.Size() != infoBefore.Size() {
		t.Fatal("invalid batch wrote to WAL")
	}

	if err := s.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k1"), Value: []byte("v1")},
		{Type: OpPut, Key: []byte("k2"), Value: []byte("v2"), TTL: 100 * time.Millisecond},
		{Type: OpPut, Key: []byte("k1"), Value: []byte("final")},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete([]byte("gone")); err != nil {
		t.Fatal(err)
	}
	if err := s.PutWithTTL([]byte("ttl"), []byte("t"), 50*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if err := s.PutWithTTL([]byte("ttl"), []byte("t"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate elapsed time across restart; remaining TTL must persist.
	clock.Add(40 * time.Millisecond.Nanoseconds())
	s = mustOpen(t, dir, Options{
		SyncWrites: true,
		Now:        func() time.Time { return time.Unix(0, clock.Load()) },
	})
	defer s.Close()
	if v, err := s.Get([]byte("k1")); err != nil || string(v) != "final" {
		t.Fatalf("k1 = (%q, %v)", v, err)
	}
	if v, err := s.Get([]byte("ttl")); err != nil || string(v) != "t" {
		t.Fatalf("ttl too early = (%q, %v)", v, err)
	}
	if _, err := s.Get([]byte("gone")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("tombstone resurrected: %v", err)
	}
	clock.Add(100 * time.Millisecond.Nanoseconds())
	if _, err := s.Get([]byte("k2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("k2 should be expired: %v", err)
	}
	if _, err := s.Get([]byte("ttl")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ttl should be expired: %v", err)
	}
	if err := s.Put([]byte("k2"), []byte("permanent")); err != nil {
		t.Fatal(err)
	}
	clock.Add(time.Hour.Nanoseconds())
	if v, err := s.Get([]byte("k2")); err != nil || string(v) != "permanent" {
		t.Fatalf("Put should clear TTL: (%q, %v)", v, err)
	}
	items, err := s.Scan(nil)
	if err != nil || len(items) != 2 || string(items[0].Key) != "k1" || string(items[1].Key) != "k2" {
		t.Fatalf("Scan = (%+v, %v)", items, err)
	}
}

func TestHardeningAtomicBatchTornFrame(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir, Options{SyncWrites: true})
	if err := s.Put([]byte("before"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	wal := filepath.Join(dir, "wal.log")
	info, _ := os.Stat(wal)
	baseSize := info.Size()
	if err := s.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("a"), Value: []byte("1")},
		{Type: OpPut, Key: []byte("b"), Value: []byte("2")},
	}); err != nil {
		t.Fatal(err)
	}
	s.Close()
	data, _ := os.ReadFile(wal)
	batchSize := int64(len(data)) - baseSize
	// Truncate half of the batch frame.
	if err := os.Truncate(wal, baseSize+batchSize/2); err != nil {
		t.Fatal(err)
	}
	s = mustOpen(t, dir, Options{})
	defer s.Close()
	if v, err := s.Get([]byte("before")); err != nil || string(v) != "1" {
		t.Fatalf("prior data lost: %q, %v", v, err)
	}
	for _, k := range []string{"a", "b"} {
		if _, err := s.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("partial batch applied for %s: %v", k, err)
		}
	}
}

func TestHardeningCompactShrinksWAL(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir, Options{SyncWrites: true})
	defer s.Close()
	payload := bytes.Repeat([]byte("x"), 128)
	for round := 0; round < 10; round++ {
		for i := 0; i < 100; i++ {
			if err := s.Put([]byte("old:"+string(rune('a'+i%26))), payload); err != nil {
				t.Fatal(err)
			}
		}
	}
	wal := filepath.Join(dir, "wal.log")
	before, _ := os.Stat(wal)
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(wal)
	if after.Size() >= before.Size()/2 {
		t.Fatalf("Compact did not shrink WAL sufficiently: %d -> %d", before.Size(), after.Size())
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := mustOpen(t, dir, Options{})
	defer s2.Close()
	items, err := s2.Scan(nil)
	if err != nil || len(items) != 26 {
		t.Fatalf("after compact reopen: %d items, err %v", len(items), err)
	}
}

func TestHardeningOnlineCompactWithConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir, Options{SyncWrites: true})

	var wg sync.WaitGroup
	var errCount atomic.Int64
	stop := make(chan struct{})
	// Concurrent readers must never see a half-applied batch.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				items, err := s.Scan([]byte("live:"))
				if err != nil {
					errCount.Add(1)
					continue
				}
				for _, kv := range items {
					if string(kv.Value) != "value" {
						errCount.Add(1)
					}
				}
			}
		}
	}()

	const writers = 8
	const perWriter = 60
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				key := []byte("live:w" + string(rune('0'+id)) + ":" + string(rune('a'+i%26)))
				var err error
				if i%3 == 0 {
					err = s.Batch([]BatchOp{
						{Type: OpPut, Key: key, Value: []byte("value")},
						{Type: OpPut, Key: []byte("tmp:" + string(key)), Value: []byte("value")},
					})
				} else {
					err = s.Put(key, []byte("value"))
				}
				if err != nil {
					errCount.Add(1)
				}
			}
		}(w)
	}
	if err := s.Compact(); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	close(stop)
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("concurrent errors: %d", errCount.Load())
	}
	items, err := s.Scan([]byte("live:"))
	if err != nil {
		t.Fatal(err)
	}
	expected := writers * 26
	if len(items) != expected {
		t.Fatalf("lost writes during Compact: got %d, want %d", len(items), expected)
	}
	if err := s.Compact(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	// Every compacted write must survive reopen.
	s2 := mustOpen(t, dir, Options{})
	defer s2.Close()
	items, err = s2.Scan([]byte("live:"))
	if err != nil || len(items) != expected {
		t.Fatalf("after reopen: got %d items, err %v", len(items), err)
	}
}

func TestHardeningDirLock(t *testing.T) {
	dir := t.TempDir()
	s1 := mustOpen(t, dir, Options{})
	defer s1.Close()
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		t.Fatalf("expected ErrDirLocked, got %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatal(err)
	}
	s2 := mustOpen(t, dir, Options{})
	defer s2.Close()
}
