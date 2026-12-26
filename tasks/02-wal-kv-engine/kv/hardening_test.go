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

func TestHardeningBinarySafeCopiesAndScan(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	key := []byte{0x00, '\n', '\r', 'k', 0xff}
	value := []byte{'v', 0x00, '\n', '"', 0xff}
	if err := st.Put(key, value); err != nil {
		t.Fatal(err)
	}

	key[0] = 'X'
	value[0] = 'X'

	got, err := st.Get([]byte{0x00, '\n', '\r', 'k', 0xff})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, []byte{'v', 0x00, '\n', '"', 0xff}) {
		t.Fatalf("binary value mismatch: %v", got)
	}
	got[0] = 'Y'
	gotAgain, err := st.Get([]byte{0x00, '\n', '\r', 'k', 0xff})
	if err != nil || gotAgain[0] != 'v' {
		t.Fatalf("returned value aliases internal storage: %v %v", gotAgain, err)
	}

	if err := st.Put([]byte("user:2"), []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("user:1"), []byte("a")); err != nil {
		t.Fatal(err)
	}
	items, err := st.Scan([]byte("user:"))
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 2 || string(items[0].Key) != "user:1" || string(items[1].Key) != "user:2" {
		t.Fatalf("unexpected ordered scan: %+v", items)
	}
}

func TestHardeningTTLAbsoluteDeadlineAndOverwrite(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(1_000, 0)
	opts := Options{Now: func() time.Time { return now }}

	st, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("ttl"), []byte("v"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("bad"), []byte("v"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}

	now = now.Add(11 * time.Second)
	if _, err := st.Get([]byte("ttl")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected expired key missing, got %v", err)
	}
	if items, err := st.Scan(nil); err != nil || len(items) != 0 {
		t.Fatalf("expired key leaked into scan: %+v, %v", items, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if _, err := reopened.Get([]byte("ttl")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expiration did not persist: %v", err)
	}

	if err := reopened.PutWithTTL([]byte("permanent"), []byte("v"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err := reopened.Put([]byte("permanent"), []byte("keep")); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	got, err := reopened.Get([]byte("permanent"))
	if err != nil || string(got) != "keep" {
		t.Fatalf("Put did not clear TTL: %q, %v", got, err)
	}
}

func TestHardeningBatchAtomicOrderAndValidation(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	if err := st.Put([]byte("keep"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("a"), Value: []byte("1")},
		{Type: OpPut, Key: []byte("a"), Value: []byte("2"), TTL: time.Hour},
		{Type: OpDelete, Key: []byte("keep")},
		{Type: OpPut, Key: []byte("b"), Value: []byte("3")},
	})
	if err != nil {
		t.Fatal(err)
	}

	if got, _ := st.Get([]byte("a")); string(got) != "2" {
		t.Fatalf("same-key batch overwrite failed: %q", got)
	}
	if _, err := st.Get([]byte("keep")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("batch delete failed: %v", err)
	}
	if _, err := st.Get([]byte("b")); err != nil {
		t.Fatalf("batch put failed: %v", err)
	}

	before, err := os.ReadFile(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("bad"), Value: []byte("x"), TTL: -time.Second},
	})
	if !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected invalid TTL, got %v", err)
	}
	after, err := os.ReadFile(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(before, after) {
		t.Fatal("invalid batch wrote to WAL before validation")
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, _ := reopened.Get([]byte("a")); string(got) != "2" {
		t.Fatalf("batch did not persist: %q", got)
	}
}

func TestHardeningTailGarbageAndTruncatedWrite(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("safe"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	valid, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	garbage := append(cloneBytes(valid), []byte("partial-crash-bytes")...)
	if err := os.WriteFile(walPath, garbage, 0o644); err != nil {
		t.Fatal(err)
	}

	recovered, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("tail garbage should be truncated, got %v", err)
	}
	if got, err := recovered.Get([]byte("safe")); err != nil || string(got) != "value" {
		t.Fatalf("recovered value mismatch: %q, %v", got, err)
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}

	// 只有一条记录时截掉末尾若干字节，应安全忽略半写记录。
	truncated := valid[:len(valid)-3]
	if err := os.WriteFile(walPath, truncated, 0o644); err != nil {
		t.Fatal(err)
	}
	torn, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("torn final frame should not fail Open: %v", err)
	}
	defer torn.Close()
	if _, err := torn.Get([]byte("safe")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("truncated final write should be absent, got %v", err)
	}
}

func TestHardeningMidLogCorruptionReturnsError(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")

	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if err := st.Put([]byte(fmt.Sprintf("key-%02d", i)), []byte("value")); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	corruptOffset := len(raw) / 2
	raw[corruptOffset] ^= 0xff
	if err := os.WriteFile(walPath, raw, 0o644); err != nil {
		t.Fatal(err)
	}

	_, err = Open(dir, Options{})
	if !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("expected ErrCorruptedWAL for mid-log damage, got %v", err)
	}
}

func TestHardeningCompactRemovesHistoryAndPersists(t *testing.T) {
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 20; i++ {
		if err := st.Put([]byte("hot"), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Put([]byte("deleted-secret-key"), []byte("deleted-secret-value")); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete([]byte("deleted-secret-key")); err != nil {
		t.Fatal(err)
	}

	before, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Compact(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before.Size() {
		t.Fatalf("compact did not shrink WAL: before=%d after=%d", before.Size(), after.Size())
	}
	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("deleted-secret-value")) ||
		bytes.Contains(raw, []byte("deleted-secret-key")) {
		t.Fatal("compacted WAL still contains deleted key/value history")
	}
	if got, err := st.Get([]byte("hot")); err != nil || string(got) != "v19" {
		t.Fatalf("hot key mismatch after compact: %q, %v", got, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, err := reopened.Get([]byte("hot")); err != nil || string(got) != "v19" {
		t.Fatalf("hot key mismatch after reopen: %q, %v", got, err)
	}
}

func TestHardeningConcurrentCompactAndWrites(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}

	const writers = 8
	const perWriter = 40
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(writer int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				key := []byte(fmt.Sprintf("w-%d-k-%d", writer, i))
				value := []byte(fmt.Sprintf("v-%d-%d", writer, i))
				if err := st.Put(key, value); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if i%5 == 0 {
					if _, err := st.Scan([]byte("w-")); err != nil {
						t.Errorf("Scan: %v", err)
						return
					}
				}
			}
		}(w)
	}

	for i := 0; i < 20; i++ {
		if err := st.Compact(); err != nil {
			t.Fatalf("Compact: %v", err)
		}
	}
	wg.Wait()

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()

	items, err := reopened.Scan([]byte("w-"))
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != writers*perWriter {
		t.Fatalf("expected %d live keys, got %d", writers*perWriter, len(items))
	}
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			key := []byte(fmt.Sprintf("w-%d-k-%d", w, i))
			want := []byte(fmt.Sprintf("v-%d-%d", w, i))
			got, err := reopened.Get(key)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("missing/corrupt %s: %q %v", key, got, err)
			}
		}
	}
}

func TestHardeningDirectoryLockAndCloseSemantics(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}

	second, err := Open(dir, Options{})
	if !errors.Is(err, ErrDirLocked) {
		t.Fatalf("expected ErrDirLocked, got %v / %v", err, second)
	}
	if second != nil {
		_ = second.Close()
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("second Close must be nil: %v", err)
	}
	if err := st.Put([]byte("k"), []byte("v")); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}

	reopened, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("directory should be reusable after Close: %v", err)
	}
	defer reopened.Close()
}
