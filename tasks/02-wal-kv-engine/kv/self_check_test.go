package kv

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSelfCheckBinarySafetyAndDefensiveCopy(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	key := []byte("bin\n\r\x00\xff\x80key")
	val := []byte{0x00, '\n', '\r', 0xff, 0xfe, 0x00}
	keyCopy := append([]byte(nil), key...)
	valCopy := append([]byte(nil), val...)

	if err := st.Put(key, val); err != nil {
		t.Fatal(err)
	}
	// Mutate caller buffers after Put.
	key[0] = 'X'
	val[0] = 0x7f

	got, err := st.Get(keyCopy)
	if err != nil || !bytes.Equal(got, valCopy) {
		t.Fatalf("binary roundtrip failed: %q %v", got, err)
	}
	got[0] = 0x11
	got2, _ := st.Get(keyCopy)
	if !bytes.Equal(got2, valCopy) {
		t.Fatalf("Get result aliases internal memory")
	}

	if err := st.Put([]byte("empty-val"), []byte{}); err != nil {
		t.Fatal(err)
	}
	if v, err := st.Get([]byte("empty-val")); err != nil || len(v) != 0 {
		t.Fatalf("empty value failed: %v %v", v, err)
	}

	if err := st.Put(nil, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Put empty key: got %v", err)
	}
	if err := st.Delete([]byte{}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Delete empty key: got %v", err)
	}
	if err := st.PutWithTTL([]byte("k"), []byte("v"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("PutWithTTL zero ttl: got %v", err)
	}
	if err := st.PutWithTTL([]byte("k"), []byte("v"), -time.Second); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("PutWithTTL negative ttl: got %v", err)
	}

	// Binary ordering + prefix scan
	keys := [][]byte{{0x00, 0x02}, {0x00, 0x01}, {0x00, 0xff}, {0xff}}
	for _, k := range keys {
		if err := st.Put(k, k); err != nil {
			t.Fatal(err)
		}
	}
	scanned, err := st.Scan([]byte{0x00})
	if err != nil || len(scanned) != 3 {
		t.Fatalf("binary scan failed: %v %v", scanned, err)
	}
	for i := 1; i < len(scanned); i++ {
		if bytes.Compare(scanned[i-1].Key, scanned[i].Key) >= 0 {
			t.Fatalf("scan not sorted: %+v", scanned)
		}
	}
	scanned[0].Value[0] = 99
	scanned[0].Key[0] = 99
	all, _ := st.Scan(nil)
	if len(all) < 6 {
		t.Fatalf("expected all keys from Scan(nil), got %d", len(all))
	}
}

func TestSelfCheckBatchAtomicityValidationAndTornTail(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("k1"), []byte("orig")); err != nil {
		t.Fatal(err)
	}

	// Invalid batch must have zero side effects and not grow WAL.
	walPath := filepath.Join(dir, "wal.log")
	beforeInfo, _ := os.Stat(walPath)
	if err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k1"), Value: []byte("mutated")},
		{Type: OpPut, Key: nil, Value: []byte("bad")},
	}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected ErrEmptyKey, got %v", err)
	}
	if err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k2"), Value: []byte("v2")},
		{Type: OpPut, Key: []byte("k3"), Value: []byte("v3"), TTL: -1},
	}); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("expected ErrInvalidTTL, got %v", err)
	}
	afterInfo, _ := os.Stat(walPath)
	if beforeInfo.Size() != afterInfo.Size() {
		t.Fatalf("invalid batch modified WAL size")
	}
	if v, _ := st.Get([]byte("k1")); string(v) != "orig" {
		t.Fatalf("invalid batch modified k1")
	}
	if _, err := st.Get([]byte("k2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("invalid batch leaked k2")
	}
	if err := st.Batch(nil); err != nil {
		t.Fatalf("empty batch failed: %v", err)
	}

	// Valid batch with same-key sequencing.
	if err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k1"), Value: []byte("v-a")},
		{Type: OpPut, Key: []byte("k1"), Value: []byte("v-b")},
		{Type: OpDelete, Key: []byte("k1")},
		{Type: OpPut, Key: []byte("k1"), Value: []byte("v-final")},
	}); err != nil {
		t.Fatal(err)
	}
	if v, _ := st.Get([]byte("k1")); string(v) != "v-final" {
		t.Fatalf("batch sequence result = %q", v)
	}
	st.Close()

	// Simulate torn write of a subsequent multi-op batch at the tail.
	f, _ := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o644)
	partial := append([]byte("KVW1"), make([]byte, 50)...) // partial batch header/body garbage
	_, _ = f.Write(partial)
	f.Close()

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open with torn tail failed: %v", err)
	}
	defer st2.Close()
	if v, _ := st2.Get([]byte("k1")); string(v) != "v-final" {
		t.Fatalf("prior committed data lost: %q", v)
	}
	if v, _ := st2.Get([]byte("k2")); v != nil {
		t.Fatalf("unexpected k2")
	}

	// Real torn batch frame: append batch, then truncate half of its frame.
	beforeWAL, _ := os.ReadFile(walPath)
	if err := st2.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("t1"), Value: []byte("a")},
		{Type: OpPut, Key: []byte("t2"), Value: []byte("b")},
	}); err != nil {
		t.Fatal(err)
	}
	st2.Close()
	afterWAL, _ := os.ReadFile(walPath)
	fullBatchLen := len(afterWAL) - len(beforeWAL)
	os.WriteFile(walPath, afterWAL[:len(beforeWAL)+fullBatchLen/2], 0o644)

	st3, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open with half batch failed: %v", err)
	}
	defer st3.Close()
	if _, err := st3.Get([]byte("t1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("torn batch partially applied (t1 found)")
	}
	if _, err := st3.Get([]byte("t2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("torn batch partially applied (t2 found)")
	}
}

func TestSelfCheckCorruptionAndTruncationMatrix(t *testing.T) {
	// Build a reference WAL with 5 records.
	buildWAL := func(t *testing.T) (string, []byte, []int) {
		dir := t.TempDir()
		st, err := Open(dir, Options{SyncWrites: true})
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 5; i++ {
			if err := st.Put([]byte(fmt.Sprintf("key-%d", i)), bytes.Repeat([]byte{byte('a' + i)}, 64)); err != nil {
				t.Fatal(err)
			}
		}
		st.Close()
		raw, err := os.ReadFile(filepath.Join(dir, "wal.log"))
		if err != nil {
			t.Fatal(err)
		}
		return dir, raw, nil
	}

	t.Run("tail truncations and garbage", func(t *testing.T) {
		dir, raw, _ := buildWAL(t)
		// Truncate 7 bytes (torn tail).
		os.WriteFile(filepath.Join(dir, "wal.log"), raw[:len(raw)-7], 0o644)
		st, err := Open(dir, Options{})
		if err != nil {
			t.Fatalf("tail truncation rejected: %v", err)
		}
		for i := 0; i < 4; i++ {
			if _, err := st.Get([]byte(fmt.Sprintf("key-%d", i))); err != nil {
				t.Fatalf("lost prior key %d: %v", i, err)
			}
		}
		if _, err := st.Get([]byte("key-4")); !errors.Is(err, ErrNotFound) {
			t.Fatalf("torn key-4 should be absent")
		}
		st.Close()

		// Reopen must have truncated file cleanly and allow new writes.
		st, err = Open(dir, Options{})
		if err != nil {
			t.Fatal(err)
		}
		st.Close()

		// Tail garbage with fake magic.
		withGarbage := append(append([]byte(nil), raw...), []byte("KVW1\xff\xff\xff\xffgarbage-trailer")...)
		os.WriteFile(filepath.Join(dir, "wal.log"), withGarbage, 0o644)
		st, err = Open(dir, Options{})
		if err != nil {
			t.Fatalf("tail garbage rejected: %v", err)
		}
		st.Close()

		// Last byte flipped (tail CRC failure).
		corruptTail := append([]byte(nil), raw...)
		corruptTail[len(corruptTail)-1] ^= 0x40
		os.WriteFile(filepath.Join(dir, "wal.log"), corruptTail, 0o644)
		st, err = Open(dir, Options{})
		if err != nil {
			t.Fatalf("tail CRC mismatch should be tolerated, got %v", err)
		}
		if _, err := st.Get([]byte("key-3")); err != nil {
			t.Fatalf("lost key-3 on tail CRC recovery")
		}
		st.Close()
	})

	t.Run("mid log corruption variants", func(t *testing.T) {
		for _, mutation := range []struct {
			name string
			rel  int // offset relative to start of 2nd frame (~ frame len 90)
			desc string
		}{
			{"payload bit flip", 20, "payload"},
			{"magic byte flip", 1, "magic"},
			{"length header byte flip", 5, "length"},
		} {
			dir, raw, _ := buildWAL(t)
			// Locate second frame start by finding second magic.
			first := bytes.Index(raw, []byte(walMagic))
			secondRel := bytes.Index(raw[first+4:], []byte(walMagic)) + first + 4
			pos := secondRel + mutation.rel
			raw[pos] ^= 0x55
			os.WriteFile(filepath.Join(dir, "wal.log"), raw, 0o644)
			st, err := Open(dir, Options{})
			if st != nil {
				st.Close()
			}
			if !errors.Is(err, ErrCorruptedWAL) {
				t.Fatalf("%s: expected ErrCorruptedWAL, got %v", mutation.name, err)
			}
		}

		// Corrupt header magic at offset 0 with multiple valid frames after.
		dir, raw, _ := buildWAL(t)
		raw[0] = 'X'
		os.WriteFile(filepath.Join(dir, "wal.log"), raw, 0o644)
		st, err := Open(dir, Options{})
		if st != nil {
			st.Close()
		}
		if !errors.Is(err, ErrCorruptedWAL) {
			t.Fatalf("header magic corruption: expected ErrCorruptedWAL, got %v", err)
		}
	})
}

func TestSelfCheckTTLPersistenceAndClock(t *testing.T) {
	dir := t.TempDir()
	var mu sync.Mutex
	now := time.Unix(1_700_000_000, 0)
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

	st, err := Open(dir, Options{Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("ttl-key"), []byte("v1"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("clear-me"), []byte("v1"), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("clear-me"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("batch-ttl"), Value: []byte("bv"), TTL: 20 * time.Second},
		{Type: OpPut, Key: []byte("batch-nottl"), Value: []byte("bn"), TTL: 0},
	}); err != nil {
		t.Fatal(err)
	}
	advance(4 * time.Second)
	st.Close()

	// Advance clock further while closed; reopen with same fake clock.
	advance(7 * time.Second) // elapsed total 11s since batch: ttl-key expired (10s), clear-me must live
	st2, err := Open(dir, Options{Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()

	if _, err := st2.Get([]byte("ttl-key")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired ttl-key survived restart: %v", err)
	}
	if v, err := st2.Get([]byte("clear-me")); err != nil || string(v) != "v2" {
		t.Fatalf("Put did not clear TTL: %q %v", v, err)
	}
	if v, err := st2.Get([]byte("batch-ttl")); err != nil || string(v) != "bv" {
		t.Fatalf("batch-ttl should still have 9s left: %v", err)
	}
	advance(10 * time.Second) // now 21s elapsed
	if _, err := st2.Get([]byte("batch-ttl")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("batch-ttl should be expired at boundary")
	}
	if _, err := st2.Get([]byte("batch-nottl")); err != nil {
		t.Fatalf("batch-nottl with TTL 0 must never expire")
	}
	items, _ := st2.Scan(nil)
	for _, kv := range items {
		if string(kv.Key) == "batch-ttl" || string(kv.Key) == "ttl-key" {
			t.Fatalf("Scan included expired key %q", kv.Key)
		}
	}
}

func TestSelfCheckOnlineCompactionConcurrent(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	// Create overwrite/delete history so compaction dramatically shrinks the WAL.
	for i := 0; i < 200; i++ {
		k := []byte(fmt.Sprintf("base-%03d", i))
		for v := 0; v < 5; v++ {
			st.Put(k, bytes.Repeat([]byte{byte('a' + v)}, 512))
		}
	}
	for i := 0; i < 100; i++ {
		st.Delete([]byte(fmt.Sprintf("base-%03d", i)))
	}
	beforeInfo, _ := os.Stat(filepath.Join(dir, "wal.log"))
	if err := st.Compact(); err != nil {
		t.Fatal(err)
	}
	afterInfo, _ := os.Stat(filepath.Join(dir, "wal.log"))
	if afterInfo.Size() >= beforeInfo.Size()/3 {
		t.Fatalf("compaction did not shrink WAL: before=%d after=%d", beforeInfo.Size(), afterInfo.Size())
	}

	// Concurrent writes + repeated compactions + reads.
	stop := make(chan struct{})
	var compactErrs atomic.Int32
	var wgCompact sync.WaitGroup
	for c := 0; c < 2; c++ {
		wgCompact.Add(1)
		go func(id int) {
			defer wgCompact.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if err := st.Compact(); err != nil {
						compactErrs.Add(1)
						return
					}
					time.Sleep(time.Millisecond)
				}
			}
		}(c)
	}

	const workers = 8
	const perWorker = 80
	var wg sync.WaitGroup
	expected := make(map[string]string)
	var expMu sync.Mutex
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				k := fmt.Sprintf("w%d-k%03d", id, i)
				v := fmt.Sprintf("val-%d-%d", id, i)
				if i%5 == 0 {
					if err := st.Delete([]byte(k)); err != nil {
						t.Errorf("Delete: %v", err)
						return
					}
					expMu.Lock()
					delete(expected, k)
					expMu.Unlock()
				} else if i%7 == 0 {
					if err := st.Batch([]BatchOp{
						{Type: OpPut, Key: []byte(k), Value: []byte(v + "-1")},
						{Type: OpPut, Key: []byte(k), Value: []byte(v)},
					}); err != nil {
						t.Errorf("Batch: %v", err)
						return
					}
					expMu.Lock()
					expected[k] = v
					expMu.Unlock()
				} else {
					if err := st.Put([]byte(k), []byte(v)); err != nil {
						t.Errorf("Put: %v", err)
						return
					}
					expMu.Lock()
					expected[k] = v
					expMu.Unlock()
				}
				if _, err := st.Scan([]byte("w")); err != nil {
					t.Errorf("Scan: %v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	wgCompact.Wait()
	if compactErrs.Load() != 0 {
		t.Fatalf("concurrent Compact returned %d errors", compactErrs.Load())
	}
	st.Close()

	// Reopen and verify every concurrent committed write survived every compaction.
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen after concurrent compaction failed: %v", err)
	}
	defer st2.Close()
	for k, want := range expected {
		got, err := st2.Get([]byte(k))
		if err != nil || string(got) != want {
			t.Fatalf("key %s after reopen = (%q, %v), want %q", k, got, err, want)
		}
	}
	for w := 0; w < workers; w++ {
		for i := 0; i < perWorker; i += 5 {
			k := fmt.Sprintf("w%d-k%03d", w, i)
			if _, ok := expected[k]; !ok {
				if _, err := st2.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
					t.Fatalf("deleted key %s resurrected: %v", k, err)
				}
			}
		}
	}
}

func TestSelfCheckDirLockAndCloseSemantics(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	// Same directory via non-clean path spelling.
	if st2, err := Open(dir+string(os.PathSeparator)+".", Options{}); !errors.Is(err, ErrDirLocked) {
		if st2 != nil {
			st2.Close()
		}
		t.Fatalf("expected ErrDirLocked, got %v", err)
	}

	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("second Close should be nil, got %v", err)
	}

	if err := st.Put([]byte("a"), []byte("b")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after Close: %v", err)
	}
	if err := st.PutWithTTL([]byte("a"), []byte("b"), time.Second); !errors.Is(err, ErrClosed) {
		t.Fatalf("PutWithTTL after Close: %v", err)
	}
	if _, err := st.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close: %v", err)
	}
	if err := st.Delete([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Delete after Close: %v", err)
	}
	if err := st.Batch(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Batch after Close: %v", err)
	}
	if _, err := st.Scan(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Scan after Close: %v", err)
	}
	if err := st.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Compact after Close: %v", err)
	}

	// Reopen after Close must work.
	st3, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open after Close failed: %v", err)
	}
	st3.Close()
}

func TestSelfCheckCrossProcessCrashAndLock(t *testing.T) {
	if os.Getenv("KV_SELF_HELPER") == "1" {
		dir := os.Getenv("KV_HELPER_DIR")
		st, err := Open(dir, Options{SyncWrites: true})
		if err != nil {
			fmt.Println("helper open failed:", err)
			os.Exit(1)
		}
		if err := st.Put([]byte("survive-crash"), []byte("persisted")); err != nil {
			fmt.Println("helper put failed:", err)
			os.Exit(1)
		}
		fmt.Println("READY")
		// Simulate a crashed process: never close cleanly, just sleep until killed.
		time.Sleep(60 * time.Second)
		os.Exit(0)
	}

	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSelfCheckCrossProcessCrashAndLock$")
	cmd.Env = append(os.Environ(), "KV_SELF_HELPER=1", "KV_HELPER_DIR="+dir)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(stdout)
	ready := false
	for scanner.Scan() {
		if strings.TrimSpace(scanner.Text()) == "READY" {
			ready = true
			break
		}
	}
	if !ready {
		_ = cmd.Process.Kill()
		t.Fatalf("helper did not become ready")
	}

	// While helper process is alive, a second process cannot open the directory.
	if other, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		if other != nil {
			other.Close()
		}
		t.Fatalf("expected ErrDirLocked from cross-process lock, got %v", err)
	}

	// Hard-kill helper (no Close, no Unlock) and verify lock auto-released and data recovered.
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()

	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open after process kill failed: %v", err)
	}
	defer st.Close()
	if v, err := st.Get([]byte("survive-crash")); err != nil || string(v) != "persisted" {
		t.Fatalf("synced data lost after hard kill: %q %v", v, err)
	}
}
