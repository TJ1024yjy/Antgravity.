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

func mustOpen(t *testing.T, dir string, opts Options) *Store {
	t.Helper()
	st, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("Open(%s) failed: %v", dir, err)
	}
	return st
}

// fakeClock: a mutable now-source for deterministic TTL testing.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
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

// ---------- binary safety & persistence ----------

func TestBinarySafeKeysAndValues(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})

	cases := map[string][]byte{
		"with\nnewline":           []byte("line1\nline2\r\nline3"),
		"with\x00nul":             {0x00, 0x01, 0xFF, 0xFE, 0x0A, 0x0D},
		"\xFF\xFE binary key":     []byte("non-utf8 value \x80\x81\x82"),
		"empty":                   {},
		"big":                     bytes.Repeat([]byte{0xAB, 0x00, 0x7C}, 5000),
	}
	for k, v := range cases {
		if err := st.Put([]byte(k), v); err != nil {
			t.Fatalf("Put(%q) failed: %v", k, err)
		}
		got, err := st.Get([]byte(k))
		if err != nil {
			t.Fatalf("Get(%q) failed: %v", k, err)
		}
		if !bytes.Equal(got, v) {
			t.Fatalf("Get(%q) = %x, want %x", k, got, v)
		}
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	st2 := mustOpen(t, dir, Options{SyncWrites: true})
	defer st2.Close()
	for k, v := range cases {
		got, err := st2.Get([]byte(k))
		if err != nil {
			t.Fatalf("reopen Get(%q) failed: %v", k, err)
		}
		if !bytes.Equal(got, v) {
			t.Fatalf("reopen Get(%q) = %x, want %x", k, got, v)
		}
	}
}

func TestEmptyKeyRejected(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	defer st.Close()
	if err := st.Put(nil, []byte("v")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Put empty key: %v, want ErrEmptyKey", err)
	}
	if err := st.Delete([]byte{}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Delete empty key: %v", err)
	}
	if err := st.Batch([]BatchOp{{Type: OpPut, Key: []byte("ok"), Value: []byte("v")},
		{Type: OpPut, Key: nil, Value: []byte("v")}}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("Batch with empty key: %v", err)
	}
	if _, err := st.Get([]byte("ok")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("batch validation must have no side effects, got %v", err)
	}
}

func TestDeleteTombstoneSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	if err := st.Put([]byte("k"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := st.Delete([]byte("k")); err != nil {
		t.Fatal(err)
	}
	st.Close()

	st2 := mustOpen(t, dir, Options{})
	defer st2.Close()
	if _, err := st2.Get([]byte("k")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted key resurrected after reopen: %v", err)
	}
}

// ---------- crash recovery ----------

func walPath(dir string) string { return filepath.Join(dir, "wal.log") }

func TestTailTornWriteRecovered(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})
	if err := st.Put([]byte("good1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("good2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate a torn write: append half of a valid frame.
	full := encodeFrame([]walEntry{{typ: opPut, key: []byte("torn"), value: []byte("partial")}})
	f, _ := os.OpenFile(walPath(dir), os.O_WRONLY|os.O_APPEND, 0o644)
	f.Write(full[:len(full)/2])
	f.Close()

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open with tail torn write must not fail: %v", err)
	}
	defer st2.Close()
	if v, err := st2.Get([]byte("good1")); err != nil || string(v) != "v1" {
		t.Fatalf("good1 lost after recovery: %v", err)
	}
	if v, err := st2.Get([]byte("good2")); err != nil || string(v) != "v2" {
		t.Fatalf("good2 lost after recovery: %v", err)
	}
	if _, err := st2.Get([]byte("torn")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("torn record must not be applied: %v", err)
	}
	// wal.log must be truncated to the last valid frame
	fi, _ := os.Stat(walPath(dir))
	valid := len(encodeFrame([]walEntry{{typ: opPut, key: []byte("good1"), value: []byte("v1")}})) +
		len(encodeFrame([]walEntry{{typ: opPut, key: []byte("good2"), value: []byte("v2")}}))
	if fi.Size() != int64(valid) {
		t.Fatalf("wal.log size = %d, want %d (truncated to last valid frame)", fi.Size(), valid)
	}
	// store remains writable after truncation
	if err := st2.Put([]byte("after"), []byte("ok")); err != nil {
		t.Fatalf("Put after recovery: %v", err)
	}
	if err := st2.Close(); err != nil {
		t.Fatalf("Close after recovery: %v", err)
	}
	st3 := mustOpen(t, dir, Options{})
	defer st3.Close()
	if v, _ := st3.Get([]byte("after")); string(v) != "ok" {
		t.Fatal("write after recovery lost")
	}
}

func TestTailGarbageInjected(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	st.Put([]byte("k1"), []byte("v1"))
	st.Close()

	f, _ := os.OpenFile(walPath(dir), os.O_WRONLY|os.O_APPEND, 0o644)
	f.Write([]byte{0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01, 0x02, 0x03, 0xFF, 0xAA, 0xBB})
	f.Close()

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open with tail garbage must not fail: %v", err)
	}
	defer st2.Close()
	if v, err := st2.Get([]byte("k1")); err != nil || string(v) != "v1" {
		t.Fatalf("k1 lost: %v", err)
	}
}

func TestMidLogCorruptionRejected(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	for i := 0; i < 5; i++ {
		if err := st.Put([]byte(fmt.Sprintf("k%d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	st.Close()

	raw, _ := os.ReadFile(walPath(dir))
	// flip a byte in the middle of the second frame
	f1 := len(encodeFrame([]walEntry{{typ: opPut, key: []byte("k0"), value: []byte("v0")}}))
	corrupt := append([]byte{}, raw...)
	corrupt[f1+10] ^= 0xFF
	os.WriteFile(walPath(dir), corrupt, 0o644)

	if _, err := Open(dir, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("mid-log corruption must return ErrCorruptedWAL, got %v", err)
	}

	// also: garbage injected between valid frames
	garbage := append([]byte{}, raw[:f1]...)
	garbage = append(garbage, []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}...)
	garbage = append(garbage, raw[f1:]...)
	os.WriteFile(walPath(dir), garbage, 0o644)
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("mid-log garbage must return ErrCorruptedWAL, got %v", err)
	}
}

func TestTailBitFlipTruncated(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	st.Put([]byte("a"), []byte("1"))
	st.Put([]byte("b"), []byte("2"))
	st.Close()

	raw, _ := os.ReadFile(walPath(dir))
	f1 := len(encodeFrame([]walEntry{{typ: opPut, key: []byte("a"), value: []byte("1")}}))
	corrupt := append([]byte{}, raw...)
	corrupt[f1+2] ^= 0x01 // flip a byte inside the LAST frame
	os.WriteFile(walPath(dir), corrupt, 0o644)

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open with tail bit flip must not fail: %v", err)
	}
	defer st2.Close()
	if v, err := st2.Get([]byte("a")); err != nil || string(v) != "1" {
		t.Fatalf("a lost: %v", err)
	}
	if _, err := st2.Get([]byte("b")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("corrupted last frame must be dropped: %v", err)
	}
}

func TestBatchAtomicUnderTornWrite(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})
	if err := st.Put([]byte("pre"), []byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	batch := encodeFrame([]walEntry{
		{typ: opPut, key: []byte("b1"), value: []byte("1")},
		{typ: opPut, key: []byte("b2"), value: []byte("2")},
		{typ: opPut, key: []byte("b3"), value: []byte("3")},
	})
	f, _ := os.OpenFile(walPath(dir), os.O_WRONLY|os.O_APPEND, 0o644)
	f.Write(batch[:len(batch)/3]) // crash mid-batch
	f.Close()

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer st2.Close()
	for _, k := range []string{"b1", "b2", "b3"} {
		if _, err := st2.Get([]byte(k)); !errors.Is(err, ErrNotFound) {
			t.Fatalf("half batch must not be applied: %s -> %v", k, err)
		}
	}
	if v, err := st2.Get([]byte("pre")); err != nil || string(v) != "x" {
		t.Fatalf("pre lost: %v", err)
	}
}

// ---------- batch semantics ----------

func TestBatchAtomicVisibilityAndOrder(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	defer st.Close()
	if err := st.Put([]byte("k"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k"), Value: []byte("new1")},
		{Type: OpDelete, Key: []byte("k")},
		{Type: OpPut, Key: []byte("k"), Value: []byte("new2")},
	})
	if err != nil {
		t.Fatal(err)
	}
	v, gerr := st.Get([]byte("k"))
	if gerr != nil || string(v) != "new2" {
		t.Fatalf("in-batch overwrite order violated: %q %v", v, gerr)
	}
	if err := st.Batch([]BatchOp{}); err != nil {
		t.Fatalf("empty batch must be nil: %v", err)
	}
	if err := st.Batch(nil); err != nil {
		t.Fatalf("nil batch must be nil: %v", err)
	}
	if err := st.Batch([]BatchOp{{Type: OpPut, Key: []byte("x"), Value: []byte("y"), TTL: -time.Second}}); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("negative TTL batch: %v", err)
	}
	if _, err := st.Get([]byte("x")); !errors.Is(err, ErrNotFound) {
		t.Fatal("invalid batch must have no side effects")
	}
}

func TestBatchSurvivesReopenAtomically(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})
	err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("a"), Value: []byte("1")},
		{Type: OpPut, Key: []byte("b"), Value: []byte("2")},
		{Type: OpDelete, Key: []byte("a")},
	})
	if err != nil {
		t.Fatal(err)
	}
	st.Close()
	st2 := mustOpen(t, dir, Options{})
	defer st2.Close()
	if _, err := st2.Get([]byte("a")); !errors.Is(err, ErrNotFound) {
		t.Fatal("a should be deleted")
	}
	if v, _ := st2.Get([]byte("b")); string(v) != "2" {
		t.Fatal("b lost")
	}
}

// ---------- TTL ----------

func TestTTLBasicAndInvalid(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	defer st.Close()
	if err := st.PutWithTTL([]byte("k"), []byte("v"), -time.Second); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("negative ttl: %v", err)
	}
	if err := st.PutWithTTL([]byte("k"), []byte("v"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("zero ttl: %v", err)
	}
	if _, err := st.Get([]byte("k")); !errors.Is(err, ErrNotFound) {
		t.Fatal("invalid ttl must not write")
	}
	if err := st.PutWithTTL([]byte("k"), []byte("v"), 60*time.Second); err != nil {
		t.Fatal(err)
	}
	if v, err := st.Get([]byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("live ttl key: %v", err)
	}
	items, _ := st.Scan(nil)
	if len(items) != 1 {
		t.Fatalf("scan should include unexpired key")
	}
}

func TestTTLExpiryWithFakeClock(t *testing.T) {
	dir := t.TempDir()
	clk := &fakeClock{now: time.Unix(1_000_000, 0)}
	st := mustOpen(t, dir, Options{Now: clk.Now})
	defer st.Close()
	if err := st.PutWithTTL([]byte("k"), []byte("v"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	clk.Advance(9 * time.Second)
	if _, err := st.Get([]byte("k")); err != nil {
		t.Fatalf("should still be alive: %v", err)
	}
	clk.Advance(2 * time.Second)
	if _, err := st.Get([]byte("k")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expired key must be ErrNotFound: %v", err)
	}
	items, _ := st.Scan(nil)
	if len(items) != 0 {
		t.Fatal("expired key must not appear in Scan")
	}
	// overwrite with no TTL clears expiration
	if err := st.Put([]byte("k"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	clk.Advance(100 * time.Second)
	if v, err := st.Get([]byte("k")); err != nil || string(v) != "v2" {
		t.Fatalf("Put must clear TTL: %v", err)
	}
}

func TestTTLPersistsAcrossRestart(t *testing.T) {
	dir := t.TempDir()
	clk := &fakeClock{now: time.Unix(2_000_000, 0)}
	st := mustOpen(t, dir, Options{Now: clk.Now})
	if err := st.PutWithTTL([]byte("k"), []byte("v"), 100*time.Second); err != nil {
		t.Fatal(err)
	}
	st.Close()

	// reopen: 50s pass; remaining lifetime ~50s
	clk.Advance(50 * time.Second)
	st2 := mustOpen(t, dir, Options{Now: clk.Now})
	if _, err := st2.Get([]byte("k")); err != nil {
		t.Fatalf("key must survive restart with remaining TTL: %v", err)
	}
	// 60 more seconds -> definitely expired (110 > 100)
	clk.Advance(60 * time.Second)
	if _, err := st2.Get([]byte("k")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("key must expire after restart once past deadline: %v", err)
	}
	st2.Close()

	// reopening a log whose only entry expired at recovery time
	st3 := mustOpen(t, dir, Options{Now: clk.Now})
	defer st3.Close()
	items, _ := st3.Scan(nil)
	if len(items) != 0 {
		t.Fatal("expired-at-recovery entry must be dropped")
	}
}

// ---------- compaction ----------

func TestCompactShrinksAndKeepsState(t *testing.T) {
	dir := t.TempDir()
	clk := &fakeClock{now: time.Unix(3_000_000, 0)}
	st := mustOpen(t, dir, Options{Now: clk.Now})
	for i := 0; i < 100; i++ {
		if err := st.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 50; i++ {
		if err := st.Delete([]byte(fmt.Sprintf("k%03d", i))); err != nil {
			t.Fatal(err)
		}
	}
	// overwrite some keys to create stale versions
	for i := 50; i < 75; i++ {
		if err := st.Put([]byte(fmt.Sprintf("k%03d", i)), []byte("overwritten")); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.PutWithTTL([]byte("k075"), []byte("temp"), time.Second); err != nil {
		t.Fatal(err)
	}
	clk.Advance(2 * time.Second) // k075 now expired

	walSize := func() int64 {
		fi, _ := os.Stat(walPath(dir))
		return fi.Size()
	}
	before := walSize()
	if err := st.Compact(); err != nil {
		t.Fatalf("Compact: %v", err)
	}
	after := walSize()
	if after >= before {
		t.Fatalf("compact must shrink wal.log: before=%d after=%d", before, after)
	}
	// state intact
	if v, err := st.Get([]byte("k050")); err != nil || string(v) != "overwritten" {
		t.Fatalf("state lost after compact: %v", err)
	}
	if _, err := st.Get([]byte("k010")); !errors.Is(err, ErrNotFound) {
		t.Fatal("deleted key resurrected by compact")
	}
	if _, err := st.Get([]byte("k075")); !errors.Is(err, ErrNotFound) {
		t.Fatal("expired key must be dropped by compact")
	}
	st.Close()
	st2 := mustOpen(t, dir, Options{Now: clk.Now})
	defer st2.Close()
	if v, err := st2.Get([]byte("k099")); err != nil || string(v) != "v99" {
		t.Fatalf("post-compact reopen lost data: %v", err)
	}
	if _, err := st2.Get([]byte("k075")); !errors.Is(err, ErrNotFound) {
		t.Fatal("expired key must stay dead after reopen")
	}
}

func TestConcurrentCompactWithWritesNoLostUpdates(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{SyncWrites: true})

	const writers = 8
	const perWriter = 200
	var wg sync.WaitGroup
	stop := make(chan struct{})
	var compactCount atomic.Int32

	// compactor goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := st.Compact(); err != nil {
				t.Errorf("Compact: %v", err)
				return
			}
			compactCount.Add(1)
			time.Sleep(time.Millisecond)
		}
	}()

	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				k := []byte(fmt.Sprintf("w%d-k%04d", w, i))
				v := []byte(fmt.Sprintf("w%d-v%04d", w, i))
				if err := st.Put(k, v); err != nil {
					t.Errorf("Put: %v", err)
					return
				}
				if i%50 == 0 {
					_ = st.Delete([]byte(fmt.Sprintf("w%d-k%04d", w, i-1)))
				}
			}
		}(w)
	}

	// readers hammering concurrently
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			if _, err := st.Scan([]byte("w")); err != nil {
				t.Errorf("Scan: %v", err)
				return
			}
		}
	}()

	// wait for writers via inner waitgroup
	// (reuse main wg: compact+readers stop below)
	doneWriting := make(chan struct{})
	go func() {
		// wait until all writer goroutines finished: crude polling via scan of map size is racy;
		// instead we rely on WaitGroup below.
		close(doneWriting)
	}()
	<-doneWriting

	// Stop compactor and readers, wait everything
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(stop)
	}()
	wg.Wait()

	if compactCount.Load() == 0 {
		t.Fatal("compactor never ran")
	}

	// verify all final writes survive
	st.Close()
	st2 := mustOpen(t, dir, Options{})
	defer st2.Close()
	for w := 0; w < writers; w++ {
		for i := 0; i < perWriter; i++ {
			// deleted ones: wX-k(i-1) deleted when i%50==0 — those keys were written before deletion, but re-check only final expected state:
			k := fmt.Sprintf("w%d-k%04d", w, i)
			v, err := st2.Get([]byte(k))
			deleted := false
			for j := 0; j < perWriter; j++ {
				if j%50 == 0 && j-1 == i {
					deleted = true
				}
			}
			if deleted {
				if !errors.Is(err, ErrNotFound) {
					t.Fatalf("%s should be deleted, got %q", k, v)
				}
				continue
			}
			if err != nil {
				t.Fatalf("lost update after concurrent compaction: %s: %v", k, err)
			}
			if string(v) != fmt.Sprintf("w%d-v%04d", w, i) {
				t.Fatalf("corrupted value for %s: %q", k, v)
			}
		}
	}
}

// ---------- directory lock & lifecycle ----------

func TestDoubleOpenRejectedAndReopenAfterClose(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		t.Fatalf("double open must return ErrDirLocked, got %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen after close failed: %v", err)
	}
	st2.Close()
}

func TestCloseIdempotentAndClosedSemantics(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("second Close must be nil, got %v", err)
	}
	if err := st.Put([]byte("k"), []byte("v")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after close: %v", err)
	}
	if err := st.Delete([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Delete after close: %v", err)
	}
	if err := st.Batch(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Batch after close: %v", err)
	}
	if err := st.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Compact after close: %v", err)
	}
	if _, err := st.Get([]byte("k")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after close: %v", err)
	}
	if _, err := st.Scan(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Scan after close: %v", err)
	}
	if err := st.PutWithTTL([]byte("k"), []byte("v"), time.Second); !errors.Is(err, ErrClosed) {
		t.Fatalf("PutWithTTL after close: %v", err)
	}
}

// ---------- defensive copying ----------

func TestDefensiveCopies(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	defer st.Close()

	key := []byte("key")
	val := []byte("value-original")
	if err := st.Put(key, val); err != nil {
		t.Fatal(err)
	}
	// mutate inputs after Put
	key[0] = 'X'
	val[0] = 'Z'

	got, err := st.Get([]byte("key"))
	if err != nil || string(got) != "value-original" {
		t.Fatalf("input mutation leaked into store: %q %v", got, err)
	}
	// mutate returned value
	got[0] = 'Q'
	got2, _ := st.Get([]byte("key"))
	if string(got2) != "value-original" {
		t.Fatalf("returned slice mutation polluted store: %q", got2)
	}

	// Batch copies
	bk := []byte("batch-key")
	bv := []byte("batch-val")
	if err := st.Batch([]BatchOp{{Type: OpPut, Key: bk, Value: bv}}); err != nil {
		t.Fatal(err)
	}
	bk[0] = 'Q'
	bv[0] = 'Q'
	if v, err := st.Get([]byte("batch-key")); err != nil || string(v) != "batch-val" {
		t.Fatalf("batch input mutation leaked: %q %v", v, err)
	}

	// Scan copies
	items, _ := st.Scan([]byte("batch"))
	if len(items) != 1 {
		t.Fatal("scan result missing")
	}
	items[0].Value[0] = '!'
	if v, _ := st.Get([]byte("batch-key")); string(v) != "batch-val" {
		t.Fatalf("scan value mutation polluted store: %q", v)
	}
}

// ---------- scan ordering & prefix ----------

func TestScanOrderAndPrefix(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	defer st.Close()
	keys := []string{"user:3", "user:1", "item:9", "user:2", "item:1"}
	for _, k := range keys {
		if err := st.Put([]byte(k), []byte("v:"+k)); err != nil {
			t.Fatal(err)
		}
	}
	all, err := st.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 5 {
		t.Fatalf("Scan(nil) = %d items, want 5", len(all))
	}
	for i := 1; i < len(all); i++ {
		if bytes.Compare(all[i-1].Key, all[i].Key) >= 0 {
			t.Fatalf("Scan not sorted: %v", all)
		}
	}
	users, _ := st.Scan([]byte("user:"))
	if len(users) != 3 || string(users[0].Key) != "user:1" || string(users[2].Key) != "user:3" {
		t.Fatalf("Scan(user:) = %+v", users)
	}
	empty, _ := st.Scan([]byte("zzz:"))
	if len(empty) != 0 {
		t.Fatal("prefix with no matches must be empty")
	}
}

// ---------- concurrent basic ops under -race ----------

func TestConcurrentMixedOpsRace(t *testing.T) {
	dir := t.TempDir()
	st := mustOpen(t, dir, Options{})
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				k := []byte(fmt.Sprintf("k%d-%d", w, i%10))
				switch i % 4 {
				case 0:
					_ = st.Put(k, []byte("v"))
				case 1:
					_, _ = st.Get(k)
				case 2:
					_ = st.Delete(k)
				case 3:
					_, _ = st.Scan([]byte("k"))
				}
			}
		}(w)
	}
	wg.Wait()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}
