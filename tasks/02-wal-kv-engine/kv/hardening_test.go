package kv

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func TestHardeningBinaryCopiesAndErrors(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	key := []byte{0x00, 'k', '\n', 0xff, ':'}
	val := []byte{0x00, 0x01, '\r', '\n', 0xff, 'e', 'n', 'd'}
	if err := st.Put(key, val); err != nil {
		t.Fatal(err)
	}
	// mutate caller slices after Put
	key[0] = 'X'
	val[0] = 'Y'
	got, err := st.Get([]byte{0x00, 'k', '\n', 0xff, ':'})
	if err != nil || !bytes.Equal(got, []byte{0x00, 0x01, '\r', '\n', 0xff, 'e', 'n', 'd'}) {
		t.Fatalf("defensive put/get failed: %q %v", got, err)
	}
	got[0] = 'Z'
	got2, _ := st.Get([]byte{0x00, 'k', '\n', 0xff, ':'})
	if got2[0] != 0x00 {
		t.Fatalf("Get result aliased internal state")
	}
	if err := st.Put([]byte("empty"), []byte{}); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte{}, []byte("x")); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty key: %v", err)
	}
	if err := st.Delete(nil); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("empty delete: %v", err)
	}
	if err := st.PutWithTTL([]byte("ttl"), []byte("v"), 0); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("ttl0: %v", err)
	}
	if err := st.PutWithTTL([]byte("ttl"), []byte("v"), -time.Second); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("ttlneg: %v", err)
	}
	if err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("ok"), Value: []byte("v")},
		{Type: OpPut, Key: []byte("bad"), Value: []byte("x"), TTL: -1},
	}); !errors.Is(err, ErrInvalidTTL) {
		t.Fatalf("batch invalid ttl: %v", err)
	}
	if _, err := st.Get([]byte("ok")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("invalid batch leaked write: %v", err)
	}
	if err := st.Batch([]BatchOp{{Type: OpPut, Key: []byte{}, Value: []byte("x")}}); !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("batch empty key: %v", err)
	}
	if err := st.Batch(nil); err != nil {
		t.Fatalf("empty batch: %v", err)
	}
	// scan order and copies
	if err := st.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	items, err := st.Scan(nil)
	if err != nil {
		t.Fatal(err)
	}
	// binary key sorts before 'a'
	if len(items) < 3 {
		t.Fatalf("scan count %d", len(items))
	}
	for i := 1; i < len(items); i++ {
		if bytes.Compare(items[i-1].Key, items[i].Key) >= 0 {
			t.Fatalf("scan not sorted")
		}
	}
	items[0].Value[0] ^= 0xff
	items[0].Key[0] ^= 0xff
	got, _ = st.Get([]byte{0x00, 'k', '\n', 0xff, ':'})
	if got[0] != 0x00 {
		t.Fatalf("scan aliased internal state")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if err := st.Put([]byte("x"), []byte("y")); !errors.Is(err, ErrClosed) {
		t.Fatalf("put after close: %v", err)
	}
	if err := st.Batch(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("batch after close: %v", err)
	}
	if _, err := st.Scan(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("scan after close: %v", err)
	}
	if err := st.Compact(); !errors.Is(err, ErrClosed) {
		t.Fatalf("compact after close: %v", err)
	}

	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	got, err = st2.Get([]byte{0x00, 'k', '\n', 0xff, ':'})
	if err != nil || !bytes.Equal(got, []byte{0x00, 0x01, '\r', '\n', 0xff, 'e', 'n', 'd'}) {
		t.Fatalf("reopen binary: %q %v", got, err)
	}
}

func TestHardeningBatchSemantics(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("k"), []byte("old")); err != nil {
		t.Fatal(err)
	}
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k"), Value: []byte("v1")},
		{Type: OpPut, Key: []byte("k"), Value: []byte("v2")},
		{Type: OpPut, Key: []byte("d"), Value: []byte("del")},
		{Type: OpDelete, Key: []byte("d")},
		{Type: OpPut, Key: []byte("new"), Value: []byte("n")},
	})
	if err != nil {
		t.Fatal(err)
	}
	if got, _ := st.Get([]byte("k")); string(got) != "v2" {
		t.Fatalf("batch order: %q", got)
	}
	if _, err := st.Get([]byte("d")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("batch delete: %v", err)
	}
	// invalid batch with empty key after earlier valid op should not apply
	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("k"), Value: []byte("broken")},
		{Type: OpPut, Key: []byte{}, Value: []byte("x")},
	})
	if !errors.Is(err, ErrEmptyKey) {
		t.Fatalf("expected empty key: %v", err)
	}
	if got, _ := st.Get([]byte("k")); string(got) != "v2" {
		t.Fatalf("invalid batch leaked: %q", got)
	}
	st.Close()
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st2.Close()
	if got, _ := st2.Get([]byte("k")); string(got) != "v2" {
		t.Fatalf("reopen batch: %q", got)
	}
	if _, err := st2.Get([]byte("d")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("deleted resurrected")
	}
}

func recordFrames(t *testing.T, data []byte) [][2]int {
	t.Helper()
	var out [][2]int
	off := 0
	for off < len(data) {
		if off+headerSize > len(data) {
			break
		}
		if !bytes.Equal(data[off:off+4], walMagic[:]) {
			break
		}
		plen := int(binary.BigEndian.Uint32(data[off+4 : off+8]))
		end := off + headerSize + plen
		if end > len(data) {
			break
		}
		out = append(out, [2]int{off, end})
		off = end
	}
	return out
}

func TestHardeningCrashRecovery(t *testing.T) {
	// tail truncation of batch frame
	dir := t.TempDir()
	walPath := filepath.Join(dir, "wal.log")
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("b"), []byte("2")); err != nil {
		t.Fatal(err)
	}
	if err := st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("c"), Value: []byte("3")},
		{Type: OpPut, Key: []byte("d"), Value: []byte("4")},
	}); err != nil {
		t.Fatal(err)
	}
	st.Close()
	raw, _ := os.ReadFile(walPath)
	frames := recordFrames(t, raw)
	if len(frames) != 3 {
		t.Fatalf("frames=%d", len(frames))
	}
	// truncate 3 bytes off the final batch frame
	if err := os.Truncate(walPath, int64(len(raw)-3)); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("recover torn tail: %v", err)
	}
	if got, _ := st2.Get([]byte("a")); string(got) != "1" {
		t.Fatal("lost a")
	}
	if got, _ := st2.Get([]byte("b")); string(got) != "2" {
		t.Fatal("lost b")
	}
	if _, err := st2.Get([]byte("c")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("torn batch partially applied c: %v", err)
	}
	if _, err := st2.Get([]byte("d")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("torn batch partially applied d: %v", err)
	}
	st2.Close()
	// file should have been truncated back to frame 2 end
	after, _ := os.ReadFile(walPath)
	if len(after) != frames[1][1] {
		t.Fatalf("file not truncated: got %d want %d", len(after), frames[1][1])
	}

	// tail garbage injection
	garbageDir := t.TempDir()
	gpath := filepath.Join(garbageDir, "wal.log")
	gs, _ := Open(garbageDir, Options{})
	gs.Put([]byte("x"), []byte("y"))
	gs.Put([]byte("z"), []byte("w"))
	gs.Close()
	orig, _ := os.ReadFile(gpath)
	f, _ := os.OpenFile(gpath, os.O_WRONLY|os.O_APPEND, 0o644)
	f.Write([]byte("garbage tail not a frame \x00\x01\x02"))
	f.Close()
	gs2, err := Open(garbageDir, Options{})
	if err != nil {
		t.Fatalf("tail garbage should recover: %v", err)
	}
	if got, _ := gs2.Get([]byte("x")); string(got) != "y" {
		t.Fatal("lost x")
	}
	if got, _ := gs2.Get([]byte("z")); string(got) != "w" {
		t.Fatal("lost z")
	}
	gs2.Close()
	truncated, _ := os.ReadFile(gpath)
	if len(truncated) != len(orig) {
		t.Fatalf("garbage not truncated: %d vs %d", len(truncated), len(orig))
	}

	// corrupted middle record payload must return ErrCorruptedWAL
	midDir := t.TempDir()
	mpath := filepath.Join(midDir, "wal.log")
	ms, _ := Open(midDir, Options{})
	ms.Put([]byte("1"), []byte("one"))
	ms.Put([]byte("2"), []byte("two"))
	ms.Put([]byte("3"), []byte("three"))
	ms.Close()
	mraw, _ := os.ReadFile(mpath)
	mframes := recordFrames(t, mraw)
	if len(mframes) != 3 {
		t.Fatalf("mid frames=%d", len(mframes))
	}
	corrupt := append([]byte(nil), mraw...)
	// flip a byte in middle frame payload
	corrupt[mframes[1][0]+headerSize+4] ^= 0xff
	os.WriteFile(mpath, corrupt, 0o644)
	if _, err := Open(midDir, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("expected ErrCorruptedWAL for mid corruption, got %v", err)
	}
	// first frame magic corrupted with valid subsequent frames -> ErrCorruptedWAL
	corrupt2 := append([]byte(nil), mraw...)
	corrupt2[0] ^= 0xff
	os.WriteFile(mpath, corrupt2, 0o644)
	if _, err := Open(midDir, Options{}); !errors.Is(err, ErrCorruptedWAL) {
		t.Fatalf("expected ErrCorruptedWAL for bad first magic, got %v", err)
	}
	// restore and ensure directory lock released / can open
	os.WriteFile(mpath, mraw, 0o644)
	ms2, err := Open(midDir, Options{})
	if err != nil {
		t.Fatalf("reopen after corruption errors: %v", err)
	}
	ms2.Close()

	// last frame bit flip is treated as tail corruption
	os.WriteFile(mpath, mraw, 0o644)
	lastFlip := append([]byte(nil), mraw...)
	lastFlip[mframes[2][0]+headerSize+4] ^= 0xff
	os.WriteFile(mpath, lastFlip, 0o644)
	lf, err := Open(midDir, Options{})
	if err != nil {
		t.Fatalf("last frame flip should recover prefix: %v", err)
	}
	if _, err := lf.Get([]byte("3")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("last corrupted frame applied")
	}
	if got, _ := lf.Get([]byte("2")); string(got) != "two" {
		t.Fatal("prefix lost")
	}
	lf.Close()
}

func TestHardeningTTL(t *testing.T) {
	dir := t.TempDir()
	now := time.Unix(1000, 0)
	clock := func() time.Time { return now }
	st, err := Open(dir, Options{Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("t1"), []byte("v1"), 10*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("t2"), []byte("v2"), 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.PutWithTTL([]byte("t3"), []byte("v3"), 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if err := st.Put([]byte("t3"), []byte("forever")); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if _, err := st.Get([]byte("t2")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("t2 should expire at deadline: %v", err)
	}
	items, _ := st.Scan([]byte("t"))
	for _, it := range items {
		if string(it.Key) == "t2" {
			t.Fatal("scan includes expired")
		}
	}
	if got, _ := st.Get([]byte("t3")); string(got) != "forever" {
		t.Fatal("Put did not clear TTL")
	}
	st.Close()
	// after restart, remaining TTL preserved absolute
	now = now.Add(3 * time.Second) // total +5s, t1 expires at +10s
	st2, err := Open(dir, Options{Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.Get([]byte("t1")); err != nil {
		t.Fatalf("t1 should still live: %v", err)
	}
	now = now.Add(5 * time.Second) // total +10s
	if _, err := st2.Get([]byte("t1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("t1 should expire after restart: %v", err)
	}
	st2.Close()
	// batch TTL and expiry after reopen
	now = time.Unix(2000, 0)
	st3, _ := Open(dir, Options{Now: clock})
	if err := st3.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("b1"), Value: []byte("x"), TTL: 3 * time.Second},
		{Type: OpPut, Key: []byte("b2"), Value: []byte("y")},
	}); err != nil {
		t.Fatal(err)
	}
	now = now.Add(4 * time.Second)
	st3.Close()
	st4, err := Open(dir, Options{Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st4.Get([]byte("b1")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("batch ttl expired after restart: %v", err)
	}
	if got, _ := st4.Get([]byte("b2")); string(got) != "y" {
		t.Fatal("batch no ttl lost")
	}
	st4.Close()
}

func TestHardeningCompactAndConcurrency(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: false})
	if err != nil {
		t.Fatal(err)
	}
	// create history to be compacted
	for i := 0; i < 200; i++ {
		st.Put([]byte(fmt.Sprintf("hist-%03d", i)), []byte("v1"))
		st.Put([]byte(fmt.Sprintf("hist-%03d", i)), []byte("v2-long-payload"))
	}
	for i := 0; i < 100; i++ {
		st.Delete([]byte(fmt.Sprintf("hist-%03d", i)))
	}
	before, _ := os.Stat(filepath.Join(dir, "wal.log"))
	if err := st.Compact(); err != nil {
		t.Fatal(err)
	}
	after, _ := os.Stat(filepath.Join(dir, "wal.log"))
	if after.Size() >= before.Size() {
		t.Fatalf("compact did not shrink: before=%d after=%d", before.Size(), after.Size())
	}
	for i := 0; i < 100; i++ {
		if _, err := st.Get([]byte(fmt.Sprintf("hist-%03d", i))); !errors.Is(err, ErrNotFound) {
			t.Fatalf("deleted key resurrected %d", i)
		}
	}
	st.Close()

	// Online Compact vs concurrent writers/readers/batches
	dir2 := t.TempDir()
	st2, err := Open(dir2, Options{})
	if err != nil {
		t.Fatal(err)
	}
	const writers = 8
	const perWriter = 60
	expected := make(map[string]string)
	var mu sync.Mutex
	var wg sync.WaitGroup
	stop := make(chan struct{})
	compDone := make(chan struct{})
	go func() {
		defer close(compDone)
		for {
			select {
			case <-stop:
				return
			default:
				st2.Compact()
				items, err := st2.Scan([]byte("w"))
				if err != nil {
					t.Errorf("scan during compact: %v", err)
					return
				}
				for _, it := range items {
					_ = it.Value
				}
			}
		}
	}()
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for j := 0; j < perWriter; j++ {
				k := fmt.Sprintf("w%d-%03d", w, j)
				v := fmt.Sprintf("val-%d-%d", w, j)
				if j%7 == 0 {
					if err := st2.Batch([]BatchOp{
						{Type: OpPut, Key: []byte(k + "-a"), Value: []byte(v + "-a")},
						{Type: OpPut, Key: []byte(k + "-b"), Value: []byte(v + "-b")},
						{Type: OpDelete, Key: []byte(k + "-b")},
					}); err != nil {
						t.Errorf("batch: %v", err)
						return
					}
					mu.Lock()
					expected[k+"-a"] = v + "-a"
					mu.Unlock()
					if _, err := st2.Get([]byte(k + "-a")); err != nil {
						t.Errorf("get after batch: %v", err)
						return
					}
				} else if err := st2.Put([]byte(k), []byte(v)); err != nil {
					t.Errorf("put: %v", err)
					return
				} else {
					got, err := st2.Get([]byte(k))
					if err != nil || string(got) != v {
						t.Errorf("get %s: %q %v", k, got, err)
						return
					}
					mu.Lock()
					expected[k] = v
					mu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()
	close(stop)
	<-compDone
	if err := st2.Compact(); err != nil {
		t.Fatal(err)
	}
	st2.Close()
	re, err := Open(dir2, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer re.Close()
	for k, v := range expected {
		got, err := re.Get([]byte(k))
		if err != nil || string(got) != v {
			t.Fatalf("lost concurrent write %s: got=%q err=%v", k, got, err)
		}
	}
	items, _ := re.Scan([]byte("w"))
	if len(items) != len(expected) {
		t.Fatalf("scan count %d expected %d", len(items), len(expected))
	}
}

func TestHardeningDirLockAndLifecycle(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); !errors.Is(err, ErrDirLocked) {
		t.Fatalf("second open should fail ErrDirLocked, got %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("reopen after close failed: %v", err)
	}
	if err := st2.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	st2.Close()
}

func TestHardeningRandomBinaryRoundTrip(t *testing.T) {
	dir := t.TempDir()
	st, _ := Open(dir, Options{})
	rng := rand.New(rand.NewSource(7))
	model := make(map[string][]byte)
	for i := 0; i < 100; i++ {
		k := make([]byte, rng.Intn(12)+1)
		v := make([]byte, rng.Intn(40))
		rng.Read(k)
		rng.Read(v)
		if rng.Intn(4) == 0 {
			st.Delete(k)
			delete(model, string(k))
		} else {
			if err := st.Put(k, v); err != nil {
				t.Fatal(err)
			}
			model[string(k)] = append([]byte(nil), v...)
		}
	}
	st.Close()
	st2, _ := Open(dir, Options{})
	defer st2.Close()
	for k, v := range model {
		got, err := st2.Get([]byte(k))
		if err != nil || !bytes.Equal(got, v) {
			t.Fatalf("mismatch for key %x", k)
		}
	}
	items, _ := st2.Scan(nil)
	if len(items) != len(model) {
		t.Fatalf("count %d vs %d", len(items), len(model))
	}
}
