package kv

import (
	"bytes"
	"errors"
	"testing"
)

func TestSmokePutGetDeleteReopen(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}

	if err := st.Put([]byte("alpha"), []byte("one")); err != nil {
		t.Fatalf("Put failed: %v", err)
	}
	if err := st.Put([]byte("beta"), []byte("two")); err != nil {
		t.Fatalf("Put failed: %v", err)
	}

	got, err := st.Get([]byte("alpha"))
	if err != nil || !bytes.Equal(got, []byte("one")) {
		t.Fatalf("Get alpha = (%q, %v), want (\"one\", nil)", got, err)
	}

	if err := st.Delete([]byte("beta")); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, err := st.Get([]byte("beta")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound after Delete, got %v", err)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	// Reopen and verify persistence
	st2, err := Open(dir, Options{SyncWrites: true})
	if err != nil {
		t.Fatalf("re-Open failed: %v", err)
	}
	defer st2.Close()

	got, err = st2.Get([]byte("alpha"))
	if err != nil || !bytes.Equal(got, []byte("one")) {
		t.Fatalf("after reopen Get alpha = (%q, %v), want (\"one\", nil)", got, err)
	}
	if _, err := st2.Get([]byte("beta")); !errors.Is(err, ErrNotFound) {
		t.Fatalf("after reopen expected ErrNotFound for beta, got %v", err)
	}
}

func TestSmokeBatchAndScan(t *testing.T) {
	dir := t.TempDir()
	st, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer st.Close()

	err = st.Batch([]BatchOp{
		{Type: OpPut, Key: []byte("user:2"), Value: []byte("bob")},
		{Type: OpPut, Key: []byte("user:1"), Value: []byte("alice")},
		{Type: OpPut, Key: []byte("item:1"), Value: []byte("book")},
	})
	if err != nil {
		t.Fatalf("Batch failed: %v", err)
	}

	items, err := st.Scan([]byte("user:"))
	if err != nil {
		t.Fatalf("Scan failed: %v", err)
	}
	if len(items) != 2 || string(items[0].Key) != "user:1" || string(items[1].Key) != "user:2" {
		t.Fatalf("unexpected Scan result: %+v", items)
	}
}
