package kv

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Store is a naive prototype KV store using a plain-text append-only log.
// It passes basic single-threaded smoke tests but lacks binary framing, CRC
// validation, crash recovery, atomic batches, persistent TTL, safe online
// compaction, defensive copying, and concurrency safety.
type Store struct {
	dir    string
	opts   Options
	file   *os.File
	data   map[string][]byte
	closed bool
}

func Open(dir string, opts Options) (*Store, error) {
	if opts.Now == nil {
		opts.Now = time.Now
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	walPath := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}

	s := &Store{
		dir:  dir,
		opts: opts,
		file: f,
		data: make(map[string][]byte),
	}

	if err := s.replay(walPath); err != nil {
		_ = f.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) replay(walPath string) error {
	f, err := os.Open(walPath)
	if err != nil {
		return err
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := scanner.Text()
		parts := strings.SplitN(line, "\t", 3)
		if len(parts) < 2 {
			continue
		}
		switch parts[0] {
		case "PUT":
			if len(parts) == 3 {
				s.data[parts[1]] = []byte(parts[2])
			}
		case "DEL":
			delete(s.data, parts[1])
		}
	}
	return scanner.Err()
}

func (s *Store) Put(key, value []byte) error {
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if _, err := fmt.Fprintf(s.file, "PUT\t%s\t%s\n", string(key), string(value)); err != nil {
		return err
	}
	s.data[string(key)] = value
	return nil
}

func (s *Store) PutWithTTL(key, value []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return ErrInvalidTTL
	}
	return s.Put(key, value)
}

func (s *Store) Get(key []byte) ([]byte, error) {
	if s.closed {
		return nil, ErrClosed
	}
	v, ok := s.data[string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	return v, nil
}

func (s *Store) Delete(key []byte) error {
	if s.closed {
		return ErrClosed
	}
	if len(key) == 0 {
		return ErrEmptyKey
	}
	if _, err := fmt.Fprintf(s.file, "DEL\t%s\n", string(key)); err != nil {
		return err
	}
	delete(s.data, string(key))
	return nil
}

func (s *Store) Batch(ops []BatchOp) error {
	if s.closed {
		return ErrClosed
	}
	for _, op := range ops {
		switch op.Type {
		case OpPut:
			if err := s.Put(op.Key, op.Value); err != nil {
				return err
			}
		case OpDelete:
			if err := s.Delete(op.Key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Store) Scan(prefix []byte) ([]KV, error) {
	if s.closed {
		return nil, ErrClosed
	}
	out := make([]KV, 0)
	for k, v := range s.data {
		if bytes.HasPrefix([]byte(k), prefix) {
			out = append(out, KV{Key: []byte(k), Value: v})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return bytes.Compare(out[i].Key, out[j].Key) < 0
	})
	return out, nil
}

func (s *Store) Compact() error {
	if s.closed {
		return ErrClosed
	}
	return nil
}

func (s *Store) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.file.Close()
}
