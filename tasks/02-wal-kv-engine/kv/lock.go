package kv

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
)

var (
	dirLocksMu sync.Mutex
	dirLocks   = make(map[string]struct{})
)

type dirLock struct {
	key  string
	file *os.File
}

func canonicalDirKey(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	if resolved, err := filepath.EvalSymlinks(abs); err == nil {
		abs = resolved
	}
	abs = filepath.Clean(abs)
	if runtime.GOOS == "windows" {
		abs = strings.ToLower(abs)
	}
	return abs, nil
}

func acquireDirLock(dir string) (*dirLock, error) {
	key, err := canonicalDirKey(dir)
	if err != nil {
		return nil, err
	}

	dirLocksMu.Lock()
	if _, exists := dirLocks[key]; exists {
		dirLocksMu.Unlock()
		return nil, ErrDirLocked
	}
	dirLocks[key] = struct{}{}
	dirLocksMu.Unlock()

	lockPath := filepath.Join(dir, "LOCK")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		dirLocksMu.Lock()
		delete(dirLocks, key)
		dirLocksMu.Unlock()
		return nil, err
	}

	if err := flockFile(f); err != nil {
		_ = f.Close()
		dirLocksMu.Lock()
		delete(dirLocks, key)
		dirLocksMu.Unlock()
		return nil, err
	}

	return &dirLock{
		key:  key,
		file: f,
	}, nil
}

func (l *dirLock) release() error {
	if l == nil {
		return nil
	}
	var firstErr error
	if l.file != nil {
		if err := funlockFile(l.file); err != nil && firstErr == nil {
			firstErr = err
		}
		if err := l.file.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
		l.file = nil
	}
	if l.key != "" {
		dirLocksMu.Lock()
		delete(dirLocks, l.key)
		dirLocksMu.Unlock()
		l.key = ""
	}
	return firstErr
}
