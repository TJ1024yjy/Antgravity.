//go:build unix

package kv

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
)

type dirLock struct {
	key  string
	file *os.File
}

func acquireOSDirLock(dir, key string) (*dirLock, error) {
	lockPath := filepath.Join(dir, ".kv.lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EACCES) {
			_ = f.Close()
			return nil, ErrDirLocked
		}
		// Some virtual/network mounts (e.g. WSL DrvFS) may not support flock;
		// in-process mutex map still guards within-process concurrency.
		if !errors.Is(err, syscall.ENOTSUP) && !errors.Is(err, syscall.ENOSYS) && !errors.Is(err, syscall.EINVAL) {
			_ = f.Close()
			return nil, err
		}
	}
	return &dirLock{key: key, file: f}, nil
}

func (l *dirLock) release() {
	if l == nil || l.file == nil {
		return
	}
	_ = syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	_ = l.file.Close()
	l.file = nil
}
