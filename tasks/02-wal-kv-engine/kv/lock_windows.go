//go:build windows

package kv

import (
	"os"
	"path/filepath"
	"syscall"
)

type dirLock struct {
	key    string
	handle syscall.Handle
}

func acquireOSDirLock(dir, key string) (*dirLock, error) {
	lockPath := filepath.Join(dir, ".kv.lock")
	p, err := syscall.UTF16PtrFromString(lockPath)
	if err != nil {
		return nil, err
	}
	// shareMode = 0 enforces exclusive access across descriptors/processes on Windows.
	h, err := syscall.CreateFile(
		p,
		syscall.GENERIC_READ|syscall.GENERIC_WRITE,
		0,
		nil,
		syscall.OPEN_ALWAYS,
		syscall.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		if err == syscall.ERROR_SHARING_VIOLATION || err == syscall.ERROR_LOCK_VIOLATION || os.IsPermission(err) {
			return nil, ErrDirLocked
		}
		return nil, err
	}
	return &dirLock{key: key, handle: h}, nil
}

func (l *dirLock) release() {
	if l == nil || l.handle == 0 || l.handle == syscall.InvalidHandle {
		return
	}
	_ = syscall.CloseHandle(l.handle)
	l.handle = syscall.InvalidHandle
}
