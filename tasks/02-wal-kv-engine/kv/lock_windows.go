//go:build windows

package kv

import (
	"errors"
	"os"
	"strings"
	"syscall"
	"unsafe"
)

var (
	modKernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modKernel32.NewProc("LockFileEx")
	procUnlockFileEx = modKernel32.NewProc("UnlockFileEx")
)

const (
	lockfileFailImmediately = 0x00000001
	lockfileExclusiveLock   = 0x00000002

	errLockViolation    syscall.Errno = 33
	errSharingViolation syscall.Errno = 32
)

func normalizeLockKey(path string) string {
	return strings.ToLower(path)
}

func acquireFileLock(lockPath string) (*os.File, error) {
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		if errors.Is(err, errSharingViolation) || errors.Is(err, errLockViolation) {
			return nil, ErrDirLocked
		}
		return nil, err
	}
	var overlapped syscall.Overlapped
	r1, _, e1 := procLockFileEx.Call(
		f.Fd(),
		lockfileExclusiveLock|lockfileFailImmediately,
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&overlapped)),
	)
	if r1 == 0 {
		_ = f.Close()
		if errors.Is(e1, errLockViolation) || errors.Is(e1, errSharingViolation) {
			return nil, ErrDirLocked
		}
		return nil, e1
	}
	return f, nil
}

func releaseFileLock(f *os.File) error {
	if f == nil {
		return nil
	}
	var overlapped syscall.Overlapped
	r1, _, e1 := procUnlockFileEx.Call(
		f.Fd(),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&overlapped)),
	)
	closeErr := f.Close()
	if r1 == 0 && e1 != nil && e1 != syscall.Errno(0) {
		return e1
	}
	return closeErr
}

func syncDir(_ string) error {
	// Windows does not support fsync on directory handles via os.File.Sync.
	return nil
}
