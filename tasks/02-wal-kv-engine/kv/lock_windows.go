//go:build windows

package kv

import (
	"os"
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
	winErrLockViolation     = syscall.Errno(33)
	winErrSharingViolation  = syscall.Errno(32)
)

func flockFile(f *os.File) error {
	var ov syscall.Overlapped
	r1, _, e1 := procLockFileEx.Call(
		f.Fd(),
		uintptr(lockfileExclusiveLock|lockfileFailImmediately),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 == 0 {
		if e1 == winErrLockViolation || e1 == winErrSharingViolation {
			return ErrDirLocked
		}
		return e1
	}
	return nil
}

func funlockFile(f *os.File) error {
	var ov syscall.Overlapped
	r1, _, e1 := procUnlockFileEx.Call(
		f.Fd(),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 == 0 {
		return e1
	}
	return nil
}

func syncDir(dir string) error {
	// Windows does not support Sync on directory handles.
	return nil
}
