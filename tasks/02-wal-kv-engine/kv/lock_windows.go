//go:build windows

package kv

import (
	"os"
	"syscall"
	"unsafe"
)

var (
	kernel32         = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = kernel32.NewProc("LockFileEx")
	procUnlockFileEx = kernel32.NewProc("UnlockFileEx")
)

const (
	lockfileFailImmediately = 0x00000001
	lockfileExclusive       = 0x00000002
)

// lockFileExclusive takes an exclusive, non-blocking OS-level lock on the
// first byte of the lock file so that a second process opening the same
// directory fails immediately.
func lockFileExclusive(f *os.File) error {
	var ov syscall.Overlapped
	r1, _, callErr := procLockFileEx.Call(
		f.Fd(),
		uintptr(lockfileFailImmediately|lockfileExclusive),
		0,           // reserved
		1,           // bytes to lock (low)
		0,           // bytes to lock (high)
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 == 0 {
		return callErr
	}
	return nil
}

func unlockFileExclusive(f *os.File) error {
	var ov syscall.Overlapped
	r1, _, callErr := procUnlockFileEx.Call(
		f.Fd(),
		0, // reserved
		1, // bytes to unlock (low)
		0, // bytes to unlock (high)
		uintptr(unsafe.Pointer(&ov)),
	)
	if r1 == 0 {
		return callErr
	}
	return nil
}
