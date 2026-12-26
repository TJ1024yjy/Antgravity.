//go:build windows

package kv

import (
	"os"
	"syscall"
	"unsafe"
)

const (
	windowsLockfileExclusiveLock   = 0x00000002
	windowsLockfileFailImmediately = 0x00000001
)

var (
	kernel32DLL      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = kernel32DLL.NewProc("LockFileEx")
	procUnlockFileEx = kernel32DLL.NewProc("UnlockFileEx")
)

type windowsOverlapped struct {
	Internal     uintptr
	InternalHigh uintptr
	Offset       uint32
	OffsetHigh   uint32
	HEvent       syscall.Handle
}

func lockDirectoryFile(f *os.File) error {
	var overlapped windowsOverlapped
	r1, _, callErr := procLockFileEx.Call(
		uintptr(f.Fd()),
		windowsLockfileExclusiveLock|windowsLockfileFailImmediately,
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&overlapped)),
	)
	if r1 == 0 {
		if callErr != nil {
			return callErr
		}
		return syscall.EACCES
	}
	return nil
}

func unlockDirectoryFile(f *os.File) {
	var overlapped windowsOverlapped
	_, _, _ = procUnlockFileEx.Call(
		uintptr(f.Fd()),
		0,
		1,
		0,
		uintptr(unsafe.Pointer(&overlapped)),
	)
}
