//go:build windows

package kv

import (
	"os"
	"path/filepath"
	"syscall"
	"unsafe"
)

var (
	modKernel32      = syscall.NewLazyDLL("kernel32.dll")
	procLockFileEx   = modKernel32.NewProc("LockFileEx")
	procUnlockFileEx = modKernel32.NewProc("UnlockFileEx")
)

func lockDirectoryFile(dir string) (*os.File, error) {
	f, err := os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	// LOCKFILE_EXCLUSIVE_LOCK (0x2) | LOCKFILE_FAIL_IMMEDIATELY (0x1)
	const flags = 0x3
	ov := new(syscall.Overlapped)
	r1, _, _ := procLockFileEx.Call(f.Fd(), uintptr(flags), 0, 1, 0, uintptr(unsafe.Pointer(ov)))
	if r1 == 0 {
		_ = f.Close()
		return nil, ErrDirLocked
	}
	return f, nil
}

func unlockDirectoryFile(f *os.File) {
	if f == nil {
		return
	}
	ov := new(syscall.Overlapped)
	_, _, _ = procUnlockFileEx.Call(f.Fd(), 0, 1, 0, uintptr(unsafe.Pointer(ov)))
	_ = f.Close()
}
