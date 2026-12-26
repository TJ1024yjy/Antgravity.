//go:build !unix && !windows

package kv

import "os"

func normalizeLockKey(path string) string {
	return path
}

func acquireFileLock(lockPath string) (*os.File, error) {
	return os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
}

func releaseFileLock(f *os.File) error {
	if f == nil {
		return nil
	}
	return f.Close()
}

func syncDir(_ string) error {
	return nil
}
