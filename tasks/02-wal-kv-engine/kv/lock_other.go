//go:build !windows && !linux && !darwin && !freebsd && !netbsd && !openbsd && !dragonfly

package kv

import "os"

func lockDirectoryFile(dir string) (*os.File, error) {
	return nil, nil
}

func unlockDirectoryFile(f *os.File) {}
