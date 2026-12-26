package kv

import (
	"path/filepath"
	"sync"
)

var (
	activeDirsMu sync.Mutex
	activeDirs   = make(map[string]struct{})
)

func canonicalDirKey(dir string) (string, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		resolved = filepath.Clean(abs)
	}
	return normalizeLockKey(resolved), nil
}

func registerActiveDir(key string) bool {
	activeDirsMu.Lock()
	defer activeDirsMu.Unlock()
	if _, exists := activeDirs[key]; exists {
		return false
	}
	activeDirs[key] = struct{}{}
	return true
}

func unregisterActiveDir(key string) {
	activeDirsMu.Lock()
	delete(activeDirs, key)
	activeDirsMu.Unlock()
}
