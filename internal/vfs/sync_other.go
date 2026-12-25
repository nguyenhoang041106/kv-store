//go:build !linux

package vfs

import "os"

// syncFile relies on os.File.Sync, which on macOS asks the drive to empty its
// own cache too (F_FULLFSYNC).
func syncFile(f *os.File) error { return f.Sync() }
