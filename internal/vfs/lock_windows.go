package vfs

import (
	"fmt"
	"io"
	"os"
	"syscall"
)

// lockFile opens the file without sharing it, so a second open fails for as
// long as the first process holds it.
func lockFile(name string) (io.Closer, error) {
	p, err := syscall.UTF16PtrFromString(name)
	if err != nil {
		return nil, err
	}
	h, err := syscall.CreateFile(p, syscall.GENERIC_READ|syscall.GENERIC_WRITE, 0, nil,
		syscall.OPEN_ALWAYS, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		const sharingViolation = syscall.Errno(32)
		if err == sharingViolation {
			return nil, fmt.Errorf("%s: %w", name, ErrLocked)
		}
		return nil, fmt.Errorf("lock %s: %w", name, err)
	}
	return os.NewFile(uintptr(h), name), nil
}

// syncDir does nothing: Windows has no way to sync a directory, and NTFS
// journals changes to names by itself.
func syncDir(string) error { return nil }
