package vfs

import (
	"os"
	"syscall"
)

// syncFile uses fdatasync, which skips metadata that is not needed to read the
// data back (such as the modification time) but does write the new file size.
func syncFile(f *os.File) error {
	for {
		err := syscall.Fdatasync(int(f.Fd()))
		if err == syscall.EINTR {
			continue
		}
		if err != nil {
			return &os.PathError{Op: "fdatasync", Path: f.Name(), Err: err}
		}
		return nil
	}
}
