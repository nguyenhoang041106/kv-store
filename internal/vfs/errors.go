package vfs

import "errors"

// ErrLocked means another process holds the lock.
var ErrLocked = errors.New("already in use by another process")
