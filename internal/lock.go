package internal

import (
	"errors"
	"os"
	"path/filepath"

	"github.com/gofrs/flock"
)

// ErrDirectoryInUse means another manager or process owns this .occ directory.
var ErrDirectoryInUse = errors.New("occ: state directory is already in use")

// Keep the working directory's lock reachable until process exit.
var processLock *flock.Flock

func acquireLock() (*flock.Flock, error) {
	root, err := filepath.Abs(".occ")
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(root, 0755); err != nil {
		return nil, err
	}
	lock := flock.New(filepath.Join(root, ".occ.lock"))
	ok, err := lock.TryLock()
	if err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	if !ok {
		return nil, errors.Join(ErrDirectoryInUse, lock.Close())
	}
	return lock, nil
}
