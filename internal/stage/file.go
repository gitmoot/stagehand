package stage

import (
	"errors"
	"io"
	"os"
	"syscall"
)

// ReadFile reads a file a stage may have written, or a prompt file. Only a
// regular file will do: the runner reads it with its own rights, usually
// root's, and passes the content on, so a symlink a stage planted, or copied
// from outside (a repository, an archive), could otherwise send any file of
// the host. A pipe would block the runner.
func ReadFile(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ELOOP) {
		return nil, errors.New("is a symlink; it must be a regular file")
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	if fi, err := f.Stat(); err != nil {
		return nil, err
	} else if !fi.Mode().IsRegular() {
		return nil, errors.New("is not a regular file")
	}
	return io.ReadAll(f)
}
