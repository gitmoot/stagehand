package stage

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// ReadFile reads a file a stage may have written, or a prompt file, of at
// most limit bytes. The runner reads it with its own rights, usually root's,
// and passes the content on, so only a regular file will do: a symlink a
// stage planted, or copied from outside (a repository, an archive), could
// otherwise send any file of the host, and a pipe would block the runner. The
// file must belong to owner, if one is given, because a hard link is a
// regular file too.
func ReadFile(path string, limit int64, owner *Account) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if errors.Is(err, syscall.ELOOP) {
		return nil, errors.New("is a symlink; it must be a regular file")
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, errors.New("is not a regular file")
	}
	if owner != nil && fi.Sys().(*syscall.Stat_t).Uid != owner.UID {
		return nil, fmt.Errorf("does not belong to %s", owner.Name)
	}
	raw, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err == nil && int64(len(raw)) > limit {
		return nil, fmt.Errorf("is larger than %d bytes", limit)
	}
	return raw, err
}

// WriteFile replaces path with what src holds, private to owner, or to the
// runner if owner is nil. A reader sees the old file or the new one, never a
// part.
func WriteFile(path string, src io.Reader, owner *Account) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*") // mode 0600
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = io.Copy(tmp, src)
	if err == nil && owner != nil {
		err = tmp.Chown(int(owner.UID), int(owner.GID))
	}
	if err := errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}
