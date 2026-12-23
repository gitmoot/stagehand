package engine

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/user"
	"path/filepath"
	"strconv"

	"github.com/gitmoot/stagehand/internal/stage"
)

// lookupAccount resolves a pipeline's user (#135).
func lookupAccount(name string) (*stage.Account, error) {
	if os.Geteuid() != 0 {
		return nil, fmt.Errorf("user %q: only a runner that runs as root can start stages as another account", name)
	}
	u, err := user.Lookup(name)
	if err != nil {
		return nil, fmt.Errorf("user %q: %v", name, err)
	}
	uid, err := strconv.ParseUint(u.Uid, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("user %q: uid %q: %v", name, u.Uid, err)
	}
	gid, err := strconv.ParseUint(u.Gid, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("user %q: gid %q: %v", name, u.Gid, err)
	}
	if uid == 0 {
		return nil, fmt.Errorf("user %q is root; leave user out to run the stages as the runner", name)
	}
	return &stage.Account{Name: u.Username, Home: u.HomeDir, UID: uint32(uid), GID: uint32(gid)}, nil
}

// admit lets acct reach one run's folder and own the directories in owned,
// and nothing else in the home. The way there becomes passable, not listable:
// home and runs/ for everyone, the run's own folder for the account's group.
// Whatever else lies in the home was protected by the home's own mode until
// now, so it is closed first.
func (e *Engine) admit(acct *stage.Account, runDir string, owned ...string) error {
	entries, err := os.ReadDir(e.Home)
	if err != nil {
		return err
	}
	runs := filepath.Dir(runDir)
	for _, d := range entries {
		path := filepath.Join(e.Home, d.Name())
		info, err := d.Info()
		if errors.Is(err, fs.ErrNotExist) {
			continue // SQLite's side files come and go
		}
		if err != nil {
			return err
		}
		if path == runs || info.Mode()&fs.ModeSymlink != 0 || info.Mode().Perm()&0o077 == 0 {
			continue
		}
		if err := os.Chmod(path, info.Mode().Perm()&0o700); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	for _, dir := range []string{e.Home, runs} {
		info, err := os.Stat(dir)
		if err != nil {
			return err
		}
		if perm := info.Mode().Perm(); perm&0o011 != 0o011 {
			if err := os.Chmod(dir, perm|0o011); err != nil {
				return err
			}
		}
	}
	for _, dir := range owned {
		if err := os.Lchown(dir, int(acct.UID), int(acct.GID)); err != nil {
			return err
		}
	}
	if err := os.Lchown(runDir, -1, int(acct.GID)); err != nil {
		return err
	}
	return os.Chmod(runDir, 0o710)
}

// admitEvent gives acct read access to the run's payload under a second name
// in the run's folder, because events/ stays closed. It is the same file, so
// nothing is copied, and it goes when the run's folder goes.
func admitEvent(acct *stage.Account, payload, runDir string) (string, error) {
	path := filepath.Join(runDir, "event")
	if err := os.Link(payload, path); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", err
	}
	if err := os.Lchown(path, -1, int(acct.GID)); err != nil {
		return "", err
	}
	return path, os.Chmod(path, 0o640)
}
