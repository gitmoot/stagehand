// Package homelock is the exclusive lock that makes one process the stage
// executor for a stagehand home. The lock file names the holder's pid and
// mode, so a CLI command can tell a long-lived `serve` (which will execute
// queued runs) from another short-lived command (which will not).
//
// A starting serve claims a second lock file first, for as long as it lives,
// then waits for the home lock. While the claim is held no other command
// takes the home lock, so a stream of commands cannot keep serve out, and the
// command holding it can see that it should hand over.
package homelock

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Modes.
const (
	// ModeServe is a long-lived executor that runs every queued run.
	ModeServe = "serve"
	// ModeCLI is a command executing only its own runs, then exiting.
	ModeCLI = "cli"
)

// Path is the lock file of a home.
func Path(home string) string { return filepath.Join(home, "stagehand.lock") }

// ErrHeld is returned when another process holds the lock.
var ErrHeld = errors.New("another stagehand process is executing stages for this home")

// HeldError describes the holder when known.
type HeldError struct {
	PID  int
	Mode string
}

func (e *HeldError) Error() string {
	if e.PID == 0 {
		return ErrHeld.Error()
	}
	return fmt.Sprintf("%s (pid %d, %s)", ErrHeld, e.PID, e.Mode)
}

func (e *HeldError) Unwrap() error { return ErrHeld }

// Lock is a held lock.
type Lock struct{ f *os.File }

// TryAcquire takes the lock at path without waiting and records mode. When
// it is held, or a serve has claimed it and mode is not ModeServe, the error
// is a *HeldError.
func TryAcquire(path, mode string) (*Lock, error) {
	if mode != ModeServe {
		if held := serveClaim(path); held != nil {
			return nil, held
		}
	}
	return tryLock(path, mode)
}

func tryLock(path, mode string) (*Lock, error) {
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		defer f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, readHolder(f)
		}
		return nil, err
	}
	_ = f.Truncate(0)
	_, _ = f.WriteAt([]byte(fmt.Sprintf("%d %s\n", os.Getpid(), mode)), 0)
	return &Lock{f: f}, nil
}

func readHolder(f *os.File) *HeldError {
	raw := make([]byte, 64)
	n, _ := f.ReadAt(raw, 0)
	fields := strings.Fields(string(raw[:n]))
	he := &HeldError{}
	if len(fields) > 0 {
		he.PID, _ = strconv.Atoi(fields[0])
	}
	if len(fields) > 1 {
		he.Mode = fields[1]
	}
	return he
}

// Release drops the lock.
func (l *Lock) Release() error {
	if l == nil || l.f == nil {
		return nil
	}
	_ = l.f.Truncate(0)
	err := l.f.Close()
	l.f = nil
	return err
}

const (
	// serveRetry is how often a starting serve retries a lock.
	serveRetry = 100 * time.Millisecond
	// claimTries is how often ClaimServe tries before it takes the holder
	// for another serve: serveClaim holds the file for an instant.
	claimTries = 5
)

func claimPath(path string) string { return path + ".serve" }

// ServeClaim is a serve's claim on the home lock.
type ServeClaim struct {
	path  string
	claim *Lock
}

// ClaimServe claims the home lock at path for a serve. When another serve has
// claimed it, the error is a *HeldError.
func ClaimServe(path string) (*ServeClaim, error) {
	for try := 1; ; try++ {
		l, err := tryLock(claimPath(path), ModeServe)
		if err == nil {
			return &ServeClaim{path: path, claim: l}, nil
		}
		if !errors.Is(err, ErrHeld) || try == claimTries {
			return nil, err
		}
		time.Sleep(serveRetry)
	}
}

// Acquire waits until the home lock is free and takes it. It calls waiting
// once, with the holder, if the lock is not free at once.
func (c *ServeClaim) Acquire(ctx context.Context, waiting func(*HeldError)) (*Lock, error) {
	for announced := false; ; {
		l, err := tryLock(c.path, ModeServe)
		if err == nil {
			return l, nil
		}
		var held *HeldError
		if !errors.As(err, &held) {
			return nil, err
		}
		if !announced {
			waiting(held)
			announced = true
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(serveRetry):
		}
	}
}

// Release drops the claim.
func (c *ServeClaim) Release() error { return c.claim.Release() }

// ServeClaimed reports whether a serve runs, or waits for the home lock at
// path.
func ServeClaimed(path string) bool { return serveClaim(path) != nil }

// serveClaim returns the serve that has claimed the lock at path, or nil.
func serveClaim(path string) *HeldError {
	f, err := os.Open(claimPath(path))
	if err != nil {
		return nil
	}
	defer f.Close()
	// Shared, so that commands checking at the same time do not see each other.
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); !errors.Is(err, syscall.EWOULDBLOCK) {
		return nil
	}
	held := readHolder(f)
	held.Mode = ModeServe
	return held
}
