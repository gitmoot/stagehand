package homelock

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func heldBy(t *testing.T, err error) string {
	t.Helper()
	var held *HeldError
	if !errors.As(err, &held) {
		t.Fatalf("error %v, want a *HeldError", err)
	}
	if held.PID != os.Getpid() {
		t.Errorf("holder pid %d, want %d", held.PID, os.Getpid())
	}
	return held.Mode
}

// From its claim on, a serve is next in line: no command takes the home lock,
// even while it is free, and no other serve claims it.
func TestAClaimKeepsCommandsAndOtherServesOut(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stagehand.lock")
	cmd, err := TryAcquire(path, ModeCLI)
	if err != nil {
		t.Fatal(err)
	}
	if ServeClaimed(path) {
		t.Error("claimed with no serve")
	}
	claim, err := ClaimServe(path)
	if err != nil {
		t.Fatal(err)
	}
	if !ServeClaimed(path) {
		t.Error("the claim is not visible to the lock's holder")
	}
	if _, err := ClaimServe(path); heldBy(t, err) != ModeServe {
		t.Errorf("second claim: %v", err)
	}
	cmd.Release()
	if _, err := TryAcquire(path, ModeCLI); heldBy(t, err) != ModeServe {
		t.Errorf("command while a serve waits: %v", err)
	}

	lock, err := claim.Acquire(context.Background(), func(h *HeldError) { t.Errorf("waited for %v; the lock was free", h) })
	if err != nil {
		t.Fatal(err)
	}
	lock.Release()
	claim.Release()
	if ServeClaimed(path) {
		t.Error("still claimed after Release")
	}
	if cmd, err = TryAcquire(path, ModeCLI); err != nil {
		t.Fatalf("command after the serve ended: %v", err)
	}
	cmd.Release()
}
