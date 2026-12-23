package stage

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestReadFileChecksOwnerAndSize(t *testing.T) {
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, []byte("12345"), 0o600); err != nil {
		t.Fatal(err)
	}
	me := &Account{Name: "me", UID: uint32(os.Geteuid())}
	for _, owner := range []*Account{nil, me} {
		if raw, err := ReadFile(path, 5, owner); err != nil || string(raw) != "12345" {
			t.Errorf("owner %v: %q, %v", owner, raw, err)
		}
	}
	if raw, err := ReadFile(path, 4, me); err == nil || raw != nil || !strings.Contains(err.Error(), "larger than 4 bytes") {
		t.Errorf("over the limit: %q, %v", raw, err)
	}
	// What a hard link to somebody else's file looks like.
	if raw, err := ReadFile(path, 5, &Account{Name: "other", UID: me.UID + 1}); err == nil || raw != nil || !strings.Contains(err.Error(), "belong to other") {
		t.Errorf("another owner: %q, %v", raw, err)
	}
}
