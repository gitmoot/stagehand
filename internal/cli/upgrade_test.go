package cli

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gitmoot/stagehand/internal/homelock"
)

// A command of a newer binary must not upgrade the database under a running
// service: the installed binary could not open it any more (#131).
func TestOnlyWithoutAServeIsTheDatabaseUpgraded131(t *testing.T) {
	home := t.TempDir()
	if code, _, errs := runCLI(home, "list"); code != 0 {
		t.Fatal(errs)
	}
	db, err := sql.Open("sqlite", filepath.Join(home, "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	version := func() (v int) {
		t.Helper()
		if err := db.QueryRow(`PRAGMA user_version`).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	current := version()
	// The newest migrations are not undone: only the version matters here,
	// and a refused upgrade never runs one.
	if _, err := db.Exec(`PRAGMA user_version = 1`); err != nil {
		t.Fatal(err)
	}
	claim, err := homelock.ClaimServe(filepath.Join(home, "stagehand.lock"))
	if err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"list"}, {"serve", "--help"}, {"serve"}} {
		code, _, errs := runCLI(home, args...)
		if code != 1 || !strings.Contains(errs, "a service is running on it") || version() != 1 {
			t.Errorf("%v: exit %d, %q, version %d", args, code, errs, version())
		}
	}
	// At the version it has, a running service hinders no command.
	if _, err := db.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, current)); err != nil {
		t.Fatal(err)
	}
	if code, _, errs := runCLI(home, "list"); code != 0 {
		t.Errorf("same version: exit %d, %q", code, errs)
	}
	if err := claim.Release(); err != nil {
		t.Fatal(err)
	}
}
