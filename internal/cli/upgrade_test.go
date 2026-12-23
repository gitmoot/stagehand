package cli

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/homelock"
)

// schemaVersion opens home's database beside stagehand and returns a getter
// and a setter for its schema version.
func schemaVersion(t *testing.T, home string) (get func() int, set func(int)) {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(home, "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	get = func() (v int) {
		t.Helper()
		if err := db.QueryRow(`PRAGMA user_version`).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	set = func(v int) {
		t.Helper()
		if _, err := db.Exec(fmt.Sprintf(`PRAGMA user_version = %d`, v)); err != nil {
			t.Fatal(err)
		}
	}
	return get, set
}

// A command of a newer binary must not upgrade the database under a process
// that runs stages: that process's own binary could not open it any more
// (#131).
func TestTheDatabaseIsNotUpgradedUnderARunningProcess131(t *testing.T) {
	for name, hold := range map[string]func(path string) (interface{ Release() error }, error){
		"a service": func(path string) (interface{ Release() error }, error) { return homelock.ClaimServe(path) },
		// Services before #109 made no claim file.
		"an old service": func(path string) (interface{ Release() error }, error) {
			return homelock.TryAcquire(path, homelock.ModeServe)
		},
		"a command": func(path string) (interface{ Release() error }, error) {
			return homelock.TryAcquire(path, homelock.ModeCLI)
		},
	} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			if code, _, errs := runCLI(home, "list"); code != 0 {
				t.Fatal(errs)
			}
			get, set := schemaVersion(t, home)
			held, err := hold(homelock.Path(home))
			if err != nil {
				t.Fatal(err)
			}
			if code, _, errs := runCLI(home, "list"); code != 0 {
				t.Errorf("same version: exit %d, %q", code, errs)
			}
			set(1)
			for _, args := range [][]string{{"list"}, {"serve", "--help"}, {"serve"}} {
				code, _, errs := runCLI(home, args...)
				if code != 1 || !strings.Contains(errs, "cannot be upgraded now: another stagehand process") || get() != 1 {
					t.Errorf("%v: exit %d, %q, version %d", args, code, errs, get())
				}
			}
			if err := held.Release(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A service that opened the database just before a newer binary upgraded it
// must not run stages on it.
func TestAServiceDoesNotRunOnAnUpgradedDatabase131(t *testing.T) {
	home := t.TempDir()
	file := filepath.Join(home, "p.yaml")
	if err := os.WriteFile(file, []byte("name: p\nstages:\n  - {id: a, cmd: 'true'}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code, _, errs := runCLI(home, "add", file, "--enable"); code != 0 {
		t.Fatal(errs)
	}
	get, set := schemaVersion(t, home)
	current := get()
	// Hold the lock, so that serve is past its open and waits.
	lock, err := homelock.TryAcquire(homelock.Path(home), homelock.ModeCLI)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		code int
		errs string
	}
	done := make(chan result, 1)
	go func() {
		code, _, errs := runCLI(home, "serve")
		done <- result{code, errs}
	}()
	for deadline := time.Now().Add(10 * time.Second); !homelock.ServeClaimed(homelock.Path(home)); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("serve did not claim the home")
		}
	}
	set(current + 1)
	if err := lock.Release(); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-done:
		if want := fmt.Sprintf("schema version to %d; this one needs %d", current+1, current); r.code != 1 || !strings.Contains(r.errs, want) {
			t.Errorf("exit %d, %q; want 1, %q", r.code, r.errs, want)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve runs on a database of another version")
	}
}

// A database upgraded between serve's open and its claim stops serve at once,
// before its listeners start, also while another command runs stages (#133).
func TestServeChecksTheSchemaOnceClaimed133(t *testing.T) {
	home := t.TempDir()
	a, err := open(context.Background(), home, "", io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	defer a.close()
	get, set := schemaVersion(t, home)
	set(get() + 1)
	lock, err := homelock.TryAcquire(homelock.Path(home), homelock.ModeCLI)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.serve(ctx, nil); err == nil || !strings.Contains(err.Error(), "schema version") {
		t.Errorf("serve: %v; want the schema refused", err)
	}
}

// A new version can refuse a spec that an older one stored. serve names each
// enabled pipeline this stops (#123).
func TestServeWarnsAboutSpecsThatNoLongerLoad123(t *testing.T) {
	home := t.TempDir()
	for name, enable := range map[string]bool{"broken-on": true, "broken-off": false, "good": true} {
		file := filepath.Join(t.TempDir(), "p.yaml")
		if err := os.WriteFile(file, []byte("name: "+name+"\nstages:\n  - {id: a, cmd: 'true'}\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		args := []string{"add", file}
		if enable {
			args = append(args, "--enable")
		}
		if code, _, errs := runCLI(home, args...); code != 0 {
			t.Fatal(errs)
		}
	}
	db, err := sql.Open("sqlite", filepath.Join(home, "stagehand.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`UPDATE pipelines SET spec_yaml = spec_yaml || 'no_such_key: 1' WHERE name LIKE 'broken-%'`); err != nil {
		t.Fatal(err)
	}
	log := startServe(t, home)
	waitLog(t, log, `stored spec does not load.*pipeline=broken-on`)
	time.Sleep(200 * time.Millisecond)
	raw, err := os.ReadFile(log)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(string(raw), "stored spec does not load"); n != 1 {
		t.Errorf("%d warnings, want only the one about broken-on:\n%s", n, raw)
	}
}
