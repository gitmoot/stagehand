// Package sandboxd is a minimal client for sandboxd's strict
// ("gitmoot-strict") profile: create a Firecracker VM, upload files, run a
// command and stream its output, and destroy the VM.
//
// Wire format follows sandboxd's docs/compatibility.md and Gitmoot's client
// (internal/execbackend/e2b) at 1b124f60.
package sandboxd

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// guestPort is envd's port inside the VM, used for header routing.
const guestPort = "49983"

const connectJSON = "application/connect+json"

// Client talks to one sandboxd instance.
type Client struct {
	// BaseURL serves both the control API and the guest API (sandboxd runs
	// with -gateway-host matching its host).
	BaseURL string
	APIKey  string
	HTTP    *http.Client
}

func (c *Client) http() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

// Sandbox is a created VM.
type Sandbox struct {
	ID          string            `json:"sandboxID"`
	AccessToken string            `json:"envdAccessToken"`
	TemplateID  string            `json:"templateID"`
	Metadata    map[string]string `json:"metadata"`
}

// maxListPages bounds List so a misbehaving server cannot loop it forever.
const maxListPages = 100

// List returns every sandbox the instance knows. It fails rather than
// returning a partial list: only a complete listing proves a VM is gone.
func (c *Client) List(ctx context.Context) ([]Sandbox, error) {
	var out []Sandbox
	next := ""
	for range maxListPages {
		q := url.Values{"limit": {"100"}}
		if next != "" {
			q.Set("nextToken", next)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/v2/sandboxes?"+q.Encode(), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("X-API-Key", c.APIKey)
		resp, err := c.http().Do(req)
		if err != nil {
			return nil, fmt.Errorf("sandboxd list: %w", err)
		}
		raw, rerr := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
		resp.Body.Close()
		if rerr != nil {
			return nil, fmt.Errorf("sandboxd list: %w", rerr)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("sandboxd list: HTTP %d: %s", resp.StatusCode, truncate(raw))
		}
		var page []Sandbox
		if err := json.Unmarshal(raw, &page); err != nil {
			return nil, fmt.Errorf("sandboxd list: %w", err)
		}
		out = append(out, page...)
		next = resp.Header.Get("X-Next-Token")
		if next == "" {
			return out, nil
		}
	}
	return nil, errors.New("sandboxd list: too many pages")
}

// HTTPError is a definite HTTP answer from sandboxd. For create, a 4xx or a
// retryable refusal (StartedNothing) means no VM was allocated; anything else
// (any other 5xx, a transport error, a cut response) leaves the outcome
// unknown.
type HTTPError struct {
	Op     string
	Status int
	Body   string
	// Refusal is the X-Sandboxd-Refusal header: why sandboxd refused, such
	// as "draining" or "memory-floor".
	Refusal string
	// RetryAfter is the Retry-After header in seconds, or 0 when absent or
	// not a whole number of seconds.
	RetryAfter time.Duration
}

// StartedNothing reports a create refused for now with nothing started, so a
// create later may succeed: the instance is draining before a restart
// (gitmoot/sandboxd#98), its host is below its memory floor, no compatible
// worker is online (all checked before any VM exists), or every compatible
// worker is full (a 409, sandboxd v0.6.3 and later). Not one: a
// launch-failed refusal (a VM was started and failed), a state-unavailable
// one (the ledger itself failed), and a 409 without the capacity header,
// such as an owner-fence conflict, which retrying can never fix.
func (e *HTTPError) StartedNothing() bool {
	switch e.Status {
	case http.StatusServiceUnavailable:
		return e.Refusal == "draining" || e.Refusal == "memory-floor" || e.Refusal == "worker-unavailable"
	case http.StatusConflict:
		return e.Refusal == "capacity"
	}
	return false
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("sandboxd %s: HTTP %d: %s", e.Op, e.Status, e.Body)
}

// CreateRequest is a VM to create. Metadata must carry job_id (unique per
// VM), attempt (>= 1) and lifecycle_generation (>= 0).
type CreateRequest struct {
	TemplateID string
	Timeout    time.Duration
	Metadata   map[string]string
	// NoInternet asks for a VM that reaches only the host port. A server that
	// cannot do it should refuse; see NoInternet for what the VM really has.
	NoInternet bool
}

// Ping reports whether anything answers HTTP at BaseURL; any status will do.
// It starts nothing, so unlike a create that got no answer, its failure says
// for certain that there is no VM.
func (c *Client) Ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/health", nil)
	if err != nil {
		return err
	}
	resp, err := c.http().Do(req)
	if err != nil {
		return fmt.Errorf("sandboxd ping: %w", err)
	}
	return resp.Body.Close()
}

// Create starts a VM.
func (c *Client) Create(ctx context.Context, r CreateRequest) (Sandbox, error) {
	secs := int(r.Timeout / time.Second)
	if secs < 1 {
		secs = 1
	}
	create := map[string]any{
		"templateID": r.TemplateID, "timeout": secs, "autoPause": false, "secure": true, "metadata": r.Metadata,
	}
	if r.NoInternet {
		create["allow_internet_access"] = false
	}
	body, _ := json.Marshal(create)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/sandboxes", bytes.NewReader(body))
	if err != nil {
		return Sandbox{}, err
	}
	req.Header.Set("X-API-Key", c.APIKey)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http().Do(req)
	if err != nil {
		return Sandbox{}, fmt.Errorf("sandboxd create: %w", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		herr := &HTTPError{Op: "create", Status: resp.StatusCode, Body: truncate(raw), Refusal: resp.Header.Get("X-Sandboxd-Refusal")}
		if secs, err := strconv.Atoi(strings.TrimSpace(resp.Header.Get("Retry-After"))); err == nil && secs > 0 {
			herr.RetryAfter = time.Duration(secs) * time.Second
		}
		return Sandbox{}, herr
	}
	var sb Sandbox
	if err := json.Unmarshal(raw, &sb); err != nil || sb.ID == "" || sb.AccessToken == "" {
		return Sandbox{}, fmt.Errorf("sandboxd create: unexpected response %q", truncate(raw))
	}
	return sb, nil
}

// NoInternet asks the instance whether a VM is without internet. Only
// allowInternetAccess: false says so, spelled exactly like that: a server that
// does not know the field leaves it out.
func (c *Client) NoInternet(ctx context.Context, id string) (bool, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/sandboxes/"+url.PathEscape(id), nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("X-API-Key", c.APIKey)
	resp, err := c.http().Do(req)
	if err != nil {
		return false, fmt.Errorf("sandboxd get %s: %w", id, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return false, fmt.Errorf("sandboxd get %s: %w", id, err)
	}
	if resp.StatusCode != http.StatusOK {
		return false, &HTTPError{Op: "get", Status: resp.StatusCode, Body: truncate(raw)}
	}
	// A map, because a struct field also takes other spellings of its name.
	var vm map[string]any
	if err := json.Unmarshal(raw, &vm); err != nil || vm["sandboxID"] != id {
		return false, fmt.Errorf("sandboxd get %s: unexpected response %q", id, truncate(raw))
	}
	return vm["allowInternetAccess"] == false, nil
}

// Destroy deletes a VM. Deleting one that is already gone succeeds.
func (c *Client) Destroy(ctx context.Context, id string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.BaseURL+"/sandboxes/"+url.PathEscape(id), nil)
	if err != nil {
		return err
	}
	req.Header.Set("X-API-Key", c.APIKey)
	resp, err := c.http().Do(req)
	if err != nil {
		return fmt.Errorf("sandboxd destroy %s: %w", id, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNotFound {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("sandboxd destroy %s: HTTP %d: %s", id, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

func (c *Client) guest(req *http.Request, sb Sandbox) {
	req.Header.Set("X-Access-Token", sb.AccessToken)
	req.Header.Set("E2b-Sandbox-Id", sb.ID)
	req.Header.Set("E2b-Sandbox-Port", guestPort)
}

// Upload writes a file in the VM (path must be under /home/user). The parent
// directory must exist.
func (c *Client) Upload(ctx context.Context, sb Sandbox, path string, data []byte) error {
	q := url.Values{"path": {path}, "username": {"user"}}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+"/files?"+q.Encode(), bytes.NewReader(data))
	if err != nil {
		return err
	}
	c.guest(req, sb)
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Accept", "application/json")
	resp, err := c.http().Do(req)
	if err != nil {
		return fmt.Errorf("sandboxd upload %s: %w", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("sandboxd upload %s: HTTP %d: %s", path, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return nil
}

// Process is a command to run in the VM, as the guest user.
type Process struct {
	Cmd  string            `json:"cmd"`
	Args []string          `json:"args,omitempty"`
	Env  map[string]string `json:"envs,omitempty"`
	Dir  string            `json:"cwd,omitempty"`
}

// Exec runs a command and streams its output. It returns the exit code.
// Cancelling ctx makes sandboxd destroy the VM. A cut stream is an error
// (*CutError): an untagged command cannot be reached again.
func (c *Client) Exec(ctx context.Context, sb Sandbox, p Process, stdout, stderr io.Writer) (int, error) {
	var got received
	return c.start(ctx, sb, p, "", &got, stdout, stderr)
}

// Attach makes ExecAttached's command re-attachable (sandboxd v0.7.0,
// docs/compatibility.md "Re-attaching a strict process").
type Attach struct {
	// Tag names the command in the VM: 1-64 characters of [a-z0-9-].
	Tag string
	// Window is how long to keep re-attaching after each cut stream. Zero,
	// or Retention or more, means DefaultAttachWindow.
	Window time.Duration
	// Wait is the first pause before re-attaching; it doubles up to
	// maxAttachWait. Zero means one second.
	Wait time.Duration
	// Note, if set, is told what happened in a sentence: each cut stream,
	// or an image that cannot re-attach.
	Note func(string)
}

func (a Attach) window() time.Duration {
	if a.Window <= 0 || a.Window >= Retention {
		return DefaultAttachWindow
	}
	return a.Window
}

const maxAttachWait = 10 * time.Second

// Retention is how long sandboxd keeps a tagged command's output and exit
// code after its end event was written to a stream that may then have been
// cut (v0.7.0, docs/compatibility.md "Re-attaching a strict process").
const Retention = 10 * time.Minute

// DefaultAttachWindow is how long ExecAttached keeps re-attaching after a
// cut: long enough for sandboxd to restart, and short enough that a
// command that ended as its stream was cut is still kept.
const DefaultAttachWindow = Retention / 2

// ExecAttached is Exec for a command that survives its stream: it runs
// under a.Tag, and when its stream is cut without the command's end event
// (sandboxd restarting), it re-attaches with process.Process/Connect from
// the bytes already received on each stream, so output is neither lost nor
// repeated. Each cut gets a.Window to re-attach in: a stream that sandboxd
// attached (its start event arrived) starts the count again, so a stage
// survives any number of restarts. An image that cannot
// keep tagged commands (built before sandboxd v0.7.0) runs it untagged, as
// Exec does.
func (c *Client) ExecAttached(ctx context.Context, sb Sandbox, p Process, a Attach, stdout, stderr io.Writer) (int, error) {
	var got received
	code, err := c.start(ctx, sb, p, a.Tag, &got, stdout, stderr)
	if se := (*StreamError)(nil); errors.As(err, &se) && se.Code == "unimplemented" && !got.started {
		// Refused before the command started: nothing ran, so run it untagged.
		if a.Note != nil {
			a.Note("the sandbox image cannot re-attach a command (built before sandboxd v0.7.0); running it untagged")
		}
		return c.start(ctx, sb, p, "", &got, stdout, stderr)
	}
	first := a.Wait
	if first <= 0 {
		first = time.Second
	}
	window := a.window()
	var (
		deadline time.Time
		wait     = first
	)
	for {
		if cut := (*CutError)(nil); !errors.As(err, &cut) || ctx.Err() != nil {
			return code, err
		}
		if got.started {
			// This stream reached the command before it was cut: a new cut,
			// with its own window and pauses (#100).
			got.started, deadline, wait = false, time.Time{}, first
		}
		if deadline.IsZero() {
			deadline = time.Now().Add(window)
		} else if !time.Now().Before(deadline) {
			return 0, fmt.Errorf("%w; gave up re-attaching after %s", err, window)
		}
		if a.Note != nil {
			a.Note(fmt.Sprintf("%v; re-attaching from stdout byte %d, stderr byte %d", err, got.stdout, got.stderr))
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return 0, err
		case <-t.C:
		}
		wait = min(wait*2, maxAttachWait)
		code, err = c.connect(ctx, sb, a.Tag, &got, stdout, stderr)
	}
}

// received counts the output bytes delivered so far on each stream, over
// every stream of one command. started is set when a stream reaches the
// command (its start event arrived); ExecAttached clears it.
type received struct {
	stdout, stderr int64
	started        bool
}

// CutError is a stream that ended without the command's end event: the
// command may still run (sandboxd went away), and a tagged one can be
// re-attached.
type CutError struct{ Err error }

func (e *CutError) Error() string { return "sandboxd exec: stream cut: " + e.Err.Error() }
func (e *CutError) Unwrap() error { return e.Err }

// StreamError is the error code a stream ended with, such as not_found or
// unavailable.
type StreamError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (e *StreamError) Error() string { return e.Code + ": " + e.Message }

func (c *Client) start(ctx context.Context, sb Sandbox, p Process, tag string, got *received, stdout, stderr io.Writer) (int, error) {
	body := map[string]any{"process": p, "stdin": false}
	if tag != "" {
		body["tag"] = tag
	}
	return c.stream(ctx, sb, "/process.Process/Start", body, tag != "", got, stdout, stderr)
}

func (c *Client) connect(ctx context.Context, sb Sandbox, tag string, got *received, stdout, stderr io.Writer) (int, error) {
	body := map[string]any{"process": map[string]string{"tag": tag}, "stdoutOffset": got.stdout, "stderrOffset": got.stderr}
	return c.stream(ctx, sb, "/process.Process/Connect", body, true, got, stdout, stderr)
}

// stream sends one Connect-JSON request and reads the process stream it
// answers. For a re-attachable request (a tagged Start, or Connect), not
// reaching sandboxd at all, or a 502/503/504 from it, is a cut too: the
// daemon may be restarting, and a Connect that finds no such command
// answers not_found.
func (c *Client) stream(ctx context.Context, sb Sandbox, route string, body any, reattachable bool, got *received, stdout, stderr io.Writer) (int, error) {
	payload, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	frame := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(frame[1:5], uint32(len(payload)))
	copy(frame[5:], payload)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+route, bytes.NewReader(frame))
	if err != nil {
		return 0, err
	}
	c.guest(req, sb)
	req.ContentLength = int64(len(frame))
	req.Header.Set("Content-Type", connectJSON)
	req.Header.Set("Accept", connectJSON)
	req.Header.Set("Connect-Protocol-Version", "1")
	resp, err := c.http().Do(req)
	if err != nil {
		err = fmt.Errorf("sandboxd exec: %w", err)
		if reattachable && ctx.Err() == nil {
			return 0, &CutError{err}
		}
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		err := fmt.Errorf("sandboxd exec: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
		switch resp.StatusCode {
		case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			if reattachable {
				return 0, &CutError{err}
			}
		}
		return 0, err
	}
	return readStream(resp.Body, got, stdout, stderr)
}

type streamEvent struct {
	Event struct {
		Start *struct {
			PID int `json:"pid"`
		} `json:"start"`
		Data *struct {
			Stdout []byte `json:"stdout"`
			Stderr []byte `json:"stderr"`
		} `json:"data"`
		End *struct {
			ExitCode int    `json:"exitCode"`
			Exited   bool   `json:"exited"`
			Status   string `json:"status"`
			Error    string `json:"error"`
		} `json:"end"`
		Keepalive *struct{} `json:"keepalive"`
	} `json:"event"`
}

// readStream reads a process stream to its end. It reports a stream that
// ends without the process's end event as a *CutError, and counts the
// output bytes it delivers in got.
func readStream(r io.Reader, got *received, stdout, stderr io.Writer) (int, error) {
	var (
		exitCode int
		ended    bool
		header   [5]byte
	)
	for {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return 0, &CutError{errors.New("ended without a terminal frame")}
			}
			return 0, &CutError{fmt.Errorf("read stream: %w", err)}
		}
		flag, n := header[0], binary.BigEndian.Uint32(header[1:])
		if n > 64<<20 {
			return 0, fmt.Errorf("sandboxd exec: frame of %d bytes", n)
		}
		data := make([]byte, n)
		if _, err := io.ReadFull(r, data); err != nil {
			return 0, &CutError{fmt.Errorf("read frame: %w", err)}
		}
		if flag&1 != 0 {
			return 0, errors.New("sandboxd exec: compressed frames are not supported")
		}
		if flag&2 != 0 { // end of stream
			if d := strings.TrimSpace(string(data)); d != "" && d != "{}" {
				var end struct {
					Error *StreamError `json:"error"`
				}
				if json.Unmarshal(data, &end) != nil || end.Error == nil || end.Error.Code == "" {
					return 0, fmt.Errorf("sandboxd exec: %s", truncate(data))
				}
				if end.Error.Code == "unavailable" {
					return 0, &CutError{end.Error}
				}
				return 0, fmt.Errorf("sandboxd exec: %w", end.Error)
			}
			if !ended {
				return 0, &CutError{errors.New("ended without a process result")}
			}
			return exitCode, nil
		}
		var ev streamEvent
		if err := json.Unmarshal(data, &ev); err != nil {
			return 0, fmt.Errorf("sandboxd exec: decode event: %w", err)
		}
		switch e := ev.Event; {
		case e.Start != nil:
			got.started = true
		case e.Data != nil:
			if len(e.Data.Stdout) > 0 {
				if _, err := stdout.Write(e.Data.Stdout); err != nil {
					return 0, err
				}
				got.stdout += int64(len(e.Data.Stdout))
			}
			if len(e.Data.Stderr) > 0 {
				if stderr != nil {
					_, _ = stderr.Write(e.Data.Stderr)
				}
				got.stderr += int64(len(e.Data.Stderr))
			}
		case e.End != nil:
			if !e.End.Exited {
				return 0, errors.New("sandboxd exec: process end not confirmed")
			}
			if e.End.Error != "" && e.End.ExitCode == 0 {
				return 0, fmt.Errorf("sandboxd exec: %s", e.End.Error)
			}
			ended, exitCode = true, e.End.ExitCode
		}
	}
}

func truncate(b []byte) string {
	s := strings.TrimSpace(string(b))
	if len(s) > 300 {
		s = s[:300] + "…"
	}
	return s
}
