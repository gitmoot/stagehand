package sandboxd

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// scriptedStreams answers each process request (Start or Connect, in arrival
// order) with the next step: "503", or a stream that starts the command,
// sends data on stdout, and then ends: "cut:" (EOF, no end event),
// "unavailable:" (a clean sandboxd shutdown), "unimplemented:" (a refusal
// after the start) or "end:" (exit 0). A request past the script gets
// not_found, which ends ExecAttached at once. It records when each request
// arrived and when its handler returned.
type scriptedStreams struct {
	mu       sync.Mutex
	steps    []string
	arrived  []time.Time
	finished []time.Time
}

func (s *scriptedStreams) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	io.Copy(io.Discard, r.Body)
	s.mu.Lock()
	s.arrived = append(s.arrived, time.Now())
	step := "not_found:"
	if len(s.steps) > 0 {
		step, s.steps = s.steps[0], s.steps[1:]
	}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.finished = append(s.finished, time.Now())
		s.mu.Unlock()
	}()
	if step == "503" {
		http.Error(w, "sandboxd is starting", http.StatusServiceUnavailable)
		return
	}
	kind, data, _ := strings.Cut(step, ":")
	w.Header().Set("Content-Type", connectJSON)
	frame := func(flag byte, v any) {
		b, _ := json.Marshal(v)
		hdr := make([]byte, 5)
		hdr[0] = flag
		binary.BigEndian.PutUint32(hdr[1:], uint32(len(b)))
		w.Write(hdr)
		w.Write(b)
		w.(http.Flusher).Flush()
	}
	if kind == "not_found" {
		frame(2, map[string]any{"error": map[string]string{"code": "not_found", "message": "script exhausted"}})
		return
	}
	frame(0, map[string]any{"event": map[string]any{"start": map[string]any{"pid": 7, "tag": "t"}}})
	frame(0, map[string]any{"event": map[string]any{"data": map[string]any{"stdout": []byte(data)}}})
	switch kind {
	case "unavailable", "unimplemented":
		frame(2, map[string]any{"error": map[string]string{"code": kind, "message": "refused"}})
	case "end":
		frame(0, map[string]any{"event": map[string]any{"end": map[string]any{"exitCode": 0, "exited": true}}})
		frame(2, map[string]any{})
	}
}

// gap is the pause between the end of answer i and the arrival of request i+1.
func (s *scriptedStreams) gap(i int) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.arrived[i+1].Sub(s.finished[i])
}

func runScript(t *testing.T, steps ...string) (*scriptedStreams, string, error) {
	t.Helper()
	s := &scriptedStreams{steps: steps}
	srv := httptest.NewServer(s)
	c := &Client{BaseURL: srv.URL}
	var out strings.Builder
	_, err := c.ExecAttached(context.Background(), Sandbox{ID: "sb"}, Process{Cmd: "/bin/true"},
		Attach{Tag: "t", Window: time.Minute, Wait: 50 * time.Millisecond}, &out, nil)
	srv.Close() // waits for every handler to record its finish
	return s, out.String(), err
}

// The pause before re-attaching starts at Attach.Wait and doubles while
// sandboxd stays away. A cut on a stream that had re-attached is a new cut
// (#100): its pauses start again at Attach.Wait, neither at zero (Connects
// to a down sandboxd with no pause) nor where the last cut's had grown to
// (#102).
func TestExecAttachedPausesStartAgainAfterEachAttachedCut102(t *testing.T) {
	s, out, err := runScript(t, "cut:a\n", "503", "503", "503", "unavailable:b\n", "503", "end:c\n")
	if err != nil || out != "a\nb\nc\n" {
		t.Fatalf("out %q, err %v", out, err)
	}
	if g := s.gap(3); g < 300*time.Millisecond {
		t.Errorf("third pause after the first cut %s, want it grown to about 400ms", g)
	}
	// The client may see the unavailable frame a little before the handler
	// returns, so the gap can read short of the 50ms pause; the last cut's
	// pauses had grown to 800ms, and 600ms leaves room for a loaded CI host.
	if g := s.gap(4); g < 25*time.Millisecond || g > 600*time.Millisecond {
		t.Errorf("first pause after the second cut %s, want about the 50ms first pause", g)
	}
}

// A tagged start that never reached sandboxd is a cut too; the pause before
// its first Connect is Attach.Wait, not zero.
func TestExecAttachedPausesBeforeTheFirstConnect102(t *testing.T) {
	s, out, err := runScript(t, "503", "end:a\n")
	if err != nil || out != "a\n" {
		t.Fatalf("out %q, err %v", out, err)
	}
	if g := s.gap(0); g < 40*time.Millisecond {
		t.Errorf("pause before the first Connect %s, want about 50ms", g)
	}
}

// Only a tagged start refused before the command started falls back to an
// untagged one (#104): an unimplemented end after a start event is an error,
// and the command is not run a second time.
func TestExecAttachedDoesNotRerunAStartedCommand104(t *testing.T) {
	s, out, err := runScript(t, "unimplemented:a\n", "end:b\n")
	if err == nil || !strings.Contains(err.Error(), "unimplemented") {
		t.Fatalf("err %v, want the unimplemented refusal", err)
	}
	if len(s.arrived) != 1 || out != "a\n" {
		t.Errorf("%d requests, out %q; want the one start only", len(s.arrived), out)
	}
}

// sandboxd forgets a command's output after Retention, so a window that long
// is no use (#107).
func TestAttachWindowStaysBelowRetention107(t *testing.T) {
	for in, want := range map[time.Duration]time.Duration{
		0: DefaultAttachWindow, time.Minute: time.Minute, Retention - 1: Retention - 1,
		Retention: DefaultAttachWindow, 2 * Retention: DefaultAttachWindow,
	} {
		if got := (Attach{Window: in}).window(); got != want {
			t.Errorf("window %s: %s, want %s", in, got, want)
		}
	}
}
