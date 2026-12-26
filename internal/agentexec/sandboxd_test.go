package agentexec

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gitmoot/stagehand/internal/modelgw"
	"github.com/gitmoot/stagehand/internal/sandboxd"
	"github.com/gitmoot/stagehand/internal/stage"
)

// fakeSandboxd implements the strict-profile routes stagehand uses and keeps
// a live inventory. Exec of the configured omp path replays stdout lines; it
// can hang until the client goes away.
type fakeSandboxd struct {
	t        *testing.T
	mu       sync.Mutex
	created  []map[string]any
	live     map[string]string // sandbox id -> job_id
	uploads  map[string]string
	execs    []map[string]any
	deleted  []string
	ompLines []string
	ompHang  bool
	ompExit  int
	// deleteFails makes the next N DELETEs answer 503 and keep the VM.
	deleteFails int
	// truncateCreate allocates the VM but cuts the create response.
	truncateCreate bool
	// createDelay allocates only after this long, even if the client left.
	createDelay time.Duration
	// refuse, if set, answers every create with these headers and status
	// and allocates nothing.
	refuse       map[string]string
	refuseStatus int
	// ompHook, if set, runs when omp starts, with the env it was given.
	ompHook func(env map[string]any)
	nextID  int
	// ompStderr, if set, is omp's first output, on stderr.
	ompStderr string
	// cuts[i], if set, cuts the i-th omp stream (0 is Start, then each
	// Connect that streams) after the given count of output chunks of the
	// whole run, ending it without an end event (EOF, or the unavailable
	// code of a clean sandboxd shutdown).
	cuts []fakeCut
	// untaggable answers a tagged Start with unimplemented (an image built
	// before sandboxd v0.7.0).
	untaggable bool
	// connectFails answers the next Connects in turn: "503" (sandboxd still
	// down), "drop" (connection closed, no answer), or a Connect error code.
	connectFails []string
	// attachedFor, if set, keeps each Connect stream open this long before
	// it serves output, so a later cut comes well after the first one.
	attachedFor time.Duration
	tags        []string   // the tag of each omp Start ("" if untagged)
	connects    [][2]int64 // stdout and stderr offsets of each Connect
	ompStreams  int        // omp streams served (Start and Connect)
	// internet is the value GET /sandboxes/{id} gives allowInternetAccess, as
	// JSON; "" leaves the field out. getBody, if set, is its whole answer, and
	// getStatus an error instead.
	internet  string
	getBody   string
	getStatus int
}

type fakeCut struct {
	after       int
	unavailable bool
}

func (f *fakeSandboxd) liveCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.live)
}

func (f *fakeSandboxd) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /sandboxes", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-API-Key") != "key" {
			http.Error(w, "no", 401)
			return
		}
		var body map[string]any
		json.NewDecoder(r.Body).Decode(&body)
		meta := body["metadata"].(map[string]any)
		f.mu.Lock()
		delay, refuse, status := f.createDelay, f.refuse, f.refuseStatus
		f.mu.Unlock()
		if refuse != nil {
			for k, v := range refuse {
				w.Header().Set(k, v)
			}
			http.Error(w, "refused", status)
			return
		}
		time.Sleep(delay)
		f.mu.Lock()
		f.created = append(f.created, body)
		id := "sandboxd-abc"
		if f.nextID > 0 {
			id = fmt.Sprintf("sandboxd-%d", f.nextID)
		}
		f.nextID++
		f.live[id] = meta["job_id"].(string)
		truncate := f.truncateCreate
		f.mu.Unlock()
		w.WriteHeader(201)
		if truncate {
			w.Write([]byte(`{"sandboxID":"sandboxd-a`))
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"sandboxID": id, "envdAccessToken": "tok", "templateID": body["templateID"]})
	})
	mux.HandleFunc("GET /v2/sandboxes", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		out := []map[string]any{}
		for id, job := range f.live {
			out = append(out, map[string]any{"sandboxID": id, "metadata": map[string]string{"job_id": job}})
		}
		f.mu.Unlock()
		json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("GET /sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.getStatus != 0 {
			http.Error(w, "no", f.getStatus)
			return
		}
		if f.getBody != "" {
			fmt.Fprint(w, f.getBody)
			return
		}
		body := map[string]any{"sandboxID": r.PathValue("id")}
		if f.internet != "" {
			body["allowInternetAccess"] = json.RawMessage(f.internet)
		}
		json.NewEncoder(w).Encode(body)
	})
	mux.HandleFunc("DELETE /sandboxes/{id}", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.deleted = append(f.deleted, r.PathValue("id"))
		if f.deleteFails > 0 {
			f.deleteFails--
			http.Error(w, "uncertain destroy", http.StatusServiceUnavailable)
			return
		}
		delete(f.live, r.PathValue("id"))
		w.WriteHeader(204)
	})
	mux.HandleFunc("POST /files", func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		_, known := f.live[r.Header.Get("E2b-Sandbox-Id")]
		f.mu.Unlock()
		if r.Header.Get("X-Access-Token") != "tok" || !known {
			http.Error(w, "no", 401)
			return
		}
		data, _ := io.ReadAll(r.Body)
		f.mu.Lock()
		f.uploads[r.URL.Query().Get("path")] = string(data)
		f.mu.Unlock()
		w.Write([]byte("{}"))
	})
	mux.HandleFunc("POST /process.Process/Start", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req struct {
			Process map[string]any `json:"process"`
			Tag     string         `json:"tag"`
		}
		json.Unmarshal(raw[5:], &req)
		f.mu.Lock()
		f.execs = append(f.execs, req.Process)
		omp := req.Process["cmd"] == "/opt/omp"
		if omp {
			f.tags = append(f.tags, req.Tag)
		}
		untaggable := f.untaggable
		f.mu.Unlock()
		frame := connectFrames(w)
		if req.Tag != "" && untaggable {
			frame(2, map[string]any{"error": map[string]string{"code": "unimplemented", "message": "image cannot keep tagged commands"}})
			return
		}
		frame(0, map[string]any{"event": map[string]any{"start": map[string]any{"pid": 7}}})
		if !omp {
			frame(0, map[string]any{"event": map[string]any{"end": map[string]any{"exitCode": 0, "exited": true}}})
			frame(2, map[string]any{})
			return
		}
		if f.ompHook != nil {
			env, _ := req.Process["envs"].(map[string]any)
			f.ompHook(env)
		}
		f.serveOmp(w, r, frame, 0, 0)
	})
	mux.HandleFunc("POST /process.Process/Connect", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var req struct {
			Process struct {
				Tag string `json:"tag"`
			} `json:"process"`
			StdoutOffset int64 `json:"stdoutOffset"`
			StderrOffset int64 `json:"stderrOffset"`
		}
		json.Unmarshal(raw[5:], &req)
		f.mu.Lock()
		f.connects = append(f.connects, [2]int64{req.StdoutOffset, req.StderrOffset})
		fail := ""
		if len(f.connectFails) > 0 {
			fail, f.connectFails = f.connectFails[0], f.connectFails[1:]
		}
		known := len(f.tags) > 0 && f.tags[len(f.tags)-1] == req.Process.Tag
		f.mu.Unlock()
		switch fail {
		case "":
		case "503":
			http.Error(w, "sandboxd is starting", http.StatusServiceUnavailable)
			return
		case "drop":
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()
			return
		default:
			connectFrames(w)(2, map[string]any{"error": map[string]string{"code": fail, "message": "refused"}})
			return
		}
		frame := connectFrames(w)
		if !known {
			frame(2, map[string]any{"error": map[string]string{"code": "not_found", "message": "no command with this tag"}})
			return
		}
		frame(0, map[string]any{"event": map[string]any{"start": map[string]any{"pid": 7, "tag": req.Process.Tag}}})
		time.Sleep(f.attachedFor)
		f.serveOmp(w, r, frame, req.StdoutOffset, req.StderrOffset)
	})
	return mux
}

// connectFrames writes Connect-JSON frames to w.
func connectFrames(w http.ResponseWriter) func(flag byte, v any) {
	w.Header().Set("Content-Type", "application/connect+json")
	return func(flag byte, v any) {
		b, _ := json.Marshal(v)
		hdr := make([]byte, 5)
		hdr[0] = flag
		binary.BigEndian.PutUint32(hdr[1:], uint32(len(b)))
		w.Write(hdr)
		w.Write(b)
		w.(http.Flusher).Flush()
	}
}

// serveOmp streams omp's output after the given per-stream byte offsets,
// then its end, unless this stream is cut or omp hangs.
func (f *fakeSandboxd) serveOmp(w http.ResponseWriter, r *http.Request, frame func(byte, any), stdoutOff, stderrOff int64) {
	type chunk struct {
		stream string
		data   string
	}
	var chunks []chunk
	if f.ompStderr != "" {
		chunks = append(chunks, chunk{"stderr", f.ompStderr})
	}
	for _, l := range f.ompLines {
		// Split each line across two data events to exercise line joining.
		half := len(l) / 2
		chunks = append(chunks, chunk{"stdout", l[:half]}, chunk{"stdout", l[half:] + "\n"})
	}
	f.mu.Lock()
	n := f.ompStreams
	f.ompStreams++
	var cut *fakeCut
	if n < len(f.cuts) {
		cut = &f.cuts[n]
	}
	f.mu.Unlock()
	pos := map[string]int64{}
	off := map[string]int64{"stdout": stdoutOff, "stderr": stderrOff}
	for i, c := range chunks {
		start := pos[c.stream]
		pos[c.stream] += int64(len(c.data))
		if pos[c.stream] > off[c.stream] {
			data := c.data[max(off[c.stream]-start, 0):]
			frame(0, map[string]any{"event": map[string]any{"data": map[string]any{c.stream: []byte(data)}}})
		}
		if cut != nil && i+1 == cut.after {
			if cut.unavailable {
				frame(2, map[string]any{"error": map[string]string{"code": "unavailable", "message": "sandboxd is shutting down; sandbox kept; re-attach with process.Process/Connect"}})
			}
			return
		}
	}
	if pos["stdout"] < stdoutOff || pos["stderr"] < stderrOff {
		frame(2, map[string]any{"error": map[string]string{"code": "out_of_range", "message": "an offset is past the output the process wrote"}})
		return
	}
	if f.ompHang {
		<-r.Context().Done()
		return
	}
	frame(0, map[string]any{"event": map[string]any{"end": map[string]any{"exitCode": f.ompExit, "exited": true}}})
	frame(2, map[string]any{})
}

func newFake(t *testing.T) (*fakeSandboxd, Sandboxd, string) {
	t.Helper()
	f := &fakeSandboxd{t: t, uploads: map[string]string{}, live: map[string]string{}}
	srv := httptest.NewServer(f.handler())
	t.Cleanup(srv.Close)
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	addr := ln.Addr().String()
	ln.Close()
	gw, err := modelgw.NewGateway(addr, "http://127.0.0.1:1", nil)
	if err != nil {
		t.Fatal(err)
	}
	be := Sandboxd{
		Client:          &sandboxd.Client{BaseURL: srv.URL, APIKey: "key"},
		Template:        "stagehand-omp-strict",
		GuestOmp:        "/opt/omp",
		MaxTTL:          time.Hour,
		Gateway:         gw,
		GuestGatewayURL: "http://10.0.2.2:43293",
	}
	return f, be, addr
}

// recorder captures Track/Release like the engine's pending-cleanup table.
type recorder struct {
	mu      sync.Mutex
	tracked []string
	pending map[string]bool
}

func (r *recorder) attach(job *stage.Job) {
	r.pending = map[string]bool{}
	job.Track = func(res string) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.tracked = append(r.tracked, res)
		r.pending[res] = true
		return nil
	}
	job.Release = func(res string) {
		r.mu.Lock()
		defer r.mu.Unlock()
		delete(r.pending, res)
	}
}

func TestSandboxdRunsOmpInAFreshVMAndDestroysIt(t *testing.T) {
	f, be, _ := newFake(t)
	f.ompLines = []string{msg(`{"ok":true}`, 0.1), end}
	job := newJob(t, 1)
	var rec recorder
	rec.attach(&job)
	res := Executor{Backend: be}.Execute(context.Background(), job)
	if res.Outcome != stage.Succeeded {
		t.Fatalf("%+v", res)
	}
	meta := f.created[0]["metadata"].(map[string]any)
	job_id := meta["job_id"].(string)
	if len(rec.tracked) != 2 || !strings.HasPrefix(rec.tracked[0], "sandboxd-job:"+job_id+"@") || rec.tracked[1] != "sandboxd-job:"+job_id {
		t.Errorf("tracked %v, want the job id recorded before create, then as known", rec.tracked)
	}
	if len(rec.pending) != 0 {
		t.Errorf("pending %v after a confirmed destroy", rec.pending)
	}
	if f.uploads["/home/user/work/rows.json"] != `[{"id":1}]` {
		t.Errorf("uploads %v", f.uploads)
	}
	if f.liveCount() != 0 {
		t.Error("VM left running")
	}
	meta = f.created[0]["metadata"].(map[string]any)
	if !strings.HasPrefix(meta["job_id"].(string), "stagehand-") || meta["attempt"] != "1" || f.created[0]["secure"] != true {
		t.Errorf("create body %v", f.created[0])
	}
	ompExec := f.execs[len(f.execs)-1]
	env := ompExec["envs"].(map[string]any)
	if env["ANTHROPIC_BASE_URL"] != "http://10.0.2.2:43293" || !strings.HasPrefix(env["ANTHROPIC_API_KEY"].(string), "sh-run-") {
		t.Errorf("omp env %v", env)
	}
	for k := range env {
		if strings.Contains(k, "OAUTH") || k == "OPENAI_API_KEY" {
			t.Errorf("unexpected credential variable %s in the VM", k)
		}
	}
}

// A non-anthropic model has no URL or credential in the VM unless stagehand
// routes its provider through the run gateway: models.yml in the agent dir
// names the provider pi-native at the gateway, and its apiKey names the
// variable holding the attempt's token, never the token itself. An anthropic
// model, a bare id or a role gets no models.yml.
func TestSandboxdRoutesANonAnthropicModelThroughTheGateway(t *testing.T) {
	for _, tc := range []struct {
		model, provider string
	}{
		{"openai-codex/gpt-6.3-astra", "openai-codex"},
		{"anthropic/claude-opus-5-5", ""},
		{"", ""},
		{"@smol", ""},
		{"pi/smol", ""},
	} {
		t.Run(tc.model, func(t *testing.T) {
			f, be, _ := newFake(t)
			f.ompLines = []string{msg(`{"ok":true}`, 0.1), end}
			job := newJob(t, 1)
			job.Stage.Model = tc.model
			if res := (Executor{Backend: be}).Execute(context.Background(), job); res.Outcome != stage.Succeeded {
				t.Fatalf("%+v", res)
			}
			env := f.execs[len(f.execs)-1]["envs"].(map[string]any)
			models, uploaded := f.uploads["/home/user/.stagehand/agent/models.yml"]
			if tc.provider == "" {
				if uploaded {
					t.Fatalf("models.yml %q for model %q; want none", models, tc.model)
				}
				return
			}
			want := "providers:\n  " + tc.provider + ":\n    transport: pi-native\n    baseUrl: http://10.0.2.2:43293\n    apiKey: ANTHROPIC_API_KEY\n"
			if models != want {
				t.Errorf("models.yml = %q, want %q", models, want)
			}
			if token, _ := env["ANTHROPIC_API_KEY"].(string); !strings.HasPrefix(token, "sh-run-") {
				t.Errorf("ANTHROPIC_API_KEY = %q, want the attempt's token", token)
			}
			if strings.Contains(models, "sh-run-") {
				t.Error("the token was written into models.yml")
			}
		})
	}
}

// A provider id that cannot be written into models.yml as is fails the
// attempt before any VM is created.
func TestSandboxdRefusesAProviderItCannotRoute(t *testing.T) {
	f, be, _ := newFake(t)
	job := newJob(t, 1)
	job.Stage.Model = "evil: {x}/m"
	res := (Executor{Backend: be}).Execute(context.Background(), job)
	if res.Outcome == stage.Succeeded || !strings.Contains(res.Summary, "cannot be routed") {
		t.Fatalf("%+v, want a refusal naming the provider", res)
	}
	if len(f.created) != 0 {
		t.Errorf("created %v, want no VM", f.created)
	}
}

func TestSandboxdOverBudgetDestroysVM(t *testing.T) {
	f, be, addr := newFake(t)
	f.ompLines = []string{msg("step", 0.6), msg("step", 0.6)}
	f.ompHang = true
	job := newJob(t, 0.5)
	results := make(chan stage.Result, 1)
	go func() { results <- Executor{Backend: be}.Execute(context.Background(), job) }()
	var res stage.Result
	select {
	case res = <-results:
	case <-time.After(10 * time.Second):
		t.Fatal("over-budget run did not stop")
	}
	if res.Outcome != stage.Failed || !strings.Contains(res.Summary, "over budget") {
		t.Fatalf("%+v", res)
	}
	f.mu.Lock()
	deleted := slices.Clone(f.deleted)
	f.mu.Unlock()
	if len(deleted) != 1 {
		t.Errorf("deleted %v, want the VM destroyed", deleted)
	}
	// The run gateway closes with the stage.
	if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		c.Close()
		t.Error("run gateway still listening after the stage ended")
	}
}

// A DELETE that sandboxd answers with 503 leaves the VM: the record must stay
// pending, even though the stage succeeded, and a later Cleanup destroys it.
func TestSandboxdUnconfirmedDestroyStaysPending(t *testing.T) {
	f, be, _ := newFake(t)
	f.ompLines = []string{msg(`{"ok":true}`, 0.1), end}
	f.deleteFails = 1
	job := newJob(t, 1)
	var rec recorder
	rec.attach(&job)
	if res := (Executor{Backend: be}).Execute(context.Background(), job); res.Outcome != stage.Succeeded {
		t.Fatalf("%+v", res)
	}
	if f.liveCount() != 1 || len(rec.pending) != 1 {
		t.Fatalf("live %d, pending %v; want the VM alive and its record pending", f.liveCount(), rec.pending)
	}
	done, err := be.Cleanup(context.Background(), rec.tracked[len(rec.tracked)-1])
	if err != nil || !done || f.liveCount() != 0 {
		t.Fatalf("retry: done=%v err=%v live=%d", done, err, f.liveCount())
	}
}

// If the create response is lost, the VM still exists; it carries the job id
// recorded before the request, so the attempt's own cleanup finds it. The
// record stays pending: with the outcome unknown, another VM could still
// appear until the settle time.
func TestSandboxdAmbiguousCreateIsCleanedUp(t *testing.T) {
	f, be, _ := newFake(t)
	f.truncateCreate = true
	job := newJob(t, 1)
	var rec recorder
	rec.attach(&job)
	res := Executor{Backend: be}.Execute(context.Background(), job)
	if res.Outcome != stage.Failed {
		t.Fatalf("%+v", res)
	}
	if len(rec.tracked) != 1 || !strings.Contains(rec.tracked[0], "@") {
		t.Fatalf("tracked %v; the job id and settle time must be recorded before create", rec.tracked)
	}
	if f.liveCount() != 0 {
		t.Errorf("live %d; the allocated VM must be found and destroyed", f.liveCount())
	}
	if !rec.pending[rec.tracked[0]] {
		t.Errorf("record released while the create outcome is unknown")
	}
}

// A create sandboxd refused with nothing started (draining before a restart,
// gitmoot/sandboxd#98; below its memory floor; no worker online; every worker
// full) is deferred for sandboxd's Retry-After (kept within bounds, 30s
// without one), not failed, and its record is released at once because the
// outcome is definite. Any other 503 stays an ordinary failure with the
// outcome unknown, and any other 409 (an owner-fence conflict) a definite
// failure.
func TestSandboxdRefusedCreateDefersTheAttempt(t *testing.T) {
	const unavailable, conflict = http.StatusServiceUnavailable, http.StatusConflict
	for _, tc := range []struct {
		name    string
		status  int
		headers map[string]string
		want    stage.Outcome
		after   time.Duration
	}{
		{"retry-after", unavailable, map[string]string{"X-Sandboxd-Refusal": "draining", "Retry-After": "30"}, stage.Deferred, 30 * time.Second},
		{"no retry-after", unavailable, map[string]string{"X-Sandboxd-Refusal": "draining"}, stage.Deferred, 30 * time.Second},
		{"tiny retry-after", unavailable, map[string]string{"X-Sandboxd-Refusal": "draining", "Retry-After": "1"}, stage.Deferred, 5 * time.Second},
		{"huge retry-after", unavailable, map[string]string{"X-Sandboxd-Refusal": "draining", "Retry-After": "86400"}, stage.Deferred, 5 * time.Minute},
		{"date retry-after", unavailable, map[string]string{"X-Sandboxd-Refusal": "draining", "Retry-After": "Wed, 21 Oct 2026 07:28:00 GMT"}, stage.Deferred, 30 * time.Second},
		{"memory floor", unavailable, map[string]string{"X-Sandboxd-Refusal": "memory-floor"}, stage.Deferred, 30 * time.Second},
		{"worker unavailable", unavailable, map[string]string{"X-Sandboxd-Refusal": "worker-unavailable"}, stage.Deferred, 30 * time.Second},
		{"capacity", conflict, map[string]string{"X-Sandboxd-Refusal": "capacity"}, stage.Deferred, 30 * time.Second},
		{"capacity on a 503", unavailable, map[string]string{"X-Sandboxd-Refusal": "capacity"}, stage.Failed, 0},
		{"draining on a 409", conflict, map[string]string{"X-Sandboxd-Refusal": "draining"}, stage.Failed, 0},
		{"owner conflict", conflict, map[string]string{"Retry-After": "30"}, stage.Failed, 0},
		{"launch failed", unavailable, map[string]string{"X-Sandboxd-Refusal": "launch-failed", "Retry-After": "30"}, stage.Failed, 0},
		{"state unavailable", unavailable, map[string]string{"X-Sandboxd-Refusal": "state-unavailable", "Retry-After": "30"}, stage.Failed, 0},
		{"no refusal", unavailable, map[string]string{"Retry-After": "30"}, stage.Failed, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, be, _ := newFake(t)
			f.refuse, f.refuseStatus = tc.headers, tc.status
			job := newJob(t, 1)
			var rec recorder
			rec.attach(&job)
			res := Executor{Backend: be}.Execute(context.Background(), job)
			if res.Outcome != tc.want || res.RetryAfter != tc.after {
				t.Fatalf("outcome %s retry after %s (%s); want %s after %s", res.Outcome, res.RetryAfter, res.Summary, tc.want, tc.after)
			}
			pending := 0
			for _, p := range rec.pending {
				if p {
					pending++
				}
			}
			// A 4xx is definite too, so only an unknown-outcome 5xx keeps
			// the record for the sweep.
			definite := tc.want == stage.Deferred || tc.status < 500
			if wantPending := map[bool]int{true: 0, false: 1}[definite]; pending != wantPending {
				t.Errorf("%d records pending, want %d", pending, wantPending)
			}
		})
	}
}

// sandboxd does not answer (#112): nothing listens, or a tunnel accepts and
// hangs up because the host behind it is down. No VM can have started, so the
// attempt is deferred with no record to clean up, and one made once sandboxd
// is back runs.
func TestSandboxdNotAnsweringDefersTheAttempt(t *testing.T) {
	for _, tc := range []struct {
		name string
		down func(be *Sandboxd, handler http.Handler) (up func())
	}{
		{"nothing listens", func(be *Sandboxd, _ http.Handler) func() {
			live := be.Client
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			be.Client = &sandboxd.Client{BaseURL: "http://" + ln.Addr().String(), APIKey: "key"}
			ln.Close()
			return func() { be.Client = live }
		}},
		{"tunnel hangs up", func(be *Sandboxd, handler http.Handler) func() {
			var up atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !up.Load() {
					panic(http.ErrAbortHandler)
				}
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			be.Client = &sandboxd.Client{BaseURL: srv.URL, APIKey: "key"}
			return func() { up.Store(true) }
		}},
		{"tunnel stays silent", func(be *Sandboxd, _ http.Handler) func() {
			live := be.Client
			ln, err := net.Listen("tcp", "127.0.0.1:0") // the kernel accepts, nobody answers
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { ln.Close() })
			be.Client = &sandboxd.Client{BaseURL: "http://" + ln.Addr().String(), APIKey: "key"}
			be.pingWindow = 50 * time.Millisecond
			return func() { be.Client, be.pingWindow = live, 0 }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, be, _ := newFake(t)
			f.ompLines = []string{msg(`{"ok":true}`, 0.1), end}
			up := tc.down(&be, f.handler())
			job := newJob(t, 1)
			var rec recorder
			rec.attach(&job)
			res := Executor{Backend: be}.Execute(context.Background(), job)
			if res.Outcome != stage.Deferred || res.RetryAfter != refusedRetryDefault {
				t.Fatalf("outcome %s retry after %s (%s); want deferred after %s", res.Outcome, res.RetryAfter, res.Summary, refusedRetryDefault)
			}
			if len(rec.tracked) != 0 {
				t.Errorf("tracked %v; no VM was asked for", rec.tracked)
			}
			up()
			if res := (Executor{Backend: be}).Execute(context.Background(), job); res.Outcome != stage.Succeeded {
				t.Errorf("once sandboxd answers: %s (%s)", res.Outcome, res.Summary)
			}
		})
	}
}

// sandboxd finishes allocating after the client gave up: the record must
// survive the attempt so a later sweep destroys the late VM.
func TestSandboxdLateAllocationIsCaughtBySweep(t *testing.T) {
	f, be, _ := newFake(t)
	f.createDelay = 400 * time.Millisecond
	job := newJob(t, 1)
	var rec recorder
	rec.attach(&job)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if res := (Executor{Backend: be}).Execute(ctx, job); res.Outcome != stage.Failed {
		t.Fatalf("%+v", res)
	}
	resource := rec.tracked[0]
	if !rec.pending[resource] {
		t.Fatal("record released although the create was still in flight")
	}
	deadline := time.Now().Add(5 * time.Second)
	for f.liveCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if f.liveCount() != 1 {
		t.Fatal("fake never allocated the late VM")
	}
	done, err := be.Cleanup(context.Background(), resource)
	if err != nil || done || f.liveCount() != 0 {
		t.Fatalf("sweep before settle: done=%v err=%v live=%d; want the VM destroyed and the record kept", done, err, f.liveCount())
	}
	jobID := strings.TrimPrefix(resource[:strings.Index(resource, "@")], "sandboxd-job:")
	if done, err := be.Cleanup(context.Background(), "sandboxd-job:"+jobID+"@1"); !done || err != nil {
		t.Errorf("sweep after settle: done=%v err=%v", done, err)
	}
}

func TestSandboxdCleanupIgnoresOtherResources(t *testing.T) {
	f, be, _ := newFake(t)
	f.live["sandboxd-other"] = "someone-else"
	f.live["sandboxd-old"] = "stagehand-old"
	if done, err := be.Cleanup(context.Background(), "process:123@4"); done || err != nil {
		t.Errorf("process resource: done=%v err=%v", done, err)
	}
	if done, err := be.Cleanup(context.Background(), "sandboxd-job:stagehand-old"); !done || err != nil {
		t.Errorf("done=%v err=%v", done, err)
	}
	if !slices.Equal(f.deleted, []string{"sandboxd-old"}) {
		t.Errorf("deleted %v; must touch only the recorded job's VM", f.deleted)
	}
}

func TestSandboxdStopsAnAttemptOverMaxCalls119(t *testing.T) {
	for _, c := range []struct {
		name     string
		maxCalls *int
		statuses []int
		outcome  stage.Outcome
		summary  string
	}{
		{"one call too many", ptr(2), []int{200, 200, 400}, stage.Failed, "over max_calls: omp asked for more than 2"},
		{"exactly the limit", ptr(3), []int{200, 200, 200}, stage.Succeeded, "wrote decisions.json"},
		{"no limit", nil, []int{200, 200, 200}, stage.Succeeded, "wrote decisions.json"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, be, addr := newFake(t)
			f.ompLines = []string{msg(`{"ok":true}`, 0.1), end}
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
			t.Cleanup(up.Close)
			gw, err := modelgw.NewGateway(addr, up.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			be.Gateway = gw
			var mu sync.Mutex
			var statuses []int
			f.ompHook = func(env map[string]any) {
				mu.Lock()
				defer mu.Unlock()
				for range 3 {
					req, _ := http.NewRequest("POST", "http://"+addr+"/v1/messages", strings.NewReader("{}"))
					req.Header.Set("X-Api-Key", fmt.Sprint(env["ANTHROPIC_API_KEY"]))
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Error(err)
						return
					}
					resp.Body.Close()
					statuses = append(statuses, resp.StatusCode)
				}
			}
			job := newJob(t, 1)
			job.Stage.MaxCalls = c.maxCalls
			res := Executor{Backend: be}.Execute(context.Background(), job)
			if res.Outcome != c.outcome || !strings.HasPrefix(res.Summary, c.summary) {
				t.Errorf("%s: %s; want %s: %s", res.Outcome, res.Summary, c.outcome, c.summary)
			}
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(statuses, c.statuses) {
				t.Errorf("omp's calls got %v, want %v", statuses, c.statuses)
			}
			if f.liveCount() != 0 {
				t.Errorf("%d VMs left", f.liveCount())
			}
		})
	}
}

func ptr[T any](v T) *T { return &v }

// Two agent attempts run at once through one run gateway: each guest's own
// token reaches the model while the other attempt is still running, and each
// model call arrives upstream named by its own attempt's run, whatever the
// guest claims (gitmoot/stagehand#48).
func TestSandboxdConcurrentAttemptsShareTheGateway(t *testing.T) {
	f, be, addr := newFake(t)
	f.ompLines = []string{msg(`{"ok":true}`, 0.1), end}
	var idMu sync.Mutex
	var identities []string
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		idMu.Lock()
		identities = append(identities, r.Header.Get(modelgw.HeaderPipeline)+"/"+r.Header.Get(modelgw.HeaderRun))
		idMu.Unlock()
		io.WriteString(w, `{"ok":true}`)
	}))
	t.Cleanup(up.Close)
	gw, err := modelgw.NewGateway(addr, up.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	be.Gateway, be.MaxParallel = gw, 2
	if be.MaxConcurrent() != 2 {
		t.Fatalf("MaxConcurrent %d, want the configured 2", be.MaxConcurrent())
	}
	// Both guests are inside omp before either makes its model call, so the
	// attempts overlap for certain. The wait is bounded: if the second
	// attempt cannot start, the first must still finish (and fail the test)
	// rather than hold the fake server open.
	var inside sync.WaitGroup
	inside.Add(2)
	both := make(chan struct{})
	go func() { inside.Wait(); close(both) }()
	var mu sync.Mutex
	var statuses []int
	overlapped := 0
	f.ompHook = func(env map[string]any) {
		inside.Done()
		select {
		case <-both:
			mu.Lock()
			overlapped++
			mu.Unlock()
		case <-time.After(5 * time.Second):
		}
		req, _ := http.NewRequest("POST", "http://"+addr+"/v1/messages", strings.NewReader("{}"))
		req.Header.Set("X-Api-Key", fmt.Sprint(env["ANTHROPIC_API_KEY"]))
		req.Header.Set(modelgw.HeaderPipeline, "dossier-research") // a guest's claim
		req.Header.Set(modelgw.HeaderRun, "1")
		code := 0
		if resp, err := http.DefaultClient.Do(req); err == nil {
			code = resp.StatusCode
			resp.Body.Close()
		}
		mu.Lock()
		statuses = append(statuses, code)
		mu.Unlock()
	}
	var done sync.WaitGroup
	results := make([]stage.Result, 2)
	for i := range 2 {
		done.Add(1)
		go func() {
			defer done.Done()
			job := newJob(t, 1)
			job.Pipeline, job.RunID = fmt.Sprintf("p%d", i), int64(10+i)
			results[i] = Executor{Backend: be}.Execute(context.Background(), job)
		}()
	}
	finished := make(chan struct{})
	go func() { done.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(20 * time.Second):
		t.Fatal("concurrent attempts did not finish; the second could not start")
	}
	for i, r := range results {
		if r.Outcome != stage.Succeeded {
			t.Errorf("attempt %d: %+v", i, r)
		}
	}
	if overlapped != 2 {
		t.Fatalf("%d of 2 attempts saw the other running; agent stages did not run at once", overlapped)
	}
	if len(statuses) != 2 || statuses[0] != 200 || statuses[1] != 200 {
		t.Errorf("model calls during overlap: %v; want both 200", statuses)
	}
	slices.Sort(identities)
	if !slices.Equal(identities, []string{"p0/10", "p1/11"}) {
		t.Errorf("upstream saw identities %q; want each attempt's own run, never the guest's claim", identities)
	}
	if f.liveCount() != 0 {
		t.Errorf("%d VMs left", f.liveCount())
	}
	if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		c.Close()
		t.Error("gateway still listening after both attempts ended")
	}
}

// A drain ends once the instance's live VMs end, and Run never asks for a
// VM longer than MaxTTL (plus the 2m it adds to a stage's time limit, capped
// by MaxTTL): the defer limit must outlast that, or a stage deferred behind
// a long VM fails although the drain was legitimate (#90).
func TestSandboxdDeferLimitOutlastsItsLongestVM90(t *testing.T) {
	for _, ttl := range []time.Duration{10 * time.Minute, time.Hour, 3 * time.Hour} {
		be := Sandboxd{MaxTTL: ttl}
		if got := be.DeferLimit(); got < ttl+createWindow+settleMargin {
			t.Errorf("max_ttl %s: defer limit %s does not outlast a VM, its create window and settle margin", ttl, got)
		}
	}
	if got := (Sandboxd{}).DeferLimit(); got < time.Hour {
		t.Errorf("default max_ttl: defer limit %s, want at least 1h", got)
	}
}

// quickReattach shortens the backend's re-attach pauses and window.
func quickReattach(be *Sandboxd, window time.Duration) {
	be.ReattachWindow, be.ReattachWait = window, time.Millisecond
}

// runOmp runs one attempt through the backend and collects its stdout lines.
func runOmp(t *testing.T, be Sandboxd) (lines []string, stderr string, code int, err error) {
	t.Helper()
	var errOut strings.Builder
	code, err = be.Run(context.Background(), Request{Stderr: &errOut, Pipeline: "p", RunID: 1}, func(l []byte) { lines = append(lines, string(l)) })
	return lines, errOut.String(), code, err
}

// sandboxd restarting with its VMs kept cuts omp's stream without an end
// event (#98). The runner re-attaches to the tagged omp from the bytes it
// already has on each stream, through a dropped connection and a sandboxd
// that is not back yet, so every line arrives once, in order, and the exit
// code is omp's.
func TestSandboxdReattachesACutOmpStream98(t *testing.T) {
	f, be, _ := newFake(t)
	quickReattach(&be, time.Minute)
	f.ompStderr = "warming up\n"
	f.ompLines = []string{`{"n":1}`, `{"n":2}`, `{"n":3}`}
	f.ompExit = 3
	// Output chunks: stderr, then each line in two halves of 3 and 5 bytes.
	f.cuts = []fakeCut{{after: 2}, {after: 5, unavailable: true}}
	f.connectFails = []string{"drop", "503"}
	lines, stderr, code, err := runOmp(t, be)
	if err != nil || code != 3 {
		t.Fatalf("exit %d, %v; want omp's exit 3", code, err)
	}
	if want := []string{`{"n":1}`, `{"n":2}`, `{"n":3}`}; !slices.Equal(lines, want) {
		t.Errorf("lines %q, want %q", lines, want)
	}
	if n := strings.Count(stderr, "warming up"); n != 1 {
		t.Errorf("omp's stderr arrived %d times, want once:\n%s", n, stderr)
	}
	if !strings.Contains(stderr, "re-attaching") {
		t.Errorf("stderr does not say the stream was re-attached:\n%s", stderr)
	}
	if want := [][2]int64{{3, 11}, {3, 11}, {3, 11}, {16, 11}}; !slices.Equal(f.connects, want) {
		t.Errorf("connect offsets %v, want %v", f.connects, want)
	}
	if len(f.tags) != 1 || !strings.HasPrefix(f.tags[0], "stagehand-") {
		t.Errorf("omp started with tags %q, want one job tag", f.tags)
	}
	if f.liveCount() != 0 {
		t.Error("VM left running")
	}
}

// Every cut gets its own window (#100): a second restart long after the
// first, once the runner had re-attached, is re-attached too rather than
// given up on because the first cut's window has passed.
func TestSandboxdReattachesEachCutWithItsOwnWindow100(t *testing.T) {
	f, be, _ := newFake(t)
	quickReattach(&be, 300*time.Millisecond)
	f.ompLines = []string{`{"n":1}`, `{"n":2}`, `{"n":3}`}
	f.cuts = []fakeCut{{after: 2}, {after: 4, unavailable: true}}
	f.attachedFor = 600 * time.Millisecond
	lines, _, code, err := runOmp(t, be)
	if err != nil || code != 0 {
		t.Fatalf("exit %d, %v; want the second cut re-attached too", code, err)
	}
	if want := []string{`{"n":1}`, `{"n":2}`, `{"n":3}`}; !slices.Equal(lines, want) {
		t.Errorf("lines %q, want %q", lines, want)
	}
	if len(f.connects) != 2 {
		t.Errorf("%d connects, want 2", len(f.connects))
	}
}

// A sandboxd that stays away past the window fails the attempt as a cut
// stream did before #98, and the VM is still destroyed.
func TestSandboxdGivesUpReattachingAfterTheWindow98(t *testing.T) {
	f, be, _ := newFake(t)
	quickReattach(&be, 50*time.Millisecond)
	f.ompLines = []string{`{"n":1}`, `{"n":2}`}
	f.cuts = []fakeCut{{after: 1}}
	for range 1000 {
		f.connectFails = append(f.connectFails, "503")
	}
	start := time.Now()
	_, _, _, err := runOmp(t, be)
	if err == nil || !strings.Contains(err.Error(), "gave up re-attaching") {
		t.Fatalf("err %v, want a cut stream given up on", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("gave up after %s, want about the 50ms window", took)
	}
	if f.liveCount() != 0 {
		t.Error("VM left running")
	}
}

// A Connect refused for good (the tag is gone, the offsets are no longer
// kept, another stream took over) fails the attempt at once.
func TestSandboxdReattachStopsOnADefiniteRefusal98(t *testing.T) {
	for _, code := range []string{"not_found", "out_of_range", "aborted"} {
		t.Run(code, func(t *testing.T) {
			f, be, _ := newFake(t)
			quickReattach(&be, time.Minute)
			f.ompLines = []string{`{"n":1}`, `{"n":2}`}
			f.cuts = []fakeCut{{after: 1}}
			f.connectFails = []string{code}
			_, _, _, err := runOmp(t, be)
			if err == nil || !strings.Contains(err.Error(), code) {
				t.Fatalf("err %v, want %s", err, code)
			}
			if len(f.connects) != 1 {
				t.Errorf("%d connects, want 1", len(f.connects))
			}
		})
	}
}

// An image built before sandboxd v0.7.0 refuses a tagged start without
// running anything; omp then runs untagged, as before #98.
func TestSandboxdRunsOmpUntaggedOnAnOldImage98(t *testing.T) {
	f, be, _ := newFake(t)
	f.untaggable = true
	f.ompLines = []string{`{"n":1}`}
	lines, stderr, code, err := runOmp(t, be)
	if err != nil || code != 0 || !slices.Equal(lines, []string{`{"n":1}`}) {
		t.Fatalf("exit %d, %v, lines %q", code, err, lines)
	}
	if len(f.tags) != 2 || f.tags[0] == "" || f.tags[1] != "" {
		t.Errorf("omp started with tags %q, want tagged then untagged", f.tags)
	}
	if !strings.Contains(stderr, "cannot re-attach") {
		t.Errorf("stderr does not say the image cannot re-attach:\n%s", stderr)
	}
}
