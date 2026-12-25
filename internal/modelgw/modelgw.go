// Package modelgw carries an agent's model calls to omp's auth-gateway
// without the agent ever holding a real credential.
//
//	guest omp ──(per-attempt token)──▶ Gateway ──▶ … ──▶ CredentialProxy ──(gateway bearer)──▶ omp auth-gateway
//
// The run gateway (Gateway) runs inside the runner next to the sandbox, while
// agent stages run. It accepts only the random tokens of attempts still
// running, strips them, and forwards. CredentialProxy runs on the host that holds the omp
// auth-gateway token (`stagehand gateway-proxy`): it adds the bearer token and
// forwards to the auth-gateway. Between them is a loopback tunnel.
package modelgw

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Identity names the run an agent attempt belongs to. The run gateway sends
// it upstream with every model call of that attempt, as HeaderPipeline and
// HeaderRun, so a proxy further up can route or meter by pipeline
// (gitmoot/stagehand#48).
type Identity struct {
	Pipeline string
	RunID    int64
}

// The run gateway's identity headers. A guest cannot set them: every header
// it sends under identityPrefix is dropped before these are set.
const (
	HeaderPipeline = "X-Stagehand-Pipeline"
	HeaderRun      = "X-Stagehand-Run"
	identityPrefix = "X-Stagehand-"
)

// dropIdentity deletes every X-Stagehand-* key, in any letter case.
func dropIdentity(h http.Header) {
	for k := range h {
		if len(k) >= len(identityPrefix) && strings.EqualFold(k[:len(identityPrefix)], identityPrefix) {
			delete(h, k)
		}
	}
}

// setIdentity drops every X-Stagehand-* header and request trailer the guest
// sent (a trailer would reach upstream too), then sets the session's
// pipeline and run headers.
func setIdentity(out *http.Request, pipeline, run string) {
	dropIdentity(out.Header)
	dropIdentity(out.Trailer)
	out.Header.Set(HeaderPipeline, pipeline)
	out.Header.Set(HeaderRun, run)
}

// credentialHeaders are stripped from every request before it is forwarded.
var credentialHeaders = []string{"Authorization", "X-Api-Key", "Proxy-Authorization", "Cookie"}

// NewToken returns a random 256-bit token.
func NewToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return "sh-run-" + hex.EncodeToString(b), nil
}

// presented returns the credential a client sent: x-api-key, or a Bearer
// token.
func presented(r *http.Request) string {
	if k := r.Header.Get("X-Api-Key"); k != "" {
		return k
	}
	if a, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok {
		return a
	}
	return ""
}

func newProxy(upstream *url.URL, prepare func(*http.Request)) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(upstream)
			pr.Out.Host = upstream.Host
			for _, h := range credentialHeaders {
				pr.Out.Header.Del(h)
			}
			pr.Out.Header.Del("X-Forwarded-For")
			if prepare != nil {
				prepare(pr.Out)
			}
		},
		// Model responses stream (SSE); flush every write.
		FlushInterval: -1,
	}
}

// forward passes a request on through p, one call per connection. On a
// connection it keeps, Go's HTTP/1 server closes a request's body when it
// writes the answer's head. The transport may still be doing its last read of
// that body: the read fails and the answer is cut (#158). EnableFullDuplex
// would prevent that too, but the server then panics after an answer to a body
// that was not read to its end (golang/go#68560).
func forward(p *httputil.ReverseProxy, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Connection", "close")
	p.ServeHTTP(w, r)
}

func checkLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	if ip := net.ParseIP(host); ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("%s is not a loopback address", addr)
	}
	return nil
}

// Gateway is the run gateway: one loopback listener (the sandboxd
// instance's single host port) shared by every agent attempt of this runner.
// Each attempt opens a Session with its own random token; a request is
// forwarded only while its token's session is open. The listener is bound
// while at least one session is open, and released when the last closes.
type Gateway struct {
	listen string
	up     *url.URL
	log    *slog.Logger

	life sync.Mutex // serialises binding and releasing the listener
	srv  *http.Server
	ln   net.Listener
	done chan struct{} // closed when Serve returns

	mu       sync.Mutex
	sessions map[[sha256.Size]byte]*session
}

// Limit caps the calls a session may forward.
type Limit struct {
	// Calls is the most model calls forwarded, every retry included. A GET
	// or HEAD is not a call. 0: no cap.
	Calls int64
	// Over runs when a call beyond Calls is refused; it may run more than
	// once.
	Over func()
	// Output is the most output tokens a call may ask for (max_tokens in the
	// Messages API). A call that asks for more, or whose limit cannot be read,
	// is refused. 0: no cap.
	Output int64
	// OverOutput runs, with the reason, when a call is refused for Output; it
	// may run more than once.
	OverOutput func(why string)
}

// maxCall bounds the body of a call read to check Limit.Output.
const maxCall = 64 << 20

// overOutput says why r may ask for more than limit output tokens, or "". It
// reads the body and puts it back. err: the body never arrived whole, so
// there is no call to judge or to send.
func overOutput(w http.ResponseWriter, r *http.Request, limit int64) (why string, err error) {
	if r.URL.Path != "/v1/messages" || r.Header.Get("Content-Encoding") != "" {
		return "a call whose max_tokens the runner cannot read (" + r.URL.Path + ")", nil
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxCall))
	if large := (*http.MaxBytesError)(nil); errors.As(err, &large) {
		return fmt.Sprintf("a call of more than %d bytes", large.Limit), nil
	}
	if err != nil {
		return "", err
	}
	r.Body, r.ContentLength, r.TransferEncoding = io.NopCloser(bytes.NewReader(raw)), int64(len(raw)), nil
	// A map, not a struct: encoding/json would let "MAX_TOKENS" set a field,
	// while the provider reads only the exact name.
	var body map[string]json.RawMessage
	if err := json.Unmarshal(raw, &body); err != nil {
		return "a call that is not a JSON object", nil
	}
	var asked *int64
	if err := json.Unmarshal(body["max_tokens"], &asked); err != nil || asked == nil {
		return "a call without a whole number as max_tokens", nil
	}
	if *asked > limit {
		return fmt.Sprintf("%d output tokens", *asked), nil
	}
	return "", nil
}

type session struct {
	proxy  *httputil.ReverseProxy // forwards with this session's identity
	limit  Limit
	served atomic.Int64
	ctx    context.Context // cancelled when the session closes
	cancel context.CancelFunc

	mu       sync.Mutex
	refused  int64
	models   []string
	settled  int64    // calls that named a model or were refused
	names    []string // the models they named, in order of first answer
	counted  int64    // calls that said how many requests the provider got
	provider int64    // the sum of those requests
}

// headerModel is where omp's auth-gateway names the model it called. The
// answer's own model field repeats the one that was asked for.
const headerModel = "X-Litellm-Model-Id"

// Since jerryfane/oh-my-pi#61 omp's auth-gateway also says, for a Messages
// call, which model the provider named and how many requests the provider got:
// in these headers, or for a stream in one comment line before its last event.
const (
	headerUpstreamModel    = "X-Omp-Upstream-Model"
	headerUpstreamModels   = "X-Omp-Upstream-Models" // a JSON list, only if there are several
	headerUpstreamAttempts = "X-Omp-Upstream-Attempts"
	upstreamComment        = ": omp-upstream "
	maxUpstreamComment     = 4096
	modelUnknown           = "unknown"
)

// upstreamReport is what the auth-gateway says about one call.
type upstreamReport struct {
	Model    string   `json:"model"`
	Models   []string `json:"models"`
	Attempts *int64   `json:"attempts"`
}

func headerUpstream(h http.Header) (u upstreamReport) {
	u.Model = h.Get(headerUpstreamModel)
	_ = json.Unmarshal([]byte(h.Get(headerUpstreamModels)), &u.Models)
	if n, err := strconv.ParseInt(h.Get(headerUpstreamAttempts), 10, 64); err == nil {
		u.Attempts = &n
	}
	return u
}

// settle records u for one call; the caller holds s.mu. refused: the call never
// ran, so nobody answered it.
func (s *session) settle(u upstreamReport, refused bool) {
	if refused || u.Model != "" || len(u.Models) > 0 {
		s.settled++
	}
	if u.Attempts != nil && *u.Attempts > 0 {
		s.counted++
		s.provider += *u.Attempts
	}
	if u.Model != "" {
		s.name(u.Model)
	}
	for _, m := range u.Models {
		s.name(m)
	}
}

func (s *session) name(m string) {
	if !slices.Contains(s.names, m) {
		s.names = append(s.names, m)
	}
}

// commentReader passes a stream through unchanged and hands the first
// upstreamComment line to found.
type commentReader struct {
	io.ReadCloser
	found func(upstreamReport)
	line  []byte // the current line's start, while it can be the comment
	skip  bool   // the current line is not the comment
}

func (c *commentReader) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	for b := p[:n]; len(b) > 0 && c.found != nil; {
		part, rest, end := bytes.Cut(b, []byte("\n"))
		b = rest
		if !c.skip {
			c.line = append(c.line, part[:min(len(part), maxUpstreamComment-len(c.line))]...)
			k := min(len(c.line), len(upstreamComment))
			c.skip = string(c.line[:k]) != upstreamComment[:k]
		}
		if !end {
			break
		}
		var u upstreamReport
		if !c.skip && len(c.line) > len(upstreamComment) && json.Unmarshal(c.line[len(upstreamComment):], &u) == nil {
			c.found(u)
			c.found = nil
		}
		c.line, c.skip = c.line[:0], false
	}
	return n, err
}

// answered notes what a forwarded call's response says about it.
func (s *session) answered(resp *http.Response) error {
	if !callsModel(resp.Request) {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	// A 4xx says the call was refused. A 5xx, or a 499 for a caller that went
	// away, can also end a call the provider had started to answer.
	refused := resp.StatusCode >= 400 && resp.StatusCode < 499
	if u := headerUpstream(resp.Header); resp.StatusCode >= 400 {
		s.settle(u, refused)
	} else if media, _, _ := mime.ParseMediaType(resp.Header.Get("Content-Type")); media != "text/event-stream" {
		s.settle(u, false)
	} else {
		resp.Body = &commentReader{ReadCloser: resp.Body, found: func(u upstreamReport) {
			s.mu.Lock()
			defer s.mu.Unlock()
			s.settle(u, false)
		}}
	}
	if refused {
		s.refused++
	}
	if resp.StatusCode >= 400 {
		return nil
	}
	if m := resp.Header.Get(headerModel); m != "" && !slices.Contains(s.models, m) {
		s.models = append(s.models, m)
	}
	return nil
}

// callsModel: a GET, such as the model list omp fetches first, does not.
func callsModel(r *http.Request) bool {
	return r.Method != http.MethodGet && r.Method != http.MethodHead
}

// NewGateway validates the addresses; nothing is bound until Open.
func NewGateway(listen, upstream string, log *slog.Logger) (*Gateway, error) {
	if err := checkLoopback(listen); err != nil {
		return nil, fmt.Errorf("run gateway: %w", err)
	}
	up, err := url.Parse(upstream)
	if err != nil || (up.Scheme != "http" && up.Scheme != "https") || up.Host == "" {
		return nil, fmt.Errorf("run gateway: upstream %q must be an http(s) URL", upstream)
	}
	return &Gateway{listen: listen, up: up, log: log, sessions: map[[sha256.Size]byte]*session{}}, nil
}

// Session is one attempt's admission to the gateway.
type Session struct {
	g    *Gateway
	key  [sha256.Size]byte
	s    *session
	once sync.Once
}

// Open admits token until the returned session is closed, binding the
// listener if no other session holds it. Every call it forwards carries id
// upstream. id must be complete: a non-empty Pipeline and a positive RunID;
// Open refuses anything else. Tokens are compared by their SHA-256, so the
// lookup leaks nothing about a valid token's bytes.
func (g *Gateway) Open(token string, id Identity, limit Limit) (*Session, error) {
	if len(token) < 32 {
		return nil, errors.New("run gateway: token too short")
	}
	if id.Pipeline == "" || id.RunID <= 0 {
		return nil, fmt.Errorf("run gateway: incomplete identity %+v", id)
	}
	key := sha256.Sum256([]byte(token))
	g.life.Lock()
	defer g.life.Unlock()
	if g.srv == nil {
		if err := g.bind(); err != nil {
			return nil, err
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	// The identity comes from the session the token opened, never from the
	// guest's request.
	run := strconv.FormatInt(id.RunID, 10)
	proxy := newProxy(g.up, func(out *http.Request) { setIdentity(out, id.Pipeline, run) })
	s := &session{proxy: proxy, limit: limit, ctx: ctx, cancel: cancel}
	proxy.ModifyResponse = s.answered
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, dup := g.sessions[key]; dup {
		cancel()
		return nil, errors.New("run gateway: token already open")
	}
	g.sessions[key] = s
	return &Session{g: g, key: key, s: s}, nil
}

// bind starts the listener; g.life is held.
func (g *Gateway) bind() error {
	ln, err := net.Listen("tcp", g.listen)
	if err != nil {
		// Reservation can't tell who holds the port: keep the competing-
		// listener hint and add the source-port one when it applies.
		hint := "is another runner using this sandboxd instance?"
		// The port net.Listen actually tried, not a fresh resolution of the
		// configured one.
		var oe *net.OpError
		if errors.Is(err, syscall.EADDRINUSE) && errors.As(err, &oe) {
			if a, ok := oe.Addr.(*net.TCPAddr); ok {
				if risk := portRisk(procIPv4, a.Port); risk != "" {
					hint += " Or " + risk
				}
			}
		}
		return fmt.Errorf("run gateway: %w (%s)", err, hint)
	}
	srv := &http.Server{
		ReadHeaderTimeout: 10 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			key := sha256.Sum256([]byte(presented(r)))
			g.mu.Lock()
			s := g.sessions[key]
			g.mu.Unlock()
			if s == nil {
				if g.log != nil {
					g.log.Warn("run gateway: rejected request", "path", r.URL.Path, "remote", r.RemoteAddr)
				}
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			// omp offers to send every turn of a pi-native model over one
			// WebSocket (GET /v1/tunnel), where no turn could be counted.
			// Refused, it sends each as a POST of its own.
			if len(r.Header.Values("Upgrade")) > 0 {
				http.NotFound(w, r)
				return
			}
			if callsModel(r) {
				if s.limit.Output > 0 {
					why, err := overOutput(w, r, s.limit.Output)
					if err != nil {
						http.Error(w, "the call broke off", http.StatusBadRequest)
						return
					}
					if why != "" {
						s.limit.OverOutput(why)
						http.Error(w, "output limit: "+why, http.StatusBadRequest)
						return
					}
				}
				if n := s.served.Add(1); s.limit.Calls > 0 && n > s.limit.Calls {
					s.served.Add(-1)
					s.limit.Over()
					// omp retries a 429 or a 5xx, but not this.
					http.Error(w, "call limit reached", http.StatusBadRequest)
					return
				}
			}
			// The call ends when its attempt does, even mid-stream.
			ctx, cancel := context.WithCancel(r.Context())
			defer cancel()
			stop := context.AfterFunc(s.ctx, cancel)
			defer stop()
			forward(s.proxy, w, r.WithContext(ctx))
		}),
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	g.srv, g.ln, g.done = srv, ln, done
	return nil
}

// PortRisk explains why the listen port can be taken from under the
// gateway, or returns "" when it cannot (or the kernel settings can't be
// read). The gateway binds only while an agent stage runs; a port inside the
// kernel's ephemeral range and not reserved may meanwhile be handed to any
// local client as its source port, and the next bind fails with EADDRINUSE
// (gitmoot/stagehand#51).
func (g *Gateway) PortRisk() string {
	return listenRisk(procIPv4, g.listen)
}

// procIPv4 holds the kernel's port settings.
const procIPv4 = "/proc/sys/net/ipv4"

// listenRisk resolves listen the way net.Listen does (a service name
// included) and checks its port.
func listenRisk(dir, listen string) string {
	a, err := net.ResolveTCPAddr("tcp", listen)
	if err != nil {
		return ""
	}
	return portRisk(dir, a.Port)
}

func portRisk(dir string, port int) string {
	raw, err := os.ReadFile(filepath.Join(dir, "ip_local_port_range"))
	if err != nil {
		return ""
	}
	var lo, hi int
	if _, err := fmt.Sscan(string(raw), &lo, &hi); err != nil || port < lo || port > hi {
		return ""
	}
	raw, err = os.ReadFile(filepath.Join(dir, "ip_local_reserved_ports"))
	if err != nil {
		return ""
	}
	for _, item := range strings.Split(strings.TrimSpace(string(raw)), ",") {
		a, b, isRange := strings.Cut(item, "-")
		first, err1 := strconv.Atoi(a)
		last, err2 := first, error(nil)
		if isRange {
			last, err2 = strconv.Atoi(b)
		}
		if err1 == nil && err2 == nil && first <= port && port <= last {
			return ""
		}
	}
	return fmt.Sprintf("port %d is in the kernel's ephemeral range %d-%d and not reserved, so a local client may hold it as its source port; add it to net.ipv4.ip_local_reserved_ports", port, lo, hi)
}

// release stops the listener; g.life is held. The port is free when it
// returns. Closing the listener directly (instead of only Shutdown) matters:
// Shutdown does not close a listener that Serve has not registered yet,
// which would leave the port bound.
func (g *Gateway) release() error {
	lnErr := g.ln.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := g.srv.Shutdown(ctx); err != nil {
		_ = g.srv.Close()
	}
	<-g.done
	g.srv, g.ln, g.done = nil, nil, nil
	if lnErr != nil && !errors.Is(lnErr, net.ErrClosed) {
		return lnErr
	}
	return nil
}

// Requests is how many model calls this session forwarded.
func (s *Session) Requests() int64 { return s.s.served.Load() }

// Calls is what a session saw of its model calls.
type Calls struct {
	Forwarded int64
	Refused   int64    // of those, answered with a 4xx: the call never ran
	Models    []string // the models called, in order of first use, as omp's auth-gateway names them
	// AnsweredBy are the models the provider named, in order of first answer.
	// modelUnknown, last, stands for calls that have not said who answered.
	AnsweredBy []string
	Provider   int64 // the requests the provider got for the counted calls
	Uncounted  int64 // calls that have not said how many it got
}

// ProviderRequests is how many requests the provider got for the calls, those
// repeated by omp's auth-gateway included; nil if a call has not said.
func (c Calls) ProviderRequests() *int64 {
	if c.Uncounted > 0 {
		return nil
	}
	return &c.Provider
}

// Calls is what the session saw so far. After Close a request that was still
// running can add a refusal or a model name, but no call.
func (s *Session) Calls() Calls {
	s.s.mu.Lock()
	defer s.s.mu.Unlock()
	c := Calls{Forwarded: s.s.served.Load(), Refused: s.s.refused, Models: slices.Clone(s.s.models), AnsweredBy: slices.Clone(s.s.names), Provider: s.s.provider}
	if s.s.settled < c.Forwarded {
		c.AnsweredBy = append(c.AnsweredBy, modelUnknown)
	}
	c.Uncounted = c.Forwarded - s.s.counted
	return c
}

// Close revokes the token at once, cuts its in-flight requests, and
// releases the listener if this was the last open session. Other sessions
// are unaffected.
func (s *Session) Close() error {
	var err error
	s.once.Do(func() {
		g := s.g
		g.life.Lock()
		defer g.life.Unlock()
		g.mu.Lock()
		delete(g.sessions, s.key)
		last := len(g.sessions) == 0
		g.mu.Unlock()
		s.s.cancel()
		if last {
			err = g.release()
		}
	})
	return err
}

// CredentialProxy adds the auth-gateway bearer token to every request.
type CredentialProxy struct {
	// TokenFile holds the omp auth-gateway token. It is re-read on every
	// request so a rotation needs no restart.
	TokenFile string
	Upstream  *url.URL
	Log       *slog.Logger
}

// tokenKey carries the bearer token from the handler to the proxy's Rewrite.
type tokenKey struct{}

// Handler returns the proxy's HTTP handler.
func (c CredentialProxy) Handler() http.Handler {
	// Rewrite strips every inbound credential, then sets the gateway bearer.
	proxy := newProxy(c.Upstream, func(out *http.Request) {
		out.Header.Set("Authorization", "Bearer "+out.Context().Value(tokenKey{}).(string))
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		token, err := readToken(c.TokenFile)
		if err != nil {
			if c.Log != nil {
				c.Log.Error("gateway-proxy: token", "err", err)
			}
			http.Error(w, "gateway credential unavailable", http.StatusBadGateway)
			return
		}
		if c.Log != nil {
			c.Log.Info("gateway-proxy", "method", r.Method, "path", r.URL.Path, "remote", r.RemoteAddr)
		}
		forward(proxy, w, r.WithContext(context.WithValue(r.Context(), tokenKey{}, token)))
	})
}

func readToken(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("%s is accessible by group or others; chmod 600 it", path)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	token := strings.TrimSpace(string(raw))
	if token == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return token, nil
}

// ServeCredentialProxy runs the proxy on a loopback address until ctx ends.
func ServeCredentialProxy(ctx context.Context, listen string, c CredentialProxy) error {
	if err := checkLoopback(listen); err != nil {
		return fmt.Errorf("gateway-proxy: %w", err)
	}
	if _, err := readToken(c.TokenFile); err != nil {
		return fmt.Errorf("gateway-proxy: %w", err)
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: c.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()
	if c.Log != nil {
		c.Log.Info("gateway-proxy listening", "addr", ln.Addr().String(), "upstream", c.Upstream.String())
	}
	if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
