package agentexec

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gitmoot/stagehand/internal/modelgw"
	"github.com/gitmoot/stagehand/internal/sandboxd"
)

// createWindow bounds a create request; sandboxd's own template-ready limit
// is 3 minutes. settleMargin covers clock skew and sandboxd's 1s TTL sweep.
const (
	createWindow = 5 * time.Minute
	settleMargin = 5 * time.Minute
)

// The wait after a refusal that started nothing: sandboxd's Retry-After (30s
// when draining; memory-floor sends none), or refusedRetryDefault without
// one, kept within [refusedRetryMin, refusedRetryMax] so neither a typo nor
// a missing header can make the stage spin or sleep for long.
const (
	refusedRetryDefault = 30 * time.Second
	refusedRetryMin     = 5 * time.Second
	refusedRetryMax     = 5 * time.Minute
)

// defaultMaxTTL is the VM lifetime when MaxTTL is unset.
const defaultMaxTTL = time.Hour

// restartAllowance is how long a sandboxd instance may take to restart.
const restartAllowance = 5 * time.Minute

// refusalSlack is what DeferLimit allows beyond the instance's VM lifetime.
const refusalSlack = createWindow + settleMargin + restartAllowance

// refusedWait is how long to wait after a refusal that started nothing.
func refusedWait(retryAfter time.Duration) time.Duration {
	if retryAfter <= 0 {
		return refusedRetryDefault
	}
	return min(max(retryAfter, refusedRetryMin), refusedRetryMax)
}

const (
	guestHome     = "/home/user"
	guestWork     = guestHome + "/work"
	guestAgentDir = guestHome + "/.stagehand/agent"
	// sandboxJobPrefix marks a tracked resource as the sandboxd job id a VM
	// is created under.
	sandboxJobPrefix = "sandboxd-job:"
	// legacyRolePrefix is omp's legacy model role alias (pi/<role>): a role,
	// not a provider, so it is left to omp like the @<role> form.
	legacyRolePrefix = "pi"
)

// providerName is what guestModels accepts as a provider id: it is written
// into YAML unquoted.
var providerName = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]*$`)

// gatewayProvider returns the provider of the stage's model when it is not
// anthropic, else "". The guest reaches anthropic through ANTHROPIC_BASE_URL;
// any other provider has no URL or credential in the VM until guestModels
// routes it through the run gateway. A model without a provider (a bare id or
// a role, @<role> or pi/<role>) is left to omp.
func gatewayProvider(model string) (string, error) {
	provider, _, qualified := strings.Cut(model, "/")
	if !qualified || provider == "anthropic" || provider == legacyRolePrefix {
		return "", nil
	}
	if !providerName.MatchString(provider) {
		return "", fmt.Errorf("model %q: provider %q cannot be routed through the run gateway", model, provider)
	}
	return provider, nil
}

// guestModels is the guest omp's models.yml for a non-anthropic provider: omp's
// pi-native transport to the run gateway, which forwards /v1/pi/stream to the
// omp auth-gateway like any other model call. apiKey names the variable that
// already holds the attempt's token, so the token is never written to the
// VM's disk.
func guestModels(provider, gatewayURL string) []byte {
	return []byte("providers:\n  " + provider + ":\n    transport: pi-native\n    baseUrl: " + gatewayURL + "\n    apiKey: ANTHROPIC_API_KEY\n")
}

// outputModels is omp's models.yml that sets how many output tokens it asks
// for with model (anthropic/<id>). The rest of omp's model entry stays.
func outputModels(model string, limit int) []byte {
	return fmt.Appendf(nil, "providers:\n  anthropic:\n    modelOverrides:\n      %q:\n        maxTokens: %d\n", strings.TrimPrefix(model, "anthropic/"), limit)
}

// Sandboxd runs omp in a fresh sandboxd Firecracker VM per attempt. The VM
// gets the input files and nothing else from the host: no environment, no
// credentials. Its model calls go to a per-attempt run gateway that admits
// only that attempt's random token.
type Sandboxd struct {
	Client *sandboxd.Client
	// Template is the strict-profile template id or alias.
	Template string
	// GuestOmp is the omp binary inside the VM.
	GuestOmp string
	// MaxTTL is the instance's -max-ttl; VM lifetimes are capped to it.
	MaxTTL time.Duration
	// Gateway is the runner's run gateway, listening on the loopback side of
	// the instance's -fc-host-port. Concurrent attempts share it; each is
	// admitted by its own token.
	Gateway *modelgw.Gateway
	// GuestGatewayURL is the same port as the guest sees it
	// (http://10.0.2.2:<port>).
	GuestGatewayURL string
	// MaxParallel is how many agent stages may run at once; it must not
	// exceed the instance's -max-vms. Below 1 means 1.
	MaxParallel int
	// ReattachWindow and ReattachWait time re-attaching a cut omp stream
	// (sandboxd.Attach's Window and Wait); zero means sandboxd's defaults.
	ReattachWindow, ReattachWait time.Duration
	Log                          *slog.Logger
	// pingWindow bounds the check that sandboxd answers at all: a tunnel to a
	// host that went down can accept a connection and stay silent. Zero means
	// 10 s; only tests set it.
	pingWindow time.Duration
}

// maxTTL is the instance's VM lifetime.
func (s Sandboxd) maxTTL() time.Duration {
	if s.MaxTTL <= 0 {
		return defaultMaxTTL
	}
	return s.MaxTTL
}

// Run creates a VM, runs omp in it, and destroys it.
func (s Sandboxd) Run(ctx context.Context, req Request, onLine func([]byte)) (int, error) {
	var calls modelgw.Calls // none until the gateway opens
	if req.Calls != nil {
		defer func() { req.Calls(calls) }()
	}
	provider, err := gatewayProvider(req.Model)
	if err != nil {
		return 0, err
	}
	token, err := modelgw.NewToken()
	if err != nil {
		return 0, err
	}
	gw, err := s.Gateway.Open(token, modelgw.Identity{Pipeline: req.Pipeline, RunID: req.RunID},
		modelgw.Limit{Calls: int64(req.MaxCalls), Over: req.OverCalls, Output: int64(req.MaxOutput), OverOutput: req.OverOutput})
	if err != nil {
		return 0, err
	}
	defer func() {
		gw.Close()
		calls = gw.Calls()
	}()

	// While its host reboots, sandboxd refuses nothing: it does not answer. A
	// create that got no answer may have started a VM, so ask first, with a
	// request that cannot (#112).
	pingCtx, cancelPing := context.WithTimeout(ctx, cmp.Or(s.pingWindow, 10*time.Second))
	err = s.Client.Ping(pingCtx)
	cancelPing()
	if err != nil {
		return 0, NotStarted{Reason: "sandboxd does not answer: " + err.Error(), RetryAfter: refusedRetryDefault}
	}

	ttl := s.maxTTL()
	if deadline, ok := ctx.Deadline(); ok {
		if left := time.Until(deadline) + 2*time.Minute; left < ttl {
			ttl = left
		}
	}
	jobBytes := make([]byte, 12)
	if _, err := rand.Read(jobBytes); err != nil {
		return 0, err
	}
	jobID := "stagehand-" + hex.EncodeToString(jobBytes)
	// Record the job id BEFORE asking for a VM: if the create response is
	// lost, or the runner dies mid-create, cleanup finds the VM by its
	// metadata.
	resource := jobResource(jobID, time.Now(), ttl)
	if req.Track != nil {
		if err := req.Track(resource); err != nil {
			return 0, fmt.Errorf("record sandbox job: %w", err)
		}
	}
	// allocationKnown is true once sandboxd has definitively answered the
	// create (a VM id, a 4xx refusal, or a refusal that started nothing).
	// Until then a VM may still appear.
	allocationKnown := false
	// However Run ends, destroy whatever was created under jobID and confirm
	// it is gone. The record is released only when the allocation is known;
	// otherwise the engine's cleanup sweep keeps checking until the settle
	// time recorded in the resource.
	defer func() {
		dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 60*time.Second)
		defer cancel()
		gone, err := s.destroyJob(dctx, jobID)
		switch {
		case gone && allocationKnown && req.Release != nil:
			req.Release(resource)
		case !gone && s.Log != nil:
			s.Log.Error("sandbox not confirmed destroyed; the cleanup sweep will retry", "job", jobID, "err", err)
		case !allocationKnown && s.Log != nil:
			s.Log.Warn("sandbox create outcome unknown; the cleanup sweep keeps checking", "job", jobID)
		}
	}()
	createCtx, cancelCreate := context.WithTimeout(ctx, createWindow)
	sb, err := s.Client.Create(createCtx, sandboxd.CreateRequest{
		TemplateID: s.Template,
		Timeout:    ttl,
		NoInternet: req.NoWeb,
		Metadata: map[string]string{
			"job_id": jobID, "attempt": "1", "lifecycle_generation": "0", "owner": "stagehand",
		},
	})
	cancelCreate()
	var refused *sandboxd.HTTPError
	if err == nil || (errors.As(err, &refused) && (refused.Status >= 400 && refused.Status < 500 || refused.StartedNothing())) {
		// The outcome is definite: swap the record for one without a settle
		// time, so a confirmed destroy can release it at once. Record the
		// new one before dropping the old.
		known := sandboxJobPrefix + jobID
		if req.Track == nil || req.Track(known) == nil {
			if req.Release != nil {
				req.Release(resource)
			}
			resource, allocationKnown = known, true
		}
	}
	if refused != nil && refused.StartedNothing() {
		// sandboxd refused for now and started nothing: the engine tries
		// again later without counting a failure.
		return 0, NotStarted{Reason: "sandboxd refused a new VM for now: " + refused.Refusal, RetryAfter: refusedWait(refused.RetryAfter)}
	}
	if err != nil {
		return 0, err
	}
	if req.Stderr != nil {
		fmt.Fprintf(req.Stderr, "stagehand: sandbox %s (template %s)\n", sb.ID, s.Template)
	}

	if req.NoWeb {
		// Only a VM that reads back exactly false has no internet: a server
		// that dropped the request, or does not know the field, says nothing.
		got, err := s.Client.Get(ctx, sb.ID)
		if err != nil {
			return 0, fmt.Errorf("web: false: could not confirm that the VM has no internet: %w", err)
		}
		if got.AllowInternetAccess == nil || *got.AllowInternetAccess {
			return 0, errors.New("web: false: sandboxd does not confirm that the VM has no internet; the agent was not started")
		}
	}

	var setupOut bytes.Buffer
	code, err := s.Client.Exec(ctx, sb, sandboxd.Process{Cmd: "/bin/mkdir", Args: []string{"-p", guestWork, guestAgentDir}}, &setupOut, &setupOut)
	if err != nil || code != 0 {
		return 0, fmt.Errorf("prepare sandbox: exit %d, %v: %s", code, err, strings.TrimSpace(setupOut.String()))
	}
	for name, data := range req.Files {
		if err := s.Client.Upload(ctx, sb, path.Join(guestWork, name), data); err != nil {
			return 0, err
		}
	}
	env := map[string]string{
		"HOME":                guestHome,
		"PATH":                "/usr/local/bin:/usr/bin:/bin",
		"LANG":                "C.UTF-8",
		"PI_CODING_AGENT_DIR": guestAgentDir,
		"PI_NO_TITLE":         "1",
		"ANTHROPIC_BASE_URL":  s.GuestGatewayURL,
		"ANTHROPIC_API_KEY":   token,
		"NO_PROXY":            "10.0.2.2,127.0.0.1,localhost",
	}
	var models []byte
	if provider != "" {
		models = guestModels(provider, s.GuestGatewayURL)
	} else if req.MaxOutput > 0 {
		models = outputModels(req.Model, req.MaxOutput)
	}
	if models != nil {
		if err := s.Client.Upload(ctx, sb, path.Join(guestAgentDir, "models.yml"), models); err != nil {
			return 0, err
		}
	}

	lines := &lineWriter{onLine: onLine}
	note := func(msg string) {
		if req.Stderr != nil {
			fmt.Fprintf(req.Stderr, "stagehand: sandbox %s: %s\n", sb.ID, msg)
		}
		if s.Log != nil {
			s.Log.Warn("sandbox exec: "+msg, "sandbox", sb.ID, "job", jobID)
		}
	}
	code, err = s.Client.ExecAttached(ctx, sb, sandboxd.Process{
		Cmd:  s.GuestOmp,
		Args: req.Args,
		Dir:  guestWork,
		Env:  env,
	}, sandboxd.Attach{Tag: jobID, Window: s.ReattachWindow, Wait: s.ReattachWait, Note: note}, lines, req.Stderr)
	lines.flush()
	if s.Log != nil {
		s.Log.Info("sandbox run finished", "sandbox", sb.ID, "exit", code, "model_requests", gw.Requests(), "err", err)
	}
	if ctx.Err() != nil {
		return code, nil // the caller reports why it stopped
	}
	return code, err
}

// DeferLimit is how long a stage may keep being refused with nothing started
// before it fails and parks its run (#90, #96). Every refusal stagehand
// defers ends on its own within one VM lifetime on a healthy instance: a
// drain waits for the live VMs, and a full instance frees a slot as its VMs
// end (stagehand's own instances are dedicated, with max_parallel no higher
// than -max-vms), none of them outliving MaxTTL. refusalSlack adds the time
// to restart, the create window and the cleanup sweep's settle margin. An
// instance that does not answer is deferred within the same limit. A
// refusal that outlasts that (a worker that stays offline, memory that never
// frees, a stuck drain) needs an operator, which a parked run asks for.
func (s Sandboxd) DeferLimit() time.Duration { return s.maxTTL() + refusalSlack }

// MaxConcurrent is the configured parallelism: the shared run gateway admits
// any number of attempts, so the instance's VM limit is what bounds it.
func (s Sandboxd) MaxConcurrent() int { return max(s.MaxParallel, 1) }

// Cleanup destroys every VM created under a recorded job id. It reports done
// once a listing shows none left AND the recorded settle time has passed, so
// a create that sandboxd completes after the client gave up is still found.
// A failed list or destroy leaves the record pending, and the engine retries
// it.
func (s Sandboxd) Cleanup(ctx context.Context, resource string) (bool, error) {
	rest, ok := strings.CutPrefix(resource, sandboxJobPrefix)
	if !ok {
		return false, nil
	}
	jobID, settleText, _ := strings.Cut(rest, "@")
	gone, err := s.destroyJob(ctx, jobID)
	if err != nil || !gone {
		return false, err
	}
	settle, perr := strconv.ParseInt(settleText, 10, 64)
	if perr != nil {
		return true, nil // no settle time recorded: nothing more can be checked
	}
	return time.Now().Unix() >= settle, nil
}

// jobResource names a sandbox job and the time after which no VM can still
// appear or live under it: the create can take at most createWindow to
// settle server-side, and sandboxd destroys every VM at its TTL.
func jobResource(jobID string, now time.Time, ttl time.Duration) string {
	settle := now.Add(createWindow + ttl + settleMargin)
	return fmt.Sprintf("%s%s@%d", sandboxJobPrefix, jobID, settle.Unix())
}

// destroyJob destroys the VMs whose metadata carries jobID and confirms with
// a fresh listing that none is left.
func (s Sandboxd) destroyJob(ctx context.Context, jobID string) (bool, error) {
	list, err := s.Client.List(ctx)
	if err != nil {
		return false, err
	}
	var errs []error
	for _, sb := range list {
		if sb.Metadata["job_id"] != jobID {
			continue
		}
		if err := s.Client.Destroy(ctx, sb.ID); err != nil {
			errs = append(errs, err)
		}
	}
	if len(errs) > 0 {
		return false, errors.Join(errs...)
	}
	list, err = s.Client.List(ctx)
	if err != nil {
		return false, err
	}
	for _, sb := range list {
		if sb.Metadata["job_id"] == jobID {
			return false, fmt.Errorf("sandbox %s for %s still listed after destroy", sb.ID, jobID)
		}
	}
	return true, nil
}

// lineWriter splits a byte stream into lines.
type lineWriter struct {
	onLine func([]byte)
	buf    []byte
}

func (w *lineWriter) Write(p []byte) (int, error) {
	w.buf = append(w.buf, p...)
	for {
		i := bytes.IndexByte(w.buf, '\n')
		if i < 0 {
			break
		}
		w.onLine(w.buf[:i])
		w.buf = w.buf[i+1:]
	}
	if len(w.buf) > 64<<20 {
		return 0, io.ErrShortBuffer
	}
	return len(p), nil
}

func (w *lineWriter) flush() {
	if len(w.buf) > 0 {
		w.onLine(w.buf)
		w.buf = nil
	}
}
