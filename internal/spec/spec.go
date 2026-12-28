// Package spec defines the stagehand pipeline file: a small DAG of shell and
// agent stages plus an optional interval schedule. A spec is stored verbatim
// with its SHA-256; each run snapshots the bytes it was created from, so a run
// always executes the spec it started with.
//
// The shape is a subset of Gitmoot's `gitmoot pipeline` spec (name, schedule,
// env_file, env, stages, needs, timeout, retry, env_keys, cmd) plus the keys a
// standalone runner needs (cwd, and the omp agent keys).
package spec

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	yaml "gopkg.in/yaml.v3"
)

// Kind names what executes a stage.
type Kind string

const (
	KindShell Kind = "shell"
	KindAgent Kind = "agent"
)

// AgentOmp is the only agent harness in v1.
const AgentOmp = "omp"

// DefaultTimeout bounds a shell stage that sets no timeout: every stage has a
// time limit. Agent stages must set their own.
const DefaultTimeout = time.Hour

// MaxRetry bounds retry so a typo cannot loop a broken stage for hours.
const MaxRetry = 10

// OnFailContinue is the on_fail value that lets the run go on past the
// stage's failure (see Stage.OnFail).
const OnFailContinue = "continue"

// MinInterval stops a schedule from hot-looping.
const MinInterval = time.Minute

// MinAtYear and MaxAtYear bound schedule.at.
const (
	MinAtYear = 2000
	MaxAtYear = 2200
)

// DefaultAgentTools are the omp tools an agent stage gets when tools is left
// out (an empty list grants none): read (local files inside the sandbox and
// URL fetch) and web search. No tool that writes or executes is ever allowed.
var DefaultAgentTools = []string{"read", "web_search"}

// AllowedAgentTools are the read-only omp tools a stage may list.
var AllowedAgentTools = []string{"read", "web_search", "grep", "glob"}

// SearchEngines are the web search engines a stage may name: those of omp's
// (its models web/<name>) that answer without a credential and without a
// browser, neither of which the VM has.
var SearchEngines = []string{"parallel", "exa"}

// AgentSettingsFile is the name under which stagehand gives omp its settings,
// beside the stage's inputs.
const AgentSettingsFile = "omp-plain-prompt.yml"

// AgentEfforts are omp's --thinking levels.
var AgentEfforts = []string{"off", "minimal", "low", "medium", "high", "xhigh", "max", "auto"}

// Spec is one pipeline file.
type Spec struct {
	Name        string    `yaml:"name"`
	Description string    `yaml:"description,omitempty"`
	Schedule    *Schedule `yaml:"schedule,omitempty"`
	Events      *Events   `yaml:"events,omitempty"`
	// MaxRunning is how many runs of the pipeline may be running at once.
	// 0 means 1, today's one-run-at-a-time behaviour.
	MaxRunning int `yaml:"max_running,omitempty"`
	// MaxRunsPerDay is how many runs may start per UTC day, resumes
	// included. nil: no ceiling. See DayLimit.
	MaxRunsPerDay *int `yaml:"max_runs_per_day,omitempty"`
	// User is the account the shell stages run as. Empty: the runner's own.
	User    string            `yaml:"user,omitempty"`
	EnvFile string            `yaml:"env_file,omitempty"`
	Env     map[string]string `yaml:"env,omitempty"`
	Stages  []Stage           `yaml:"stages"`
}

// Schedule fires a run every Interval. Jitter adds a random [0, jitter) delay
// to each due time. At, when set, anchors the due times to At + k*Interval (for
// example a fixed weekday and hour); without it a freshly enabled pipeline runs
// at once and then every Interval. Missed slots collapse into one run.
type Schedule struct {
	Interval string `yaml:"interval" json:"interval"`
	Jitter   string `yaml:"jitter,omitempty" json:"jitter,omitempty"`
	At       string `yaml:"at,omitempty" json:"at,omitempty"`
}

// Events opts a pipeline in to being started by external events (HTTP
// trigger or `stagehand trigger`). Each accepted event queues one run; runs
// start in arrival order, up to the pipeline's max_running at once.
type Events struct {
	// MaxQueued bounds how many events may wait. Beyond it a trigger is
	// refused (nothing stored), so a burst cannot pile up unbounded work.
	MaxQueued int `yaml:"max_queued" json:"max_queued"`
}

// MaxEventQueue is the largest allowed events.max_queued.
const MaxEventQueue = 10000

// MaxRunningLimit is the largest allowed max_running.
const MaxRunningLimit = 64

// RunLimit is how many runs of the pipeline may be running at once: its
// max_running, or 1 when unset.
func (s Spec) RunLimit() int {
	if s.MaxRunning < 1 {
		return 1
	}
	return s.MaxRunning
}

// DayLimit is MaxRunsPerDay, or 0 when it is left out.
func (s Spec) DayLimit() int {
	if s.MaxRunsPerDay == nil {
		return 0
	}
	return *s.MaxRunsPerDay
}

// Stage is one node of the DAG. Exactly one of Cmd (shell) or Agent is set.
type Stage struct {
	ID      string   `yaml:"id"`
	Needs   []string `yaml:"needs,omitempty"`
	Timeout string   `yaml:"timeout,omitempty"`
	Retry   int      `yaml:"retry,omitempty"`
	EnvKeys []string `yaml:"env_keys,omitempty"`
	// OnFail "continue": once its retries are spent, the stage's failure
	// does not park the run. The stages that need it run, and the run can
	// still succeed. Unset: a failure parks the run.
	OnFail string `yaml:"on_fail,omitempty"`

	// Shell stage.
	Cmd string `yaml:"cmd,omitempty"`
	Cwd string `yaml:"cwd,omitempty"`

	// Agent stage.
	Agent      string   `yaml:"agent,omitempty"`
	Model      string   `yaml:"model,omitempty"`
	Effort     string   `yaml:"effort,omitempty"`
	Prompt     string   `yaml:"prompt,omitempty"`
	PromptFile string   `yaml:"prompt_file,omitempty"`
	Inputs     []string `yaml:"inputs,omitempty"`
	Output     string   `yaml:"output,omitempty"`
	Tools      []string `yaml:"tools,omitempty"`
	MaxCost    float64  `yaml:"max_cost,omitempty"`
	// MaxCalls caps one attempt's model calls, omp's own retries included.
	// nil: no cap. See CallLimit.
	MaxCalls *int `yaml:"max_calls,omitempty"`
	// MaxAttempts caps the stage's attempts in one run, whatever starts them
	// (retry, a waited-out usage limit, resume). nil: no cap. See AttemptLimit.
	MaxAttempts *int `yaml:"max_attempts,omitempty"`
	// SystemPrompt replaces omp's own coding-assistant text; "" keeps it.
	SystemPrompt string `yaml:"system_prompt,omitempty"`
	// MaxOutputTokens caps the output tokens one model call may ask for.
	// nil: no cap. See OutputLimit.
	MaxOutputTokens *int `yaml:"max_output_tokens,omitempty"`
	// Web false takes the internet away from the agent's VM. nil or true: the
	// VM reaches it. See NoWeb.
	Web *bool `yaml:"web,omitempty"`
	// SearchEngine is the one engine web_search asks (one of SearchEngines);
	// "" leaves it to omp, which goes on to another when one fails.
	SearchEngine string `yaml:"search_engine,omitempty"`
}

// NoWeb reports a stage whose VM must not reach the internet.
func (s Stage) NoWeb() bool { return s.Web != nil && !*s.Web }

// Kind classifies a validated stage.
func (s Stage) Kind() Kind {
	if s.Agent != "" {
		return KindAgent
	}
	return KindShell
}

// TimeoutDuration is the stage time limit (DefaultTimeout when unset).
func (s Stage) TimeoutDuration() time.Duration {
	if s.Timeout == "" {
		return DefaultTimeout
	}
	d, err := time.ParseDuration(s.Timeout)
	if err != nil || d <= 0 {
		return DefaultTimeout
	}
	return d
}

// AgentTools is the stage's tool list: DefaultAgentTools when tools is left
// out, none when it is an empty list.
func (s Stage) AgentTools() []string {
	if s.Tools == nil {
		return slices.Clone(DefaultAgentTools)
	}
	return slices.Clone(s.Tools)
}

// FileTool is the tool the agent opens its inputs with, or "" when it has
// none.
func (s Stage) FileTool() string {
	tools := s.AgentTools()
	for _, t := range []string{"read", "grep"} {
		if slices.Contains(tools, t) {
			return t
		}
	}
	return ""
}

// InlineInputs reports whether the text of the stage's inputs goes into its
// prompt: the agent has no tool that could open the files (#122).
func (s Stage) InlineInputs() bool { return len(s.Inputs) > 0 && s.FileTool() == "" }

// CallLimit is MaxCalls, or 0 when it is left out.
func (s Stage) CallLimit() int {
	if s.MaxCalls == nil {
		return 0
	}
	return *s.MaxCalls
}

// AttemptLimit is MaxAttempts, or 0 when it is left out.
func (s Stage) AttemptLimit() int {
	if s.MaxAttempts == nil {
		return 0
	}
	return *s.MaxAttempts
}

// OutputLimit is MaxOutputTokens, or 0 when it is left out.
func (s Stage) OutputLimit() int {
	if s.MaxOutputTokens == nil {
		return 0
	}
	return *s.MaxOutputTokens
}

// Load parses, normalizes and validates raw YAML. Unknown keys are errors so a
// typo fails at add time instead of being ignored.
func Load(raw []byte) (Spec, error) {
	var s Spec
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&s); err != nil {
		return Spec{}, fmt.Errorf("parse spec: %w", err)
	}
	if err := refuseBlankLimits(raw); err != nil {
		return Spec{}, err
	}
	if err := s.Validate(); err != nil {
		return Spec{}, err
	}
	return s, nil
}

// refuseBlankLimits rejects a key that limits something but has no value.
// Decoded into a Spec it looks like a missing key, which would silently grant
// the default, such as no cap or the internet, where the author meant to set
// something else.
func refuseBlankLimits(raw []byte) error {
	var doc struct {
		MaxRunsPerDay yaml.Node `yaml:"max_runs_per_day"`
		User          yaml.Node `yaml:"user"`
		Stages        []struct {
			ID          string    `yaml:"id"`
			Tools       yaml.Node `yaml:"tools"`
			MaxCalls    yaml.Node `yaml:"max_calls"`
			MaxAttempts yaml.Node `yaml:"max_attempts"`
			MaxOutput   yaml.Node `yaml:"max_output_tokens"`
			System      yaml.Node `yaml:"system_prompt"`
			Web         yaml.Node `yaml:"web"`
			Engine      yaml.Node `yaml:"search_engine"`
		} `yaml:"stages"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return fmt.Errorf("parse spec: %w", err)
	}
	blank := func(n yaml.Node) bool { return !n.IsZero() && n.ShortTag() == "!!null" }
	if blank(doc.MaxRunsPerDay) {
		return errors.New("max_runs_per_day has no value; give a number, or leave max_runs_per_day out for no ceiling")
	}
	if user := ""; !doc.User.IsZero() && (doc.User.Decode(&user) != nil || user == "") {
		return errors.New("user has no value; name an account, or leave user out to run the stages as the runner")
	}
	for _, st := range doc.Stages {
		if blank(st.Tools) {
			return fmt.Errorf("stage %q: tools has no value; use [] for no tools, or leave tools out for the default (%s)", st.ID, strings.Join(DefaultAgentTools, ", "))
		}
		if blank(st.MaxCalls) {
			return fmt.Errorf("stage %q: max_calls has no value; give a number, or leave max_calls out for no cap", st.ID)
		}
		if blank(st.MaxAttempts) {
			return fmt.Errorf("stage %q: max_attempts has no value; give a number, or leave max_attempts out for no cap", st.ID)
		}
		if blank(st.MaxOutput) {
			return fmt.Errorf("stage %q: max_output_tokens has no value; give a number, or leave max_output_tokens out for no cap", st.ID)
		}
		if blank(st.Web) {
			return fmt.Errorf("stage %q: web has no value; use false for no internet, or leave web out", st.ID)
		}
		if name := ""; !st.Engine.IsZero() && (st.Engine.Decode(&name) != nil || name == "") {
			return fmt.Errorf("stage %q: search_engine has no value; use one of %s, or leave search_engine out", st.ID, strings.Join(SearchEngines, ", "))
		}
		if text := ""; !st.System.IsZero() && (st.System.Decode(&text) != nil || strings.TrimSpace(text) == "") {
			return fmt.Errorf("stage %q: system_prompt has no text; give it, or leave system_prompt out for omp's own", st.ID)
		}
	}
	return nil
}

// Hash is the hex SHA-256 of the verbatim spec bytes.
func Hash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

var (
	nameRE  = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	stageRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,63}$`)
	// anthropicRE is a plain anthropic model: no effort suffix, no pattern.
	anthropicRE = regexp.MustCompile(`^anthropic/[A-Za-z0-9][A-Za-z0-9._-]*$`)
	envKeyRE    = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)
	fileRE      = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)
)

// Validate checks the structure. It reads no files and touches no state.
func (s Spec) Validate() error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if !nameRE.MatchString(s.Name) {
		add("name %q: use 1-64 lowercase letters, digits, '.', '_' or '-', starting with a letter or digit", s.Name)
	}
	if s.EnvFile != "" && !filepath.IsAbs(s.EnvFile) {
		add("env_file %q must be an absolute path", s.EnvFile)
	}
	for k := range s.Env {
		if err := validEnvKey(k); err != nil {
			add("env: %v", err)
		}
	}
	if s.Schedule != nil {
		if err := s.Schedule.validate(); err != nil {
			add("schedule: %v", err)
		}
	}
	if s.Events != nil && (s.Events.MaxQueued < 1 || s.Events.MaxQueued > MaxEventQueue) {
		add("events.max_queued %d must be between 1 and %d", s.Events.MaxQueued, MaxEventQueue)
	}
	if s.MaxRunning < 0 || s.MaxRunning > MaxRunningLimit {
		add("max_running %d must be between 1 and %d (0 means 1)", s.MaxRunning, MaxRunningLimit)
	}
	if s.MaxRunsPerDay != nil && *s.MaxRunsPerDay < 1 {
		add("max_runs_per_day %d must be at least 1", *s.MaxRunsPerDay)
	}
	if len(s.Stages) == 0 {
		add("stages: at least one stage is required")
	}

	ids := map[string]bool{}
	for i, st := range s.Stages {
		label := fmt.Sprintf("stages[%d]", i)
		if st.ID != "" {
			label = fmt.Sprintf("stage %q", st.ID)
		}
		if !stageRE.MatchString(st.ID) {
			add("%s: id %q: use 1-64 lowercase letters, digits, '_' or '-'", label, st.ID)
		} else if ids[st.ID] {
			add("%s: duplicate id", label)
		}
		ids[st.ID] = true
		for _, e := range st.validate() {
			add("%s: %v", label, e)
		}
	}
	for _, st := range s.Stages {
		seen := map[string]bool{}
		for _, n := range st.Needs {
			switch {
			case n == st.ID:
				add("stage %q: needs itself", st.ID)
			case !ids[n]:
				add("stage %q: needs unknown stage %q", st.ID, n)
			case seen[n]:
				add("stage %q: needs %q twice", st.ID, n)
			}
			seen[n] = true
		}
	}
	if len(errs) == 0 {
		if cycle := s.findCycle(); cycle != nil {
			add("stages: dependency cycle %s", strings.Join(cycle, " -> "))
		}
	}
	return errors.Join(errs...)
}

func (sc Schedule) validate() error {
	interval, err := time.ParseDuration(sc.Interval)
	if err != nil {
		return fmt.Errorf("interval %q: %v", sc.Interval, err)
	}
	if interval < MinInterval {
		return fmt.Errorf("interval %s is shorter than %s", interval, MinInterval)
	}
	if sc.Jitter != "" {
		jitter, err := time.ParseDuration(sc.Jitter)
		if err != nil {
			return fmt.Errorf("jitter %q: %v", sc.Jitter, err)
		}
		if jitter < 0 || jitter >= interval {
			return fmt.Errorf("jitter %s must be at least 0 and less than the interval", jitter)
		}
	}
	if sc.At != "" {
		at, err := time.Parse(time.RFC3339, sc.At)
		if err != nil {
			return fmt.Errorf("at %q: use RFC 3339, e.g. 2026-11-08T03:00:00+01:00", sc.At)
		}
		// Bounded so slot arithmetic stays far from time.Duration's ±292y.
		if at.Year() < MinAtYear || at.Year() > MaxAtYear {
			return fmt.Errorf("at %q: the year must be between %d and %d", sc.At, MinAtYear, MaxAtYear)
		}
	}
	return nil
}

// Durations returns the parsed schedule. Call only on a validated spec.
func (sc Schedule) Durations() (interval, jitter time.Duration, at time.Time) {
	interval, _ = time.ParseDuration(sc.Interval)
	if sc.Jitter != "" {
		jitter, _ = time.ParseDuration(sc.Jitter)
	}
	if sc.At != "" {
		at, _ = time.Parse(time.RFC3339, sc.At)
	}
	return interval, jitter, at
}

// ContinuesOnFailure reports whether the run goes on past this stage's
// failure (on_fail: continue).
func (st Stage) ContinuesOnFailure() bool { return st.OnFail == OnFailContinue }

func (st Stage) validate() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if st.Timeout != "" {
		if d, err := time.ParseDuration(st.Timeout); err != nil || d <= 0 {
			add("timeout %q must be a positive duration such as 10m", st.Timeout)
		}
	}
	if st.Retry < 0 || st.Retry > MaxRetry {
		add("retry %d must be between 0 and %d", st.Retry, MaxRetry)
	}
	if st.OnFail != "" && st.OnFail != OnFailContinue {
		add("on_fail %q must be %s (or unset)", st.OnFail, OnFailContinue)
	}
	for _, k := range st.EnvKeys {
		if err := validEnvKey(k); err != nil {
			add("env_keys: %v", err)
		}
	}

	switch {
	case st.Cmd != "" && st.Agent != "":
		add("set either cmd (shell stage) or agent, not both")
	case st.Cmd == "" && st.Agent == "":
		add("set cmd (shell stage) or agent")
	case st.Cmd != "":
		if st.Cwd != "" && !filepath.IsAbs(st.Cwd) {
			add("cwd %q must be an absolute path", st.Cwd)
		}
		for key, set := range map[string]bool{
			"model": st.Model != "", "effort": st.Effort != "", "prompt": st.Prompt != "",
			"prompt_file": st.PromptFile != "", "inputs": len(st.Inputs) > 0, "output": st.Output != "",
			"tools": st.Tools != nil, "max_cost": st.MaxCost != 0, "max_calls": st.MaxCalls != nil,
			"max_attempts": st.MaxAttempts != nil, "max_output_tokens": st.MaxOutputTokens != nil,
			"system_prompt": st.SystemPrompt != "", "web": st.Web != nil,
			"search_engine": st.SearchEngine != "",
		} {
			if set {
				add("%s is only for agent stages", key)
			}
		}
	default:
		errs = append(errs, st.validateAgent()...)
	}
	return errs
}

func (st Stage) validateAgent() []error {
	var errs []error
	add := func(format string, args ...any) { errs = append(errs, fmt.Errorf(format, args...)) }

	if st.Agent != AgentOmp {
		add("agent %q: only %q is supported", st.Agent, AgentOmp)
	}
	if st.Cwd != "" {
		add("cwd is only for shell stages")
	}
	if len(st.EnvKeys) > 0 {
		add("env_keys: agent stages receive no environment or secrets")
	}
	if (st.Prompt == "") == (st.PromptFile == "") {
		add("set exactly one of prompt or prompt_file")
	}
	if st.Output == "" {
		add("output is required: the JSON file the runner writes from the agent's final answer")
	} else if err := validFileName(st.Output); err != nil {
		add("output: %v", err)
	}
	for _, in := range st.Inputs {
		if err := validFileName(in); err != nil {
			add("inputs: %v", err)
		}
		if in == st.Output {
			add("output %q is also an input; the runner replaces output, so give it its own name", in)
		}
	}
	if st.Timeout == "" {
		add("timeout is required for agent stages")
	}
	if st.MaxCost <= 0 {
		add("max_cost is required for agent stages and must be positive")
	}
	if st.MaxCalls != nil && *st.MaxCalls < 1 {
		add("max_calls %d must be at least 1", *st.MaxCalls)
	}
	if st.MaxAttempts != nil && *st.MaxAttempts < 1 {
		add("max_attempts %d must be at least 1", *st.MaxAttempts)
	}
	if st.MaxOutputTokens != nil {
		if *st.MaxOutputTokens < 1 {
			add("max_output_tokens %d must be at least 1", *st.MaxOutputTokens)
		}
		if !anthropicRE.MatchString(st.Model) {
			add("max_output_tokens needs model: anthropic/<model>; for other models the runner cannot hold it")
		}
	}
	if st.Effort != "" && !slices.Contains(AgentEfforts, st.Effort) {
		add("effort %q: use one of %s", st.Effort, strings.Join(AgentEfforts, ", "))
	}
	for _, t := range st.Tools {
		if !slices.Contains(AllowedAgentTools, t) {
			add("tools: %q is not allowed; agent stages may use only %s", t, strings.Join(AllowedAgentTools, ", "))
		}
	}
	if st.SearchEngine != "" {
		if !slices.Contains(SearchEngines, st.SearchEngine) {
			add("search_engine %q: use one of %s", st.SearchEngine, strings.Join(SearchEngines, ", "))
		}
		if !slices.Contains(st.AgentTools(), "web_search") {
			add("search_engine needs web_search in tools")
		}
		if !st.InlineInputs() && slices.Contains(st.Inputs, AgentSettingsFile) {
			add("inputs: with search_engine, stagehand gives omp its settings as %s; use another name", AgentSettingsFile)
		}
	}
	if st.NoWeb() && slices.Contains(st.AgentTools(), "web_search") {
		add("web: false does not go with the web_search tool; list tools without it (left out, tools are %s)", strings.Join(DefaultAgentTools, ", "))
	}
	return errs
}

func validEnvKey(k string) error {
	if !envKeyRE.MatchString(k) {
		return fmt.Errorf("%q is not a valid variable name", k)
	}
	if strings.HasPrefix(strings.ToUpper(k), "STAGEHAND_") {
		return fmt.Errorf("%q: the STAGEHAND_ prefix is reserved", k)
	}
	return nil
}

// validFileName accepts a plain file name in the run work directory.
func validFileName(name string) error {
	if !fileRE.MatchString(name) || strings.Contains(name, "..") {
		return fmt.Errorf("%q must be a plain file name (letters, digits, '.', '_', '-'), no directories", name)
	}
	return nil
}

// Stage returns the stage with the given id.
func (s Spec) Stage(id string) (Stage, bool) {
	for _, st := range s.Stages {
		if st.ID == id {
			return st, true
		}
	}
	return Stage{}, false
}

// Dependents returns id and every stage that transitively needs it, in spec
// order.
func (s Spec) Dependents(id string) []string {
	set := map[string]bool{id: true}
	for changed := true; changed; {
		changed = false
		for _, st := range s.Stages {
			if set[st.ID] {
				continue
			}
			for _, n := range st.Needs {
				if set[n] {
					set[st.ID] = true
					changed = true
					break
				}
			}
		}
	}
	var out []string
	for _, st := range s.Stages {
		if set[st.ID] {
			out = append(out, st.ID)
		}
	}
	return out
}

// InDependencyOrder returns the indexes of s.Stages so that each stage comes
// after every stage it needs, keeping spec order where the needs allow. The
// spec must be valid: Load refuses cycles and unknown needs.
func (s Spec) InDependencyOrder() []int {
	index := make(map[string]int, len(s.Stages))
	for i, st := range s.Stages {
		index[st.ID] = i
	}
	placed := make([]bool, len(s.Stages))
	out := make([]int, 0, len(s.Stages))
	var place func(i int)
	place = func(i int) {
		if placed[i] {
			return
		}
		placed[i] = true
		for _, n := range s.Stages[i].Needs {
			if j, ok := index[n]; ok {
				place(j)
			}
		}
		out = append(out, i)
	}
	for i := range s.Stages {
		place(i)
	}
	return out
}

func (s Spec) findCycle() []string {
	needs := map[string][]string{}
	for _, st := range s.Stages {
		needs[st.ID] = st.Needs
	}
	const (
		unvisited = iota
		active
		done
	)
	state := map[string]int{}
	var stack []string
	var visit func(string) []string
	visit = func(id string) []string {
		state[id] = active
		stack = append(stack, id)
		for _, n := range needs[id] {
			switch state[n] {
			case active:
				i := slices.Index(stack, n)
				return append(slices.Clone(stack[i:]), n)
			case unvisited:
				if c := visit(n); c != nil {
					return c
				}
			}
		}
		stack = stack[:len(stack)-1]
		state[id] = done
		return nil
	}
	for _, st := range s.Stages {
		if state[st.ID] == unvisited {
			if c := visit(st.ID); c != nil {
				return c
			}
		}
	}
	return nil
}
