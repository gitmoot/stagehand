package spec

import (
	"slices"
	"strings"
	"testing"
)

const valid = `
name: news-research
description: weekly research
schedule: {interval: 168h, jitter: 30m}
env_file: /etc/stagehand/news.env
env: {LIMIT: "50"}
stages:
  - id: export
    cmd: ./export.sh
    cwd: /srv/app
    timeout: 10m
    retry: 1
    env_keys: [DB_URL, LIMIT]
  - id: research
    needs: [export]
    agent: omp
    model: anthropic/claude-opus-5-5
    effort: high
    prompt_file: prompts/research.md
    inputs: [rows.json]
    output: decisions.json
    tools: [read, web_search]
    max_cost: 5
    timeout: 50m
    on_fail: continue
  - id: write
    needs: [research]
    cmd: ./apply.sh
`

func TestValidSpecLoads(t *testing.T) {
	sp, err := Load([]byte(valid))
	if err != nil {
		t.Fatal(err)
	}
	if sp.Stages[1].Kind() != KindAgent || sp.Stages[0].Kind() != KindShell {
		t.Error("kinds")
	}
	if !sp.Stages[1].ContinuesOnFailure() || sp.Stages[0].ContinuesOnFailure() {
		t.Error("on_fail: continue not read")
	}
	if got := sp.Dependents("research"); strings.Join(got, ",") != "research,write" {
		t.Errorf("Dependents = %v", got)
	}
}

func TestEmptyToolsListGrantsNone(t *testing.T) {
	for _, c := range []struct {
		name, line string
		want       []string
	}{
		{"left out", "", DefaultAgentTools},
		{"empty list", "    tools: []\n", nil},
		{"listed", "    tools: [grep]\n", []string{"grep"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, err := Load([]byte("name: p\nstages:\n  - id: a\n    agent: omp\n    prompt: x\n    output: o.json\n    max_cost: 1\n    timeout: 1m\n" + c.line))
			if err != nil {
				t.Fatal(err)
			}
			if got := s.Stages[0].AgentTools(); !slices.Equal(got, c.want) {
				t.Errorf("tools %q, want %q", got, c.want)
			}
		})
	}
}

func TestWebFalseTakesTheInternetAway163(t *testing.T) {
	for line, want := range map[string]bool{
		"":                false,
		"    web: true\n": false,
		"    tools: [read, grep]\n    web: false\n": true,
		"    tools: []\n    web: false\n":           true,
	} {
		s, err := Load([]byte("name: p\nstages:\n  - id: a\n    agent: omp\n    prompt: x\n    output: o.json\n    max_cost: 1\n    timeout: 1m\n" + line))
		if err != nil {
			t.Errorf("%q: %v", line, err)
		} else if got := s.Stages[0].NoWeb(); got != want {
			t.Errorf("%q: NoWeb %v, want %v", line, got, want)
		}
	}
}

// Without read or grep the inputs go into the prompt, so none can take the
// place of omp's settings file.
func TestSettingsNameIsFreeForInputsInThePrompt(t *testing.T) {
	raw := "name: p\nstages:\n  - {id: g, cmd: x}\n  - {id: a, needs: [g], agent: omp, prompt: x, inputs: [omp-plain-prompt.yml], output: o.json, max_cost: 1, timeout: 1m, tools: [web_search], search_engine: exa}\n"
	if _, err := Load([]byte(raw)); err != nil {
		t.Error(err)
	}
}

func TestInvalidSpecs(t *testing.T) {
	cases := []struct {
		name, yaml, want string
	}{
		{"unknown key", "name: p\nstages:\n  - {id: a, cmd: x, comand: y}\n", "comand"},
		{"no stages", "name: p\n", "at least one stage"},
		{"bad name", "name: P Q\nstages:\n  - {id: a, cmd: x}\n", "name"},
		{"duplicate id", "name: p\nstages:\n  - {id: a, cmd: x}\n  - {id: a, cmd: y}\n", "duplicate"},
		{"unknown need", "name: p\nstages:\n  - {id: a, cmd: x, needs: [b]}\n", "unknown stage"},
		{"cycle", "name: p\nstages:\n  - {id: a, cmd: x, needs: [b]}\n  - {id: b, cmd: x, needs: [a]}\n", "cycle"},
		{"both executors", "name: p\nstages:\n  - {id: a, cmd: x, agent: omp}\n", "not both"},
		{"no executor", "name: p\nstages:\n  - {id: a}\n", "set cmd"},
		{"relative cwd", "name: p\nstages:\n  - {id: a, cmd: x, cwd: rel}\n", "absolute"},
		{"agent key on shell", "name: p\nstages:\n  - {id: a, cmd: x, max_cost: 1}\n", "only for agent"},
		{"negative max_running", "name: p\nmax_running: -1\nstages:\n  - {id: a, cmd: x}\n", "max_running -1"},
		{"max_running over limit", "name: p\nmax_running: 65\nstages:\n  - {id: a, cmd: x}\n", "max_running 65"},
		{"reserved env", "name: p\nstages:\n  - {id: a, cmd: x, env_keys: [STAGEHAND_WORK]}\n", "reserved"},
		{"retry too high", "name: p\nstages:\n  - {id: a, cmd: x, retry: 99}\n", "retry"},
		{"on_fail value", "name: p\nstages:\n  - {id: a, cmd: x, on_fail: skip}\n", `on_fail "skip"`},
		{"on_fail case", "name: p\nstages:\n  - {id: a, cmd: x, on_fail: Continue}\n", `on_fail "Continue"`},
		{"short interval", "name: p\nschedule: {interval: 10s}\nstages:\n  - {id: a, cmd: x}\n", "shorter"},
		{"jitter too big", "name: p\nschedule: {interval: 1h, jitter: 2h}\nstages:\n  - {id: a, cmd: x}\n", "jitter"},
		{"agent without cap", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, timeout: 1m}\n", "max_cost"},
		{"agent without timeout", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1}\n", "timeout is required"},
		{"agent without output", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, max_cost: 1, timeout: 1m}\n", "output is required"},
		{"agent write tool", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, tools: [bash]}\n", "not allowed"},
		{"agent env", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, env_keys: [A]}\n", "no environment"},
		{"output path", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: ../o.json, max_cost: 1, timeout: 1m}\n", "plain file name"},
		{"two prompts", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, prompt_file: y, output: o.json, max_cost: 1, timeout: 1m}\n", "exactly one"},
		{"output is an input", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, inputs: [rows.json], output: rows.json, max_cost: 1, timeout: 1m}\n", "also an input"},
		{"tools without a value", "name: p\nstages:\n  - id: a\n    agent: omp\n    prompt: x\n    output: o.json\n    max_cost: 1\n    timeout: 1m\n    tools:\n", "tools has no value"},
		{"tools on a shell stage", "name: p\nstages:\n  - {id: a, cmd: 'true', tools: []}\n", "tools is only for agent stages"},
		{"max_runs_per_day zero", "name: p\nmax_runs_per_day: 0\nstages:\n  - {id: a, cmd: x}\n", "max_runs_per_day 0 must be at least 1"},
		{"max_runs_per_day without a value", "name: p\nmax_runs_per_day:\nstages:\n  - {id: a, cmd: x}\n", "max_runs_per_day has no value"},
		{"user without a value", "name: p\nuser:\nstages:\n  - {id: a, cmd: x}\n", "user has no value"},
		{"empty user", "name: p\nuser: \"\"\nstages:\n  - {id: a, cmd: x}\n", "user has no value"},
		{"max_calls zero", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_calls: 0}\n", "max_calls 0 must be at least 1"},
		{"max_calls without a value", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_calls: }\n", "max_calls has no value"},
		{"max_calls on a shell stage", "name: p\nstages:\n  - {id: a, cmd: 'true', max_calls: 3}\n", "max_calls is only for agent stages"},
		{"max_attempts zero", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_attempts: 0}\n", "max_attempts 0 must be at least 1"},
		{"max_attempts without a value", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_attempts: }\n", "max_attempts has no value"},
		{"max_attempts on a shell stage", "name: p\nstages:\n  - {id: a, cmd: 'true', max_attempts: 1}\n", "max_attempts is only for agent stages"},
		{"max_output_tokens zero", "name: p\nstages:\n  - {id: a, agent: omp, model: anthropic/claude-opus-5-6, prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_output_tokens: 0}\n", "max_output_tokens 0 must be at least 1"},
		{"max_output_tokens without a value", "name: p\nstages:\n  - {id: a, agent: omp, model: anthropic/claude-opus-5-6, prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_output_tokens: }\n", "max_output_tokens has no value"},
		{"system_prompt without a value", "name: p\nstages:\n  - {id: a, agent: omp, model: anthropic/claude-opus-5-6, prompt: x, output: o.json, max_cost: 1, timeout: 1m, system_prompt: }\n", "system_prompt has no text"},
		{"system_prompt blank", "name: p\nstages:\n  - {id: a, agent: omp, model: anthropic/claude-opus-5-6, prompt: x, output: o.json, max_cost: 1, timeout: 1m, system_prompt: ' '}\n", "system_prompt has no text"},
		{"max_output_tokens with model openai-codex/gpt-6.2-sol", "name: p\nstages:\n  - {id: a, agent: omp, model: 'openai-codex/gpt-6.2-sol', prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_output_tokens: 9}\n", "needs model: anthropic/<model>"},
		{"max_output_tokens with model anthropic/claude-opus-5-6:high", "name: p\nstages:\n  - {id: a, agent: omp, model: 'anthropic/claude-opus-5-6:high', prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_output_tokens: 9}\n", "needs model: anthropic/<model>"},
		{"max_output_tokens with model anthropic/*", "name: p\nstages:\n  - {id: a, agent: omp, model: 'anthropic/*', prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_output_tokens: 9}\n", "needs model: anthropic/<model>"},
		{"max_output_tokens with model claude-opus-5-6", "name: p\nstages:\n  - {id: a, agent: omp, model: 'claude-opus-5-6', prompt: x, output: o.json, max_cost: 1, timeout: 1m, max_output_tokens: 9}\n", "needs model: anthropic/<model>"},
		{"web false with the default tools", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, web: false}\n", "web: false does not go with the web_search tool"},
		{"web false with web_search", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, tools: [read, web_search], web: false}\n", "web: false does not go with the web_search tool"},
		{"web without a value", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, tools: [read], web: }\n", "web has no value"},
		{"web on a shell stage", "name: p\nstages:\n  - {id: a, cmd: 'true', web: false}\n", "web is only for agent stages"},
		{"search_engine unknown", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, search_engine: google}\n", `search_engine "google": use one of parallel, exa`},
		{"search_engine without web_search", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, tools: [read], search_engine: exa}\n", "search_engine needs web_search in tools"},
		{"search_engine with an input under the settings' name", "name: p\nstages:\n  - {id: g, cmd: x}\n  - {id: a, needs: [g], agent: omp, prompt: x, inputs: [omp-plain-prompt.yml], output: o.json, max_cost: 1, timeout: 1m, search_engine: exa}\n", "use another name"},
		{"search_engine without a value", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, search_engine: }\n", "search_engine has no value"},
		{"search_engine empty", "name: p\nstages:\n  - {id: a, agent: omp, prompt: x, output: o.json, max_cost: 1, timeout: 1m, search_engine: ''}\n", "search_engine has no value"},
		{"search_engine on a shell stage", "name: p\nstages:\n  - {id: a, cmd: 'true', search_engine: exa}\n", "search_engine is only for agent stages"},
		{"max_output_tokens on a shell stage", "name: p\nstages:\n  - {id: a, cmd: 'true', max_output_tokens: 1}\n", "max_output_tokens is only for agent stages"},
		{"system_prompt on a shell stage", "name: p\nstages:\n  - {id: a, cmd: 'true', system_prompt: x}\n", "system_prompt is only for agent stages"},
		{"ancient anchor", "name: p\nschedule: {interval: 1h, at: '1700-01-01T00:00:00Z'}\nstages:\n  - {id: a, cmd: x}\n", "between 2000"},
		{"other agent", "name: p\nstages:\n  - {id: a, agent: codex, prompt: x, output: o.json, max_cost: 1, timeout: 1m}\n", "only \"omp\""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := Load([]byte(c.yaml))
			if err == nil {
				t.Fatalf("accepted:\n%s", c.yaml)
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("error %q does not mention %q", err, c.want)
			}
		})
	}
}
