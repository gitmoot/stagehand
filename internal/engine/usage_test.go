package engine

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/gitmoot/stagehand/internal/spec"
	"github.com/gitmoot/stagehand/internal/stage"
)

type usageExecutor struct{ usage *stage.Usage }

func (u usageExecutor) Execute(context.Context, stage.Job) stage.Result {
	return stage.Result{Outcome: stage.Failed, InputTokens: 7, Usage: u.usage}
}

// What an attempt knows of its model calls reaches show --json, for a failed
// attempt too; a stage that calls no model shows nothing.
func TestShowTellsHowFarTheUsageCanBeTrusted121(t *testing.T) {
	calls := int64(3)
	for name, c := range map[string]struct {
		usage *stage.Usage
		want  string
	}{
		"counted":     {&stage.Usage{ModelCalls: &calls, Models: []string{"m-1", "m-2"}, AnsweredBy: []string{"m-1"}, ProviderRequests: &calls}, `{"complete":false,"model_calls":3,"models_called":["m-1","m-2"],"answered_by":["m-1"],"provider_requests":3}`},
		"not counted": {&stage.Usage{Models: []string{}, AnsweredBy: []string{}}, `{"complete":false,"model_calls":null,"models_called":[],"answered_by":[],"provider_requests":null}`},
		"no model":    {nil, ""},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, nil)
			h.eng.Executors = map[spec.Kind]stage.Executor{spec.KindShell: usageExecutor{c.usage}}
			h.add("name: p\nstages:\n  - {id: a, cmd: x}\n", true)
			d := h.runToEnd(h.start("p"))
			raw, err := json.Marshal(d.Stages[0].Attempts[0])
			if err != nil {
				t.Fatal(err)
			}
			var got struct {
				InputTokens int64           `json:"input_tokens"`
				Usage       json.RawMessage `json:"usage"`
			}
			if err := json.Unmarshal(raw, &got); err != nil || got.InputTokens != 7 || string(got.Usage) != c.want {
				t.Errorf("attempt %s, %v; want usage %s", raw, err, c.want)
			}
		})
	}
}
