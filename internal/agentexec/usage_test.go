package agentexec

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/gitmoot/stagehand/internal/modelgw"
	"github.com/gitmoot/stagehand/internal/stage"
)

// The totals count as complete only when every call that was not refused has
// an answer with its usage (#121).
func TestUsageIsCompleteOnlyWhenEveryCallIsAccounted121(t *testing.T) {
	answer := msg(`{"ok":true}`, 0.1)
	noUsage := `{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"{\"ok\":true}"}]}}`
	unpriced := `{"type":"message_end","message":{"role":"assistant","stopReason":"stop","content":[{"type":"text","text":"{\"ok\":true}"}],"usage":{"input":100,"output":10,"cost":{"total":0}}}}`
	cut := `{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"stream cut","content":[],"usage":{"input":100,"output":1}}}`
	for name, c := range map[string]struct {
		calls []string // the upstream answer to each call: a model, model/who answered/provider requests, "none" or an error status
		lines []string
		want  string
	}{
		"every call answered": {[]string{"m-1", "m-1"}, []string{answer, answer, end}, `{"complete":true,"model_calls":2,"models_called":["m-1"],"answered_by":["unknown"],"provider_requests":null}`},
		"a call refused":      {[]string{"429", "m-1"}, []string{answer, end}, `{"complete":true,"model_calls":2,"models_called":["m-1"],"answered_by":["unknown"],"provider_requests":null}`},
		"a call lost in 502":  {[]string{"502", "m-1"}, []string{answer, end}, `{"complete":false,"model_calls":2,"models_called":["m-1"],"answered_by":["unknown"],"provider_requests":null}`},
		"a caller gone":       {[]string{"499", "m-1"}, []string{answer, end}, `{"complete":false,"model_calls":2,"models_called":["m-1"],"answered_by":["unknown"],"provider_requests":null}`},
		"no price":            {[]string{"m-1"}, []string{unpriced, end}, `{"complete":false,"model_calls":1,"models_called":["m-1"],"answered_by":["unknown"],"provider_requests":null}`},
		"another model too":   {[]string{"m-1", "m-2"}, []string{answer, answer, end}, `{"complete":true,"model_calls":2,"models_called":["m-1","m-2"],"answered_by":["unknown"],"provider_requests":null}`},
		"no model named":      {[]string{"none"}, []string{answer, end}, `{"complete":true,"model_calls":1,"models_called":[],"answered_by":["unknown"],"provider_requests":null}`},
		"an answer cut off":   {[]string{"m-1", "m-1"}, []string{cut, answer, end}, `{"complete":false,"model_calls":2,"models_called":["m-1"],"answered_by":["unknown"],"provider_requests":null}`},
		"no usage stated":     {[]string{"m-1"}, []string{noUsage, end}, `{"complete":false,"model_calls":1,"models_called":["m-1"],"answered_by":["unknown"],"provider_requests":null}`},
		"a call by a tool":    {[]string{"m-1", "m-1"}, []string{answer, end}, `{"complete":false,"model_calls":2,"models_called":["m-1"],"answered_by":["unknown"],"provider_requests":null}`},
		"the provider's say":  {[]string{"m-1/m-9/3", "m-1/m-1/1"}, []string{answer, answer, end}, `{"complete":true,"model_calls":2,"models_called":["m-1"],"answered_by":["m-9","m-1"],"provider_requests":4}`},
	} {
		t.Run(name, func(t *testing.T) {
			f, be, addr := newFake(t)
			f.ompLines = c.lines
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch m := r.Header.Get("X-Test-Answer"); m {
				case "none":
				case "429", "499", "502":
					w.Header().Set("X-Litellm-Model-Id", "m-failed")
					status, _ := strconv.Atoi(m)
					w.WriteHeader(status)
				default:
					said := strings.Split(m, "/")
					w.Header().Set("X-Litellm-Model-Id", said[0])
					if len(said) == 3 {
						w.Header().Set("X-Omp-Upstream-Model", said[1])
						w.Header().Set("X-Omp-Upstream-Attempts", said[2])
					}
				}
			}))
			t.Cleanup(up.Close)
			gw, err := modelgw.NewGateway(addr, up.URL, nil)
			if err != nil {
				t.Fatal(err)
			}
			be.Gateway = gw
			f.ompHook = func(env map[string]any) {
				for i, answer := range append([]string{"list"}, c.calls...) {
					method := "POST"
					if i == 0 {
						method = "GET" // the model list: no call, whatever it names
					}
					req, _ := http.NewRequest(method, "http://"+addr+"/v1/messages", strings.NewReader("{}"))
					req.Header.Set("X-Api-Key", fmt.Sprint(env["ANTHROPIC_API_KEY"]))
					req.Header.Set("X-Test-Answer", answer)
					resp, err := http.DefaultClient.Do(req)
					if err != nil {
						t.Error(err)
						return
					}
					resp.Body.Close()
				}
			}
			res := Executor{Backend: be}.Execute(context.Background(), newJob(t, 1))
			if got, _ := json.Marshal(res.Usage); string(got) != c.want {
				t.Errorf("%s (%s): usage %s, want %s", res.Outcome, res.Summary, got, c.want)
			}
		})
	}
}

func TestUsageWithoutACountOrACall121(t *testing.T) {
	// The local executor sees no calls, so it cannot vouch for the totals.
	be := &fakeBackend{lines: []string{msg(`{"ok":true}`, 0.1), end}}
	res := Executor{Backend: be}.Execute(context.Background(), newJob(t, 1))
	if got, _ := json.Marshal(res.Usage); res.Outcome != stage.Succeeded || string(got) != `{"complete":false,"model_calls":null,"models_called":[],"answered_by":[],"provider_requests":null}` {
		t.Errorf("uncounted: %s, usage %s", res.Outcome, got)
	}
	job := newJob(t, 1)
	job.Stage.Inputs = []string{"missing.json"}
	res = Executor{Backend: &fakeBackend{}}.Execute(context.Background(), job)
	if got, _ := json.Marshal(res.Usage); string(got) != `{"complete":true,"model_calls":0,"models_called":[],"answered_by":[],"provider_requests":0}` {
		t.Errorf("failed before omp: usage %s", got)
	}
	// Nor was one made when the run gateway cannot open.
	_, sb, addr := newFake(t)
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	res = Executor{Backend: sb}.Execute(context.Background(), newJob(t, 1))
	if got, _ := json.Marshal(res.Usage); res.Outcome != stage.Failed || string(got) != `{"complete":true,"model_calls":0,"models_called":[],"answered_by":[],"provider_requests":0}` {
		t.Errorf("%s (%s), gateway port taken: usage %s", res.Outcome, res.Summary, got)
	}
}
