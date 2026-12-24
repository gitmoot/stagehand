package modelgw

import (
	"bytes"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"testing/iotest"
)

const (
	sseStart = "event: message_start\ndata: {\"type\":\"message_start\"}\n\n"
	sseEnd   = "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
)

// The record names who the provider said answered, and how many requests it
// got. What a call did not say is unknown, never filled in (#148).
func TestCallsSayWhoAnswered148(t *testing.T) {
	type answer struct {
		status int
		header map[string]string
		body   string
	}
	stream := map[string]string{"Content-Type": "text/event-stream; charset=utf-8"}
	said := func(json string) string { return sseStart + ": omp-upstream " + json + "\n\n" + sseEnd }
	n := func(i int64) *int64 { return &i }
	for name, c := range map[string]struct {
		answers  []answer
		by       []string
		requests *int64
	}{
		"no call":                  {nil, nil, n(0)},
		"whole answer":             {[]answer{{200, map[string]string{"X-Omp-Upstream-Model": "m-1", "X-Omp-Upstream-Attempts": "2"}, "{}"}}, []string{"m-1"}, n(2)},
		"stream":                   {[]answer{{200, stream, said(`{"model":"m-1","attempts":2}`)}}, []string{"m-1"}, n(2)},
		"two calls, two models":    {[]answer{{200, stream, said(`{"model":"m-1","attempts":1}`)}, {200, stream, said(`{"model":"m-2","attempts":3}`)}}, []string{"m-1", "m-2"}, n(4)},
		"several models in one":    {[]answer{{200, map[string]string{"X-Omp-Upstream-Model": "m-1", "X-Omp-Upstream-Models": `["m-1","m-2"]`, "X-Omp-Upstream-Attempts": "1"}, "{}"}}, []string{"m-1", "m-2"}, n(1)},
		"several in a stream":      {[]answer{{200, stream, said(`{"model":"m-1","models":["m-1","m-2"],"attempts":1}`)}}, []string{"m-1", "m-2"}, n(1)},
		"no name":                  {[]answer{{200, stream, said(`{"model":null,"attempts":1}`)}}, []string{"unknown"}, n(1)},
		"no count":                 {[]answer{{200, stream, said(`{"model":"m-1"}`)}, {200, stream, said(`{"model":"m-1","attempts":1}`)}}, []string{"m-1"}, nil},
		"old gateway":              {[]answer{{200, nil, "{}"}, {200, stream, sseStart + sseEnd}}, []string{"unknown"}, nil},
		"stream cut before it":     {[]answer{{200, stream, said(`{"model":"m-1","attempts":1}`)}, {200, stream, sseStart}}, []string{"m-1", "unknown"}, nil},
		"comment cut off":          {[]answer{{200, stream, sseStart + `: omp-upstream {"model":"m-1","attempts":1}`}}, []string{"unknown"}, nil},
		"a refusal, then ok":       {[]answer{{429, map[string]string{"X-Omp-Upstream-Attempts": "1"}, "{}"}, {200, stream, said(`{"model":"m-1","attempts":1}`)}}, []string{"m-1"}, n(2)},
		"an error without a count": {[]answer{{502, nil, "{}"}, {200, stream, said(`{"model":"m-1","attempts":1}`)}}, []string{"m-1", "unknown"}, nil},
		"a 5xx that names nobody":  {[]answer{{502, map[string]string{"X-Omp-Upstream-Attempts": "1"}, "{}"}, {200, stream, said(`{"model":"m-1","attempts":1}`)}}, []string{"m-1", "unknown"}, n(2)},
		"a 499 that names nobody":  {[]answer{{499, map[string]string{"X-Omp-Upstream-Attempts": "1"}, "{}"}}, []string{"unknown"}, n(1)},
		"a 5xx that names one":     {[]answer{{500, map[string]string{"X-Omp-Upstream-Model": "m-1", "X-Omp-Upstream-Attempts": "1"}, "{}"}}, []string{"m-1"}, n(1)},
		"counts that are none":     {[]answer{{200, map[string]string{"X-Omp-Upstream-Model": "m-1", "X-Omp-Upstream-Attempts": "0"}, "{}"}, {200, stream, said(`{"model":"m-1","attempts":-1}`)}}, []string{"m-1"}, nil},
		"the text says it":         {[]answer{{200, stream, "data: {\"text\":\"\\n: omp-upstream {}\"}\n\ndata: : omp-upstream {\"model\":\"m-9\",\"attempts\":9}\n\n" + said(`{"model":"m-1","attempts":1}`)}}, []string{"m-1"}, n(1)},
		"only the first counts":    {[]answer{{200, stream, said(`{"model":"m-1","attempts":1}`) + said(`{"model":"m-9","attempts":9}`)}}, []string{"m-1"}, n(1)},
		"not JSON, then right":     {[]answer{{200, stream, ": omp-upstream {\n\n" + said(`{"model":"m-1","attempts":1}`)}}, []string{"m-1"}, n(1)},
	} {
		t.Run(name, func(t *testing.T) {
			left := slices.Clone(c.answers)
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				a := left[0]
				left = left[1:]
				for k, v := range a.header {
					w.Header().Set(k, v)
				}
				w.WriteHeader(a.status)
				io.WriteString(w, a.body)
			}))
			defer up.Close()
			addr := freeAddr(t)
			s := mustOpen(t, newGateway(t, addr, up.URL), strings.Repeat("t", 40))
			for _, a := range c.answers {
				resp := post(t, addr, strings.Repeat("t", 40))
				got, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				if err != nil || string(got) != a.body {
					t.Fatalf("the answer changed on its way: %q, %v; want %q", got, err, a.body)
				}
			}
			got := s.Calls()
			if requests := got.ProviderRequests(); !slices.Equal(got.AnsweredBy, c.by) || !reflect.DeepEqual(requests, c.requests) {
				t.Errorf("answered by %q, provider requests %v; want %q, %v", got.AnsweredBy, deref(requests), c.by, deref(c.requests))
			}
		})
	}
}

func deref(n *int64) any {
	if n == nil {
		return "nil"
	}
	return *n
}

// However the stream is cut into reads, every byte passes unchanged and the
// comment is found exactly when it is there as a whole line of its own.
func TestCommentIsFoundHoweverTheStreamIsCut148(t *testing.T) {
	const seed = 148
	rnd := rand.New(rand.NewPCG(seed, seed))
	comment := `: omp-upstream {"model":"m-1","attempts":7}`
	lines := []string{"", "data: x", ": ping", ":", ": omp-upstream", ": omp-upstream ", ": omp-upstream x", " " + comment, "data: " + comment, comment[:20],
		strings.Repeat("y", 5000), ": omp-upstream " + strings.Repeat(" ", 5000) + `{"model":"m-9","attempts":9}`, "data: \u2028", "\r"}
	found := 0
	for i := range 500 {
		var text []string
		for range rnd.IntN(12) {
			text = append(text, lines[rnd.IntN(len(lines))])
		}
		want := rnd.IntN(2) == 0
		if want {
			text = slices.Insert(text, rnd.IntN(len(text)+1), comment)
		}
		in := strings.Join(append(text, ""), "\n")
		var src io.Reader = strings.NewReader(in)
		if rnd.IntN(4) == 0 {
			src = iotest.DataErrReader(iotest.OneByteReader(src))
		}
		var got []upstreamReport
		r := &commentReader{ReadCloser: io.NopCloser(src), found: func(u upstreamReport) { got = append(got, u) }}
		var out bytes.Buffer
		for {
			b := make([]byte, 1+rnd.IntN(3000)>>rnd.IntN(12))
			k, err := r.Read(b)
			out.Write(b[:k])
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		if out.String() != in {
			t.Fatalf("seed %d case %d: %d bytes in, %d other bytes out", seed, i, len(in), out.Len())
		}
		if (len(got) == 1) != want || want && (got[0].Model != "m-1" || *got[0].Attempts != 7) {
			t.Fatalf("seed %d case %d: found %v, want it %t, in %.300q", seed, i, got, want, in)
		}
		found += len(got)
	}
	if found < 100 || found > 400 {
		t.Fatalf("%d of 500 cases had the comment; the test no longer covers both", found)
	}
}
