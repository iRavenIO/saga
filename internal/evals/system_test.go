package evals

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/store"
)

func TestRequest_System(t *testing.T) {
	for name, c := range map[string]struct {
		input, want string
		keep        bool
	}{
		"a plain text": {input: "hello", want: `{"model":"fast","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"hello"}]}`},
		"its own system messages go, wherever they stand": {
			input: `{"system":"old","messages":[{"role":"system","content":"old"},{"role":"user","content":"q"},{"role":"developer","content":"old"}]}`,
			want:  `{"model":"fast","messages":[{"role":"system","content":"be brief"},{"role":"user","content":"q"}]}`},
		"no tool and no form of the answer": {
			input: `{"tools":[1],"tool_choice":"auto","parallel_tool_calls":true,"functions":[1],"function_call":"auto","response_format":{"type":"json_object"},"top_p":0.5,"messages":[{"role":"user","content":"q"}]}`,
			want:  `{"model":"fast","top_p":0.5,"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"q"}]}`},
		"tools are kept when asked for": {keep: true,
			input: `{"tools":[1],"tool_choice":"auto","response_format":{"type":"json_object"},"messages":[{"role":"user","content":"q"}]}`,
			want:  `{"model":"fast","tools":[1],"tool_choice":"auto","response_format":{"type":"json_object"},"messages":[{"role":"system","content":"be brief"},{"role":"user","content":"q"}]}`},
		"a message is sent as it is": {
			input: `{"messages":[{"role":"user","name":"ada","content":[{"type":"text","text":"q"}]}]}`,
			want:  `{"model":"fast","messages":[{"role":"system","content":"be brief"},{"role":"user","name":"ada","content":[{"type":"text","text":"q"}]}]}`},
	} {
		t.Run(name, func(t *testing.T) {
			x := &running{e: store.Experiment{Target: store.Target{Name: "fast", System: "be brief", KeepTools: c.keep}}}
			body, wrong := x.request(chq.Item{Input: c.input})
			require.Empty(t, wrong)
			b, err := json.Marshal(body)
			require.NoError(t, err)
			require.JSONEq(t, c.want, string(b))
		})
	}
}

func TestSkips_OnlyOneQuestionRuns(t *testing.T) {
	const q = `{"role":"user","content":"q"}`
	for input, want := range map[string]bool{
		"plain":                               false,
		`{"city":"Oslo"}`:                     false, // it cannot be read, which its row says
		chat(q):                               false,
		chat(sys, q):                          false,
		chat(sys, q, sys):                     false,
		chat(q, q):                            true,
		chat(sys):                             true,
		chat(q, answer, q):                    true,
		chat(answer):                          true,
		chat(`{"role":"tool","content":"4"}`): true,
		chat(`{"role":"user","content":[{"type":"text","text":"q"}]}`):                                false,
		chat(`{"role":"user","content":[{"type":"tool_result","tool_use_id":"1","content":"four"}]}`): true,
		chat(`{"role":"user","content":"q","tool_calls":[{"id":"1"}]}`):                               true,
		chat(`{"role":"user","content":"q","tool_calls":[]}`):                                         false,
	} {
		x := &running{e: store.Experiment{Target: store.Target{Name: "fast", System: "be brief"}}}
		require.Equal(t, want, x.skips(chq.Item{Input: input}), input)
		x.e.Target.AllItems = true
		require.False(t, x.skips(chq.Item{Input: input}), input)
		x.e.Target = store.Target{Name: "fast"}
		require.False(t, x.skips(chq.Item{Input: input}), "without a system text nothing is left out: %s", input)
	}
}

const (
	sys    = `{"role":"system","content":"old"}`
	answer = `{"role":"assistant","content":"a"}`
)

func chat(messages ...string) string { return `{"messages":[` + strings.Join(messages, ",") + `]}` }

func TestCallsTool(t *testing.T) {
	for message, want := range map[string]bool{
		`{"content":"a"}`: false, `{"content":"a","tool_calls":null}`: false, `{"content":"a","tool_calls":[]}`: false,
		`{"content":null,"tool_calls":[{"id":"1"}]}`: true, `{"content":"let me look","tool_calls":[{"id":"1"}]}`: true,
		`{"content":null,"function_call":{"name":"f"}}`: true,
	} {
		require.Equal(t, want, callsTool([]byte(`{"choices":[{"message":`+message+`}]}`)), message)
	}
}

func TestOkSystem(t *testing.T) {
	with := func(text string) target { return target{Name: "fast", System: &systemText{text}} }
	for name, c := range map[string]struct {
		t  target
		ok bool
	}{
		"none":                      {target{Name: "fast"}, true},
		"a text":                    {with("be brief"), true},
		"64 KiB":                    {with(strings.Repeat("a", 64<<10)), true},
		"one byte more":             {with(strings.Repeat("a", 64<<10+1)), false},
		"64 KiB are bytes":          {with(strings.Repeat("é", 32<<10+1)), false},
		"nothing in it":             {with(" \n"), false},
		"no UTF-8":                  {with("a\uFFFDb"), false},
		"with a prompt":             {target{System: &systemText{"a"}, Prompt: &store.TargetPrompt{Name: "greet", Version: 1}}, false},
		"a digest from the caller":  {target{SystemSHA256: "00"}, false},
		"keep_tools without a text": {target{KeepTools: true}, false},
		"all_items without a text":  {target{AllItems: true}, false},
	} {
		require.Equal(t, c.ok, okSystem(c.t), name)
	}
}

// No call of an experiment may be answered from a cache.
func TestCall_ExperimentIsNeverCached(t *testing.T) {
	var got http.Header
	g := gateway(t, "k", func(w http.ResponseWriter, r *http.Request) {
		got = r.Header
		says("fine")(w, r)
	})
	_, err := g.Call(t.Context(), call{Purpose: "experiment", Body: map[string]any{}})
	require.NoError(t, err)
	require.Equal(t, "no-store", got.Get("odin-cache"))
	require.Empty(t, got.Get("odin-trace"), "the trace of an experiment is kept whole")
}
