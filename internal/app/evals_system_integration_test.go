//go:build integration

package app

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/rq"
)

// asked is one call as the provider got it.
type asked struct {
	Messages []struct {
		Role    string `json:"role"`
		Content string `json:"content"`
	} `json:"messages"`
	Tools json.RawMessage `json:"tools"`
}

// cached makes Huginn answer like one that has the cache of the model name switched on: a body that it saw before is
// answered from the cache, unless the call says no-store. It gives the calls that reached the provider.
func (e *judging) cached() func() []asked {
	var mu sync.Mutex
	var provider []asked
	seen := map[string]bool{}
	h := http.HandlerFunc(func(w http.ResponseWriter, q *http.Request) {
		b, _ := io.ReadAll(q.Body)
		var in asked
		_ = json.Unmarshal(b, &in)
		mu.Lock()
		if store := q.Header.Get("odin-cache") != "no-store"; !store || !seen[string(b)] {
			provider = append(provider, in)
			seen[string(b)] = store
		}
		mu.Unlock()
		w.Header().Set("odin-call-id", ids.New("cal"))
		_ = json.NewEncoder(w).Encode(m{"choices": []any{m{"message": m{"content": "fine"}}}})
	})
	e.answer.Store(&h)
	return func() []asked {
		mu.Lock()
		defer mu.Unlock()
		out := provider
		provider = nil
		return out
	}
}

func TestExperiment_SystemText(t *testing.T) {
	e := evalsOn(t)
	took := e.cached()
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[
		{"input":"plain"},
		{"input":{"messages":[{"role":"system","content":"the old text"},{"role":"user","content":"own"}],"tools":[{"type":"function"}]}},
		{"input":{"messages":[{"role":"user","content":"long"},{"role":"assistant","content":"a"},{"role":"user","content":"long"}]}}]}`, 201)
	const at, text = "/saga/v1/experiments", "be brief <&>"
	start := func(name, more string) string {
		return e.make(t, at, `{"name":"`+name+`","dataset":"`+set+`","target":{"name":"fast","system":{"text":"`+text+`"}`+more+`}}`)
	}
	run := func(id string) map[string]any {
		require.NoError(t, e.h.RunExperiment(t.Context(), id))
		return e.ask(t, e.see, "GET", at+"/"+id, "", 200)
	}

	first := run(start("first", ""))
	require.Equal(t, []any{"finished", 2.0, 2.0, 0.0, m{"items": 1.0, "reason": "longer_chat"}},
		[]any{first["state"], first["total"], first["done"], first["failed"], m(first["skipped"].(map[string]any))})
	calls := took()
	require.Len(t, calls, 2)
	for _, c := range calls {
		require.Len(t, c.Messages, 2)
		require.Equal(t, []string{"system", text, "user"}, []string{c.Messages[0].Role, c.Messages[0].Content, c.Messages[1].Role})
		require.Empty(t, c.Tools)
	}

	// The same text on the same items is asked again, though the name has a cache.
	run(start("second", ""))
	require.Len(t, took(), 2)

	all := run(start("all", `,"all_items":true,"keep_tools":true`))
	require.Equal(t, []any{3.0, 3.0, nil}, []any{all["total"], all["done"], all["skipped"]})
	kept := 0
	for _, c := range took() {
		require.Equal(t, "system", c.Messages[0].Role)
		for _, later := range c.Messages[1:] {
			require.NotEqual(t, "system", later.Role)
		}
		if len(c.Tools) > 0 {
			kept++
		}
	}
	require.Equal(t, 1, kept)

	for _, wrong := range []string{
		`{"name":"fast","system":{"text":"a"},"prompt":{"name":"greet","version":1}}`,
		`{"name":"fast","system":{"text":""}}`, `{"name":"fast","system":{"text":"a","file":"b"}}`, `{"name":"fast","keep_tools":true}`,
		`{"name":"fast","system":{"text":"` + strings.Repeat("a", 64<<10+1) + `"}}`,
	} {
		e.ask(t, e.dev, "POST", at, `{"name":"x","dataset":"`+set+`","target":`+wrong+`}`, 400)
	}
	e.ask(t, e.dev, "POST", at, `{"name":"most","dataset":"`+set+`","target":{"name":"fast","system":{"text":"`+strings.Repeat("a", 64<<10)+`"}}}`, 201)

	named := e.ask(t, e.see, "GET", at+"?name=second", "", 200)["experiments"].([]any)
	require.Len(t, named, 1)
	require.Equal(t, "second", named[0].(map[string]any)["name"])
	require.Empty(t, e.ask(t, e.see, "GET", at+"?name=secon", "", 200)["experiments"])
	e.ask(t, e.see, "GET", at+"?name=", "", 400)
}

// The text goes only to whoever may read content, and only in the answer about one experiment.
func TestExperiment_SystemText_WhoReadsIt(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"a"}]}`, 201)
	const at, text = "/saga/v1/experiments", "the secret recipe"
	sum := sha256.Sum256([]byte(text))
	digest := hex.EncodeToString(sum[:])
	status, made := e.a.do(t, e.dev, "POST", at, `{"name":"x","dataset":"`+set+`","target":{"name":"fast","system":{"text":"`+text+`"}}}`)
	require.Equal(t, 201, status, made)
	var x struct{ ID string }
	require.NoError(t, json.Unmarshal([]byte(made), &x))
	require.NoError(t, e.h.RunExperiment(t.Context(), x.ID))

	who := map[string]bool{e.dev: true, e.see: false, e.a.token(t, evalsOnly): false, e.a.token(t, evalsTraces): false, e.a.token(t, evalsContent): true}
	shown := func(token, method, path string, want bool) {
		t.Helper()
		status, got := e.a.do(t, token, method, path, "")
		require.Equal(t, 200, status, got)
		require.Contains(t, got, digest)
		require.Equal(t, want, strings.Contains(got, text), "%s %s", method, path)
	}
	require.NotContains(t, made, text, "the answer to the create is kept for a repeat")
	require.Contains(t, made, digest)
	for token, may := range who {
		shown(token, "GET", at, false)
		shown(token, "GET", at+"/"+x.ID, may)
	}
	shown(e.dev, "GET", at+"/"+x.ID+"?rows=1", true)
	shown(e.see, "GET", at+"/"+x.ID+"?rows=1", false)
	shown(e.dev, "POST", at+"/"+x.ID+"/stop", false)
}

// What a copy of release 0.6 reads of an experiment with a system text makes it end the run and call nothing.
func TestExperiment_SystemText_OlderCopyMakesNoCall(t *testing.T) {
	e := evalsOn(t)
	set := e.make(t, "/saga/v1/datasets", `{"name":"d"}`)
	e.ask(t, e.dev, "POST", "/saga/v1/datasets/"+set+"/items", `{"items":[{"input":"a"}]}`, 201)
	id := e.make(t, "/saga/v1/experiments", `{"name":"x","dataset":"`+set+`","target":{"name":"fast","system":{"text":"be brief"}}}`)
	// The older copy does not see the member whole.
	res, err := e.s.db.Exec(t.Context(), rq.Stmt{SQL: "UPDATE saga_experiment SET target = json_remove(target, '$.whole') WHERE id = ? AND target LIKE '%be brief%'", Args: []any{id}})
	require.NoError(t, err)
	require.EqualValues(t, 1, res[0].RowsAffected)
	require.NoError(t, e.h.RunExperiment(t.Context(), id))
	x := e.ask(t, e.see, "GET", "/saga/v1/experiments/"+id, "", 200)
	require.Equal(t, []any{"failed", "part_missing"}, []any{x["state"], x["reason"]})
	require.Zero(t, e.calls.Load())
}
