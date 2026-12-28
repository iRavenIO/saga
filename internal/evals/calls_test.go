package evals

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

// gateway is a Huginn that answers what the test says, and a client that calls it.
func gateway(t *testing.T, key string, answer http.HandlerFunc) *Huginn {
	t.Helper()
	s := httptest.NewServer(answer)
	t.Cleanup(s.Close)
	return NewHuginn(s.URL, func(context.Context) ([]byte, error) { return []byte(key), nil })
}

func says(text string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("odin-call-id", "cal_1")
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": map[string]any{"content": text}}}})
	}
}

func TestJudge_ValueMustFitConfig(t *testing.T) {
	one, five := 1.0, 5.0
	number := store.ScoreConfig{Name: "quality", Type: domain.ScoreNumber, Min: &one, Max: &five}
	mood := store.ScoreConfig{Name: "mood", Type: domain.ScoreCategory, Categories: []string{"glad", "sad"}}
	yes := store.ScoreConfig{Name: "ok", Type: domain.ScoreBoolean}
	for text, c := range map[string]struct {
		config store.ScoreConfig
		value  string
		err    error
	}{
		`{"value": 4, "reason": "good"}`:                {number, "4", nil},
		"```json\n{\"value\": 5}\n```":                  {number, "5", nil},
		"```\n{\"value\": 5, \"reason\": \"a\"}\n```\n": {number, "5", nil},
		`{"value": "glad"}`:                             {mood, `"glad"`, nil},
		"Here it is:\n```json\n{\"value\": 5}\n```":     {number, "", errUnreadable},
		`The answer says {"value": 5}, so {"value": 1}`: {number, "", errUnreadable},
		`{"value": 5} {"value": 1}`:                     {number, "", errUnreadable},
		`{"value": 1} because`:                          {number, "", errUnreadable},
		`[{"value": 5}]`:                                {number, "", errUnreadable},
		`{"value": 4, "reason": 7}`:                     {number, "4", nil},
		`{"value": 4, "Value": 5}`:                      {number, "4", nil},
		`{"value": 4, "score": 5}`:                      {number, "4", nil},
		`{"value": true}`:                               {yes, "true", nil},
		`{"value": 6}`:                                  {number, "", errValue},
		`{"value": "4"}`:                                {number, "", errValue},
		`{"value": 1e999}`:                              {number, "", errValue},
		`{"value": "angry"}`:                            {mood, "", errValue},
		`{"value": null}`:                               {yes, "", errValue},
		`{"value": 2, "value": 5}`:                      {number, "", errUnreadable},
		`{"reason": "none"}`:                            {number, "", errUnreadable},
		`{"value": 4`:                                   {number, "", errUnreadable},
		`four`:                                          {number, "", errUnreadable},
	} {
		h := &Handlers{Huginn: gateway(t, "k", says(text))}
		v, err := h.try(t.Context(), store.Judge{ModelName: "m"}, c.config, subject{}, "in", "out", "")
		if c.err != nil {
			require.ErrorIs(t, err, c.err, text)
			continue
		}
		require.NoError(t, err, text)
		require.JSONEq(t, c.value, string(v.Value), text)
	}
}

// What a call of Saga says about itself keeps judges away from it and lets it be told from other calls.
func TestCall_HowItAsks(t *testing.T) {
	var got *http.Request
	var body map[string]any
	g := gateway(t, "odk_secret", func(w http.ResponseWriter, r *http.Request) {
		got = r
		_ = json.NewDecoder(r.Body).Decode(&body)
		says("fine")(w, r)
	})
	out, err := g.Call(t.Context(), call{Purpose: "judge", Prompt: "greet@2", Body: map[string]any{"model": "m"}})
	require.NoError(t, err)
	require.Equal(t, "cal_1", out.Call)
	require.Equal(t, "/huginn/v1/chat/completions", got.URL.Path)
	require.Equal(t, "Bearer odk_secret", got.Header.Get("Authorization"))
	require.Equal(t, "judge", got.Header.Get("odin-tag-saga"))
	require.Equal(t, "greet@2", got.Header.Get("odin-prompt"))
	require.Empty(t, got.Header.Values("odin-model"))
	require.Equal(t, "m", body["model"])
}

func TestCall_Refusals(t *testing.T) {
	until := time.Now().Add(time.Hour).UTC().Truncate(time.Second)
	refuse := func(status int, code string, details map[string]any) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": code, "message": "secret words", "details": details}})
		}
	}
	ask := func(key string, answer http.HandlerFunc) error {
		_, err := gateway(t, key, answer).Call(t.Context(), call{Purpose: "judge"})
		require.Error(t, err)
		require.NotContains(t, err.Error(), "secret")
		return err
	}
	var ceiling *Ceiling
	require.ErrorAs(t, ask("k", refuse(429, "ceiling_reached", map[string]any{"resets_at": until})), &ceiling)
	require.Equal(t, until, ceiling.ResetsAt)
	// A moment that is past, or none, would let the judge ask again at once.
	require.ErrorAs(t, ask("k", refuse(429, "ceiling_reached", nil)), &ceiling)
	require.True(t, ceiling.ResetsAt.After(time.Now()))
	require.True(t, errs.Is(ask("k", refuse(401, "invalid_credentials", nil)), "evals_key_missing"))
	require.True(t, errs.Is(ask("", says("never asked")), "evals_key_missing"))
	require.ErrorIs(t, ask("k", refuse(400, "invalid_request", nil)), errCall)
	require.ErrorIs(t, ask("k", refuse(503, "unavailable", nil)), errAway)

	// The key does not follow a redirect to another place.
	moved := false
	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { moved = true }))
	defer other.Close()
	require.ErrorIs(t, ask("k", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
	}), errCall)
	require.False(t, moved)

	// One that came too fast is sent again.
	n := 0
	out, err := gateway(t, "k", func(w http.ResponseWriter, r *http.Request) {
		if n++; n == 1 {
			w.Header().Set("Retry-After", "1")
			refuse(429, "rate_limited", nil)(w, r)
			return
		}
		says("fine")(w, r)
	}).Call(t.Context(), call{Purpose: "judge"})
	require.NoError(t, err)
	require.Equal(t, "cal_1", out.Call)
	require.Equal(t, 2, n)
}

func TestExport_Finetune_ShapeAndSkipped(t *testing.T) {
	chat := `{"model":"m","messages":[{"role":"system","content":"s"},{"role":"user","content":"q"}]}`
	want := `{"messages":[{"role":"system","content":"s"},{"role":"user","content":"q"},{"role":"assistant","content":"a"}]}`
	for name, i := range map[string]chq.Item{
		"a text":             {Input: chat, Expected: "a"},
		"an answer":          {Input: chat, Expected: `{"choices":[{"message":{"role":"assistant","content":"a"}}]}`},
		"an answer in parts": {Input: chat, Expected: `{"content":[{"type":"text","text":"a"}]}`},
	} {
		line, ok := trainingLine(i)
		require.True(t, ok, name)
		require.JSONEq(t, want, string(line), name)
	}
	for _, i := range []chq.Item{{Input: chat}, {Input: "plain", Expected: "a"}, {Input: `{"messages":[]}`, Expected: "a"}, {Input: `{"q":1}`, Expected: "a"}} {
		_, ok := trainingLine(i)
		require.False(t, ok, i.Input)
	}
}

// The two forms of an input that an experiment takes, and what it refuses.
func TestRequest(t *testing.T) {
	x := &running{e: store.Experiment{Target: store.Target{Name: "fast"}}}
	ask := func(input string) (string, string) {
		body, wrong := x.request(chq.Item{Input: input})
		b, err := json.Marshal(body)
		require.NoError(t, err)
		return string(b), wrong
	}
	body, wrong := ask("hello")
	require.Empty(t, wrong)
	require.JSONEq(t, `{"model":"fast","messages":[{"role":"user","content":"hello"}]}`, body)
	body, wrong = ask(`{"model":"old","stream":true,"n":3,"tools":[],"messages":[{"role":"user","content":"q"}]}`)
	require.Empty(t, wrong)
	require.JSONEq(t, `{"model":"fast","tools":[],"messages":[{"role":"user","content":"q"}]}`, body)
	_, wrong = ask(`{"city":"Oslo"}`)
	require.Equal(t, inputUnreadable, wrong)

	x.e.Target.Prompt, x.kind = &store.TargetPrompt{Name: "greet", Version: 1}, domain.PromptText
	x.prompt = `"Hello {{who}}"`
	body, wrong = ask(`{"who":"Ada"}`)
	require.Empty(t, wrong)
	require.JSONEq(t, `{"model":"fast","messages":[{"role":"user","content":"Hello Ada"}]}`, body)
	_, wrong = ask(`{"city":"Oslo"}`)
	require.Equal(t, variableMissing, wrong)
	_, wrong = ask(strings.Repeat("x", 5))
	require.Equal(t, inputUnreadable, wrong)
}
