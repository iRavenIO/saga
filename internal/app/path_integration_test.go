//go:build integration

package app

import (
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// huginn is the record a gateway sends of a call that a full ceiling refused.
const refusedRecord = `{"trace":"full","span":"cal_1","parent":"","session":"","kind":"call","name":"house","source":"huginn",
"ms":3,"status":"error","code":"ceiling_reached","rule":"rul_1","policy":"priority","cached":false,"tries":[],
"guards":[{"guard":"grd_1","stage":"input","action":"mask","detector":"email"}],"held_credits":9,
"ceiling":{"kind":"user","window":"day"},"withheld":true,"stands_for":4}`

// paths seeds a trace of each kind: refused by a ceiling, served after two tries, failed, and slow.
func (r *reading) paths(t *testing.T) {
	t.Helper()
	full, err := domain.Decode([]byte(refusedRecord))
	require.NoError(t, err)
	full.At = r.now.Add(-time.Minute)
	require.NoError(t, full.Validate(r.s.stack.Tenant, r.now, 40))
	row := r.span("x", "x", 0, nil)
	row.Span = full
	r.write(t, row,
		r.span("served", "a", 2*time.Minute, func(s *domain.Span) {
			s.Tries = `[{"status":500},{"status":200}]`
			s.Guards = `[{"guard":"g","stage":"output","action":"refuse","verdict":"allow"},{"guard":"h","stage":"output","action":"refuse","verdict":"allow"}]`
			s.Cached = true
		}),
		r.span("broke", "root", 3*time.Minute, func(s *domain.Span) { s.Kind, s.Source = "agent", "api" }),
		r.span("broke", "good", 3*time.Minute, func(s *domain.Span) { s.Parent = "root" }),
		r.span("broke", "bad", 3*time.Minute, func(s *domain.Span) {
			s.Parent, s.Status, s.Code = "root", "error", "upstream_timeout"
		}),
		r.span("slow", "a", 4*time.Minute, func(s *domain.Span) { s.Kind, s.Source, s.Ms = "agent", "api", 10_000 }))
}

func callOf(t *testing.T, body, trace string) any {
	t.Helper()
	var out struct {
		Traces []map[string]any `json:"traces"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &out), body)
	for _, tr := range out.Traces {
		if tr["trace"] == trace {
			require.Contains(t, tr, "call")
			return tr["call"]
		}
	}
	t.Fatalf("no trace %s in %s", trace, body)
	return nil
}

func TestList_SaysThePathOfTheCall(t *testing.T) {
	r := queryService(t)
	r.paths(t)
	r.sent.said()
	status, body := r.get(t, r.see, "/saga/v1/traces")
	require.Equal(t, http.StatusOK, status, body)
	assert.NotContains(t, r.sent.said(), "{saga}.span", "the list reads no spans")
	want := func(trace, text string) {
		b, err := json.Marshal(callOf(t, body, trace))
		require.NoError(t, err)
		assert.JSONEq(t, text, string(b), trace)
	}
	want("full", `{"source":"huginn","code":"ceiling_reached","rule":"rul_1","cached":false,"tries":0,
		"guards":[{"stage":"input","action":"mask","verdict":""}],"ceiling":{"kind":"user","window":"day"},
		"held_credits":9,"stands_for":4}`)
	want("served", `{"source":"huginn","code":"","rule":"","cached":true,"tries":2,
		"guards":[{"stage":"output","action":"refuse","verdict":"allow"}],"held_credits":0,"stands_for":0}`)
	// The call of a trace is the first that failed.
	want("broke", `{"source":"huginn","code":"upstream_timeout","rule":"","cached":false,"tries":0,"guards":[],
		"held_credits":0,"stands_for":0}`)
	// A trace without a call has no path.
	want("slow", `null`)

	status, body = r.get(t, r.see, "/saga/v1/traces/full")
	require.Equal(t, http.StatusOK, status, body)
	for _, part := range []string{`"held_credits":9`, `"ceiling":{"kind":"user","window":"day"}`, `"withheld":true`,
		`"stands_for":4`, `"stage":"input"`} {
		assert.Contains(t, body, part)
	}
}

// A row written before the path was kept says nothing of it.
func TestList_RowsFromBefore(t *testing.T) {
	r := queryService(t)
	require.NoError(t, r.s.trace.Exec(t.Context(), "INSERT INTO {saga}.trace (tenant, trace, first_at, last_at, root_name, "+
		"root_kind, spans, calls, errors, written_at, row_until) VALUES (?, 'before', now64(3) - INTERVAL 1 MINUTE, "+
		"now64(3), 'chat', 'call', 1, 1, 1, now64(3), now() + INTERVAL 1 DAY)", r.s.stack.Tenant))
	status, body := r.get(t, r.see, "/saga/v1/traces")
	require.Equal(t, http.StatusOK, status, body)
	assert.Nil(t, callOf(t, body, "before"))
	r.filtered(t, url.Values{"status": {"error"}}, "before")
	r.filtered(t, url.Values{"status": {"refused"}})
	r.filtered(t, url.Values{"status": {"failed"}}, "before")
}

func TestFilter_Code(t *testing.T) {
	r := queryService(t)
	r.paths(t)
	r.filtered(t, url.Values{"code": {"ceiling_reached"}}, "full")
	r.filtered(t, url.Values{"code": {"ceiling_reached", "upstream_timeout"}}, "full", "broke")
	r.filtered(t, url.Values{"code": {"none"}})
}

func TestFilter_Refused(t *testing.T) {
	r := queryService(t)
	r.paths(t)
	r.filtered(t, url.Values{"status": {"refused"}}, "full")
	r.filtered(t, url.Values{"status": {"error"}}, "full", "broke")
	// A refusal is not a failure.
	r.filtered(t, url.Values{"status": {"failed"}}, "broke")
}

func TestTraceCounts(t *testing.T) {
	r := queryService(t)
	r.paths(t)
	r.sent.said()
	for query, want := range map[string]string{
		"":                       `{"all":4,"failed":1,"refused":1,"slow":1}`,
		"?status=error":          `{"all":4,"failed":1,"refused":1,"slow":1}`,
		"?code=upstream_timeout": `{"all":1,"failed":1,"refused":0,"slow":0}`,
	} {
		status, body := r.get(t, r.see, "/saga/v1/trace-counts"+query)
		require.Equal(t, http.StatusOK, status, body)
		assert.JSONEq(t, want, body, query)
	}
	said := r.sent.said()
	assert.Equal(t, 3, strings.Count(said, "SELECT"), "one statement each: %s", said)
}

// wrote stores one call with content.
func (r *reading) wrote(t *testing.T, trace, span, input, output string) chq.Row {
	return r.span(trace, span, time.Minute, func(s *domain.Span) { s.Input, s.Output = input, output })
}

func (r *reading) search(t *testing.T, who, body string) (int, string) {
	t.Helper()
	return r.do(t, who, "POST", "/saga/v1/search", body)
}

func TestSearch(t *testing.T) {
	r := queryService(t)
	r.write(t,
		r.wrote(t, "both", "a", "Where is the RAVEN", "in the hall"),
		r.wrote(t, "apart", "a", "raven", "one"),
		r.wrote(t, "apart", "b", "hall", "two"),
		r.wrote(t, "other", "a", "ravens fly", "far"))
	r.sent.said()
	status, body := r.search(t, r.dev, `{"q":"raven, Hall"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, []string{"both"}, column(t, body, "traces", "trace"), "every word, in one span")
	assert.Contains(t, body, `"hits":[{"span":"a","side":"input","snippet":"Where is the RAVEN"}]`)
	assert.NotContains(t, r.sent.said(), "raven", "the words are values, never part of a statement")

	status, body = r.search(t, r.dev, `{"q":"hall"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.ElementsMatch(t, []string{"both", "apart"}, column(t, body, "traces", "trace"))
	assert.Contains(t, body, `"side":"output"`)

	status, body = r.search(t, r.dev, `{"q":"hall","name":["none"]}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Empty(t, column(t, body, "traces", "trace"))
	status, body = r.search(t, r.dev, `{"q":"hall","from":"`+r.ago(10*time.Second)+`"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Empty(t, column(t, body, "traces", "trace"))

	status, body = r.search(t, r.dev, `{"q":"hall","limit":1}`)
	require.Equal(t, http.StatusOK, status, body)
	first := column(t, body, "traces", "trace")
	status, body = r.search(t, r.dev, `{"q":"hall","limit":1,"cursor":"`+cursorOf(t, body)+`"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.ElementsMatch(t, []string{"both", "apart"}, append(first, column(t, body, "traces", "trace")...))

	for _, bad := range []string{`{}`, `{"q":" , "}`, `{"q":"a b c d e f g h i j k"}`, `{"q":"hall","moon":1}`, `{"q":"hall","limit":201}`} {
		status, body = r.search(t, r.dev, bad)
		assert.Equal(t, http.StatusBadRequest, status, bad+body)
	}
	status, _ = r.search(t, r.see, `{"q":"hall"}`)
	assert.Equal(t, http.StatusForbidden, status, "search needs saga.content.read")
}
