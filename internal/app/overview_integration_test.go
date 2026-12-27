//go:build integration

package app

import (
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Match, which the live stream uses, and the condition of a list give the same answer for a trace of one span.
func TestMatch_AgreesWithWhere(t *testing.T) {
	r := queryService(t)
	spans := []func(*domain.Span){
		func(s *domain.Span) {},
		func(s *domain.Span) { s.User, s.Session = "usr_a", "s1" },
		func(s *domain.Span) { s.User, s.Name = odd, odd },
		func(s *domain.Span) { s.Model, s.Provider, s.Credits, s.Ms = "m1", "p1", 5, 100 },
		func(s *domain.Span) { s.Model, s.Provider, s.Credits, s.Ms = "m2", "p2", 6, 101 },
		func(s *domain.Span) { s.Status, s.Kind, s.Credits = "error", "tool", 5 },
		func(s *domain.Span) { s.Status, s.Code = "error", "rule_refused" },
		func(s *domain.Span) { s.Status, s.Code = "error", "upstream_error" },
		func(s *domain.Span) { s.Code = "guard_refused" },
		func(s *domain.Span) { s.Kind, s.Parent = "agent", "gone" },
		func(s *domain.Span) { s.Tags = domain.Pairs{"env": "prod", "team": "a"} },
		func(s *domain.Span) { s.Tags = domain.Pairs{"env": ""} },
		func(s *domain.Span) { s.Tags = domain.Pairs{"env": odd} },
	}
	var rows []chq.Row
	var facts []domain.Facts
	for i, change := range spans {
		row := r.span("t"+string(rune('a'+i)), "s", time.Duration(i)*time.Minute, change)
		rows, facts = append(rows, row), append(facts, row.Facts)
	}
	r.write(t, rows...)

	n := func(v uint64) *uint64 { return &v }
	// Times at, just after and just before a span's own, also within one millisecond.
	at := facts[3].At
	filters := []domain.Filter{
		{}, {From: at}, {To: at}, {From: at.Add(time.Microsecond)}, {To: at.Add(time.Microsecond)},
		{From: at.Add(time.Millisecond)}, {To: at.Add(time.Millisecond)},
		{User: "usr_a"}, {User: odd}, {Session: "s1"}, {Name: []string{"chat"}}, {Name: []string{odd, "none"}},
		{Model: []string{"m1"}}, {Model: []string{""}}, {Model: []string{"m1", "m2"}}, {Provider: []string{"p2"}},
		{Status: "ok"}, {Status: "error"}, {Status: "refused"}, {Status: "failed"}, {Code: []string{"rule_refused"}},
		{Code: []string{"guard_refused", "upstream_error"}}, {Kind: "tool"}, {Kind: "agent"}, {Kind: "call"},
		{Tags: map[string]string{"env": "prod"}}, {Tags: map[string]string{"env": ""}}, {Tags: map[string]string{"env": odd}},
		{Tags: map[string]string{"env": "prod", "team": "b"}}, {Tags: map[string]string{"none": ""}},
		{MinCredits: n(5)}, {MinCredits: n(6)}, {MaxCredits: n(5)}, {MaxCredits: n(0)},
		{MinMs: n(100)}, {MinMs: n(101)}, {MaxMs: n(100)}, {MaxMs: n(0)},
		{Status: "ok", Model: []string{"m2"}, MinMs: n(101)},
	}
	some := 0
	for _, f := range filters {
		found, err := r.reader.Traces(t.Context(), f, nil, 100)
		require.NoError(t, err)
		listed, matched := []string{}, []string{}
		for _, tr := range found {
			listed = append(listed, tr.Trace)
		}
		for _, s := range facts {
			if f.Match(s) {
				matched = append(matched, s.Trace)
			}
		}
		slices.Sort(listed)
		assert.Equal(t, listed, matched, "%+v", f)
		if len(listed) > 0 && len(listed) < len(facts) {
			some++
		}
	}
	require.Greater(t, some, 25, "the filters tell spans apart")
}

func TestOverview(t *testing.T) {
	r := queryService(t)
	// Three hours that have passed, so that no span is near the edge of a step by chance.
	from := r.now.Truncate(time.Hour).Add(-4 * time.Hour)
	call := func(id string, at time.Time, change func(*domain.Span)) chq.Row {
		return r.span("t"+id, id, r.now.Sub(at), func(s *domain.Span) {
			s.Input, s.Output = "SECRET-in", "SECRET-out"
			if change != nil {
				change(s)
			}
		})
	}
	first := call("a", from, func(s *domain.Span) { s.Ms, s.FirstMs, s.Credits, s.Model, s.User = 100, 10, 3, "m1", "usr_a" })
	ended := call("ended", from, nil)
	ended.RowUntil = r.now.Add(-time.Hour)
	other := call("other", from, nil)
	other.Tenant = "tnt_other"
	// The same span written twice, in two inserts, so that the store holds both rows until it merges.
	r.write(t, first)
	r.write(t, first, ended, other,
		call("b", from.Add(time.Minute), func(s *domain.Span) { s.Ms, s.Status, s.Credits, s.Model = 300, "error", 4, "m1" }),
		call("c", from.Add(2*time.Hour), func(s *domain.Span) { s.Ms, s.Name, s.Model = 50, "embed", "m2" }),
		call("tool", from, func(s *domain.Span) { s.Kind, s.Credits = "tool", 100 }),
		call("before", from.Add(-time.Millisecond), nil), call("end", from.Add(3*time.Hour), nil))

	path := "/saga/v1/overview?from=" + url.QueryEscape(from.Format(time.RFC3339)) + "&to=" +
		url.QueryEscape(from.Add(3*time.Hour).Format(time.RFC3339))
	r.sent.said()
	status, body := r.do(t, r.see, "GET", path+"&step=hour", "")
	require.Equal(t, http.StatusOK, status, body)
	assert.NotContains(t, body, "SECRET")
	for _, statement := range strings.Split(r.sent.said(), "\n") {
		assert.Contains(t, statement, "tenant = {p")
		assert.Contains(t, statement, "row_until > ")
		assert.NotContains(t, statement, "input")
		assert.NotContains(t, statement, "output")
	}
	var got chq.Overview
	require.NoError(t, json.Unmarshal([]byte(body), &got))
	ms := func(v uint32) *uint32 { return &v }
	assert.Equal(t, []chq.Point{
		{T: from, Measures: chq.Measures{Calls: 2, Credits: 7, Errors: 1, P50Ms: ms(200), P95Ms: ms(290), FirstP95Ms: ms(10)}},
		{T: from.Add(time.Hour)},
		{T: from.Add(2 * time.Hour), Measures: chq.Measures{Calls: 1, P50Ms: ms(50), P95Ms: ms(50)}},
	}, got.Series)
	assert.Equal(t, chq.Measures{Calls: 3, Credits: 7, Errors: 1, P50Ms: ms(100), P95Ms: ms(280), FirstP95Ms: ms(10)}, got.Totals)
	assert.Equal(t, []chq.Ranked{{Value: "chat", Calls: 2, Credits: 7, Errors: 1}, {Value: "embed", Calls: 1}}, got.Top.Names)
	assert.Equal(t, []chq.Ranked{{Value: "m1", Calls: 2, Credits: 7, Errors: 1}, {Value: "m2", Calls: 1}}, got.Top.Models)
	assert.Equal(t, []chq.Ranked{{Value: "usr_a", Calls: 1, Credits: 3}}, got.Top.Users)

	// Minutes: three hours are 180 points. A day of minutes is refused, as is what the route does not take.
	_, body = r.do(t, r.see, "GET", path, "")
	require.NoError(t, json.Unmarshal([]byte(body), &got))
	require.Len(t, got.Series, 180)
	for query, field := range map[string]string{"?step=minute": "step", "?step=week": "step", "?step=": "step",
		"?user=usr_a": "query", "?from=yesterday": "from", "?from=2000-01-01T00:00:00Z": "from"} {
		status, body := r.do(t, r.see, "GET", "/saga/v1/overview"+query, "")
		assert.Equal(t, http.StatusBadRequest, status, query)
		assert.Contains(t, body, `"`+field+`"`, query)
	}
	status, _ = r.do(t, "", "GET", path, "")
	assert.Equal(t, http.StatusUnauthorized, status)

	// A statement over its limit is store_unavailable, and nothing of the store's words.
	r.reader.Limits.Rows = 1
	status, body = r.do(t, r.see, "GET", path, "")
	assert.Equal(t, http.StatusServiceUnavailable, status, body)
	assert.NotContains(t, body, "TOO_MANY")
	assert.NotContains(t, body, "{saga}.span")
}
