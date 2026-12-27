//go:build integration

package app

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/stretchr/testify/require"
)

// commented is a writer, and a server that comments on its traces.
type commented struct {
	*pipeline
	t      *testing.T
	spans  chq.Spans
	w      *ingest.Writer
	reader *chq.Reader
}

func commenting(t *testing.T) *commented {
	t.Helper()
	p := ingesting(t)
	spans := chq.Spans{Conn: p.trace.Conn, In: here}
	return &commented{pipeline: p, t: t, spans: spans, w: p.writer(spans), reader: &chq.Reader{Tenant: p.stack.Tenant,
		Limits: chq.ReadLimits, Clock: clock.System{}, Conn: func(context.Context) (chq.Querier, error) { return p.trace, nil }}}
}

// give writes a comment as the route does that has not seen the trace.
func (c *commented) give(trace string, at time.Time) {
	c.t.Helper()
	require.NoError(c.t, c.spans.Scores(c.t.Context(), c.stack.Tenant, []chq.NewScore{{ID: "scr_" + trace, Trace: trace, Name: "n",
		Number: 1, Source: "api", Author: "key_s", Comment: "good", At: at, CommentUntil: at.AddDate(0, 0, 90),
		CommentMost: at.AddDate(0, 0, 90)}}))
	require.NoError(c.t, c.spans.EndComments(c.t.Context(), c.stack.Tenant, []string{trace}))
}

func (c *commented) send(trace, span string, at time.Time) {
	c.t.Helper()
	require.NoError(c.t, c.w.Write(c.t.Context(), deliveries(c.t, record(trace, span, m{"at": at.UTC().Format(time.RFC3339)}))))
}

// shown is the comment that a reader of the trace sees.
func (c *commented) shown(trace string) string {
	c.t.Helper()
	tree, err := c.reader.Trace(c.t.Context(), trace, "", true)
	require.NoError(c.t, err)
	require.Len(c.t, tree.Scores, 1)
	return *tree.Scores[0].Comment
}

// ends is until when the comment is shown.
func (c *commented) ends(trace string) string {
	c.t.Helper()
	return c.one(c.t, "SELECT toString(toUnixTimestamp(comment_until)) FROM {saga}.score FINAL WHERE trace = '"+trace+"'")[0]
}

func unix(at time.Time) string { return strconv.FormatInt(at.Unix(), 10) }

// merge makes the store do now what it does by itself some day.
func (c *commented) merge(table string) {
	c.t.Helper()
	require.NoError(c.t, c.trace.Exec(c.t.Context(), "OPTIMIZE TABLE {saga}."+table+" FINAL"))
}

// A span that is sent again with an earlier date replaces its row, and the store merges the two some time later. The
// comment ends with the row that stays, and not with the one that will go.
func TestComments_SpanSentAgainWithAnotherDate(t *testing.T) {
	c := commenting(t)
	now := time.Now().UTC().Truncate(time.Second)
	// Two days of one month, so that both rows are in one part of the table.
	early := time.Date(now.Year(), now.Month()-1, 4, 12, 0, 0, 0, time.UTC)
	late := early.AddDate(0, 0, 20)
	for trace, dates := range map[string][]time.Time{"earlier": {late, early}, "later": {early, late}} {
		c.give(trace, now)
		for _, at := range dates {
			c.send(trace, "a", at)
			require.Equal(t, unix(at.AddDate(0, 0, 90)), c.ends(trace), trace)
		}
	}
	owned, err := c.spans.Owners(t.Context(), c.stack.Tenant, []string{"earlier", "later"})
	require.NoError(t, err)
	require.Equal(t, early.AddDate(0, 0, 90), owned["earlier"].ContentUntil.UTC(), "a comment that comes now ends there too")
	require.Equal(t, late.AddDate(0, 0, 90), owned["later"].ContentUntil.UTC())
	c.merge("span")
	require.Equal(t, []string{"earlier 1 1", "later 1 1"}, c.one(t, "SELECT concat(s.trace, ' ', toString(e.rows), ' ',"+
		" toString(s.comment_until = e.ends)) FROM (SELECT * FROM {saga}.score FINAL) AS s INNER JOIN (SELECT trace, count() AS rows,"+
		" max(content_until) AS ends FROM {saga}.span GROUP BY trace) AS e ON s.trace = e.trace ORDER BY s.trace"))
}

// The spans of a trace come in any order. While its content is over the comment is not shown, and it is there again
// when live content comes.
func TestComments_OldAndNewSpans_InAnyOrder(t *testing.T) {
	c := commenting(t)
	now := time.Now().UTC().Truncate(time.Second)
	over, soon := now.AddDate(0, 0, -100), now.AddDate(0, 0, -80)
	for trace, dates := range map[string][]time.Time{"old-first": {over, now}, "new-first": {now, over}, "soon-first": {soon, now}} {
		c.give(trace, now)
		c.send(trace, "a", dates[0])
		want := "good"
		if dates[0].Equal(over) {
			want = ""
		}
		require.Equal(t, want, c.shown(trace), trace)
		require.Equal(t, unix(dates[0].AddDate(0, 0, 90)), c.ends(trace), trace)
		c.merge("score")
		c.send(trace, "b", dates[1])
		require.Equal(t, "good", c.shown(trace), trace)
		require.Equal(t, unix(now.AddDate(0, 0, 90)), c.ends(trace), trace)
	}
	// The comment comes when the content that is stored is over.
	c.send("between", "a", over)
	c.give("between", now)
	require.Empty(t, c.shown("between"))
	c.send("between", "b", now)
	require.Equal(t, "good", c.shown("between"))
	// New content does not keep a comment longer than its own days.
	c.give("given-before", now.AddDate(0, 0, -10))
	c.send("given-before", "a", now)
	require.Equal(t, unix(now.AddDate(0, 0, 80)), c.ends("given-before"))
}

// The text of a comment leaves the store when the content of its trace is over, and a day has passed since it was
// given.
func TestComments_TextIsRemoved(t *testing.T) {
	c := commenting(t)
	now := time.Now().UTC().Truncate(time.Second)
	for trace, given := range map[string]time.Time{"today": now, "before": now.AddDate(0, 0, -2)} {
		c.give(trace, given)
		c.send(trace, "a", now.AddDate(0, 0, -100))
		require.Empty(t, c.shown(trace))
	}
	c.merge("score")
	require.Equal(t, []string{"before ", "today good"}, c.one(t, "SELECT concat(trace, ' ', comment) FROM {saga}.score ORDER BY trace"))
}

// Copies of the writer that change the end of one trace at the same moment leave the end that its rows give, also
// when the one that looked first writes last.
func TestComments_ManyCopiesAtTheSameMoment(t *testing.T) {
	c := commenting(t)
	now := time.Now().UTC().Truncate(time.Second)
	for round := range 5 {
		trace := "tr" + strconv.Itoa(round)
		c.give(trace, now)
		var all sync.WaitGroup
		for i := range 8 {
			first := deliveries(t, record(trace, "a", m{"at": now.AddDate(0, 0, -i).Format(time.RFC3339)}))
			second := deliveries(t, record(trace, "a", m{"at": now.AddDate(0, 0, -20-i).Format(time.RFC3339)}))
			w := c.writer(c.spans)
			all.Go(func() {
				if err := w.Write(t.Context(), first); err != nil {
					t.Error(err)
				}
				if err := w.Write(t.Context(), second); err != nil {
					t.Error(err)
				}
			})
		}
		all.Wait()
		require.Equal(t, c.one(t, "SELECT toString(toUnixTimestamp(max(content_until))) FROM {saga}.span FINAL WHERE trace = '"+trace+"'"),
			[]string{c.ends(trace)}, trace)
	}
}
