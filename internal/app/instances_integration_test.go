//go:build integration

package app

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ch"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/odin/pkg/migrate"
	"github.com/iRavenIO/odin/pkg/testkit"
	root "github.com/iRavenIO/saga"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

// rights are what the user of an installation needs on a shared trace store, and all it gets. The databases are there.
func rights(n instance.Name, user string) []string {
	var out []string
	for _, product := range []string{"saga", "huginn", "odin"} {
		out = append(out, "GRANT SELECT, INSERT, ALTER, CREATE TABLE, CREATE VIEW, DROP TABLE, DROP VIEW, OPTIMIZE ON "+
			n.Database(product)+".* TO "+user+" WITH GRANT OPTION")
	}
	out = append(out, "GRANT SELECT(database, table, mutation_id, command, is_done, latest_fail_reason) ON system.mutations TO "+user)
	return append(out, "GRANT CREATE USER, ALTER USER ON "+chq.GrafanaUser(n)+" TO "+user)
}

type side struct {
	name     instance.Name
	conn     *ch.Conn
	spans    chq.Spans
	reader   *chq.Reader
	password string // of the user for Grafana
}

// Two installations use one ClickHouse, each with a user of its own. They have the same tenant, traces and spans, so only
// the database tells them apart.
func TestInstances_TwoNamesNeverSeeEachOther(t *testing.T) {
	stack := testkit.Stack(t)
	admin := stack.ClickHouse("default")
	run := func(sql string) {
		t.Helper()
		if err := admin.Exec(context.Background(), sql); err != nil {
			t.Fatal(strings.Split(sql, " IDENTIFIED")[0], err)
		}
	}
	open := func(user, password string) *ch.Conn {
		c, err := ch.Open(ch.Config{Address: stack.Var("DEV_TRACE_STORE_NATIVE"), User: user, Password: password})
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
	made := strings.ToLower(rand.Text()[:8])
	const tenant = "tnt_same"
	now := time.Now().UTC().Truncate(time.Millisecond)
	sides := make([]side, 2)
	for i, prefix := range []string{"north", "south"} {
		n, err := instance.Parse(prefix + made)
		require.NoError(t, err)
		user, password := n.String(), rand.Text()
		t.Cleanup(func() {
			for _, product := range []string{"saga", "huginn", "odin"} {
				run("DROP DATABASE IF EXISTS " + n.Database(product) + " SYNC")
			}
			run("DROP USER IF EXISTS " + chq.GrafanaUser(n) + ", " + user)
		})
		for _, product := range []string{"saga", "huginn", "odin"} {
			run("CREATE DATABASE " + n.Database(product))
		}
		run("CREATE USER " + user + " IDENTIFIED WITH sha256_password BY '" + password + "'")
		for _, sql := range rights(n, user) {
			run(sql)
		}
		c := open(user, password)
		for range 2 { // the second time nothing is left to do
			_, err = migrate.ClickHouse(t.Context(), c, n, "saga", root.Migrations)
			require.NoError(t, err)
		}
		s := side{name: n, conn: c, spans: chq.Spans{Conn: c, In: n}, password: rand.Text(), reader: &chq.Reader{In: n, Tenant: tenant,
			Conn: func(context.Context) (chq.Querier, error) { return c, nil }, Limits: chq.ReadLimits, Clock: clock.System{}}}
		require.NoError(t, chq.SetGrafanaPassword(t.Context(), c, n, []byte(s.password)))
		sides[i] = s
	}

	// The same ids on both sides, and content that says whose it is.
	for _, s := range sides {
		span := &domain.Span{Facts: domain.Facts{Tenant: tenant, Trace: "tr", Span: "a", Kind: "call", Name: "of " + s.name.String(), Source: "huginn",
			At: now, Status: "ok"}}
		span.Input = "asked in " + s.name.String()
		require.NoError(t, s.spans.Insert(t.Context(), []chq.Row{{Span: span, Level: "content", WrittenAt: now, ContentUntil: now.Add(time.Hour), RowUntil: now.Add(2 * time.Hour)}}))
		require.NoError(t, s.spans.Traces(t.Context(), tenant, []string{"tr"}))
	}
	// One side only: a score, an item of a dataset and a removal.
	one, two := sides[0], sides[1]
	require.NoError(t, one.spans.Scores(t.Context(), tenant, []chq.NewScore{{ID: "scr", Trace: "tr", Name: "quality", Number: 1, At: now, CommentUntil: now.Add(time.Hour), CommentMost: now.Add(time.Hour)}}))
	require.NoError(t, one.spans.AddSpans(t.Context(), tenant, "dts", 1, domain.Filter{From: now.Add(-time.Hour), To: now.Add(time.Hour)}, 10, now))
	gone, err := two.spans.RemoveScore(t.Context(), tenant, "tr", "scr", now)
	require.NoError(t, err)
	require.False(t, gone, "the score is the other's")

	for i, s := range sides {
		tree, err := s.reader.Trace(t.Context(), "tr", "", true)
		require.NoError(t, err)
		require.NotNil(t, tree)
		require.Len(t, tree.Spans, 1)
		require.Equal(t, "of "+s.name.String(), tree.Spans[0].Name)
		require.Len(t, tree.Scores, 1-i)
		items, _, err := s.reader.CountItems(t.Context(), "dts", 1, chq.Pick{})
		require.NoError(t, err)
		require.EqualValues(t, 1-i, items)
	}

	// The same person used both. Each side removes with its own user, sees only its own change, and leaves the other alone.
	person := ids.New("usr")
	for _, s := range sides {
		span := &domain.Span{Facts: domain.Facts{Tenant: tenant, Trace: "gone", Span: "b", Kind: "call", Name: "call", Source: "huginn", User: person,
			At: now, Status: "ok"}}
		span.Input = "asked by the person"
		require.NoError(t, s.spans.Insert(t.Context(), []chq.Row{{Span: span, Level: "content", WrittenAt: now, ContentUntil: now.Add(time.Hour), RowUntil: now.Add(2 * time.Hour)}}))
	}
	kept := func(s side) [][2]string {
		t.Helper()
		got, err := s.conn.Strings(t.Context(), chq.Statement(s.name, "SELECT user, input FROM {saga}.span WHERE trace = 'gone'"))
		require.NoError(t, err)
		return got
	}
	theirs := chq.Theirs{Until: now.Add(time.Minute).UnixMilli()}
	note := func(mark string, done bool) error {
		if !done {
			theirs.Sent = append(theirs.Sent, mark)
		}
		return nil
	}
	const right = "SELECT(database, table, mutation_id, command, is_done, latest_fail_reason) ON system.mutations"
	run("REVOKE " + right + " FROM " + one.name.String())
	err = one.spans.Empty(t.Context(), tenant, person, theirs, note)
	require.True(t, chq.Denied(err), "without the right: %v", err)
	run("GRANT " + right + " TO " + one.name.String())
	require.NotEmpty(t, theirs.Sent, "the try that was refused had begun")
	require.NoError(t, one.spans.Empty(t.Context(), tenant, person, theirs, note), "the next try goes on")
	require.Equal(t, [][2]string{{"", ""}}, kept(one))
	require.Equal(t, [][2]string{{person, "asked by the person"}}, kept(two))
	theirs.Sent = nil
	require.NoError(t, two.spans.Empty(t.Context(), tenant, person, theirs, note))
	require.Equal(t, [][2]string{{"", ""}}, kept(two))
	for _, s := range sides {
		seen, err := s.conn.Strings(t.Context(), "SELECT DISTINCT database, '' FROM system.mutations")
		require.NoError(t, err)
		require.Equal(t, [][2]string{{s.name.Database("saga"), ""}}, seen)
	}

	// The store refuses what the code never asks: neither user, nor its reader for Grafana, reaches the other's database.
	refused := func(c *ch.Conn, sql string) {
		t.Helper()
		var said *clickhouse.Exception
		err := c.Exec(t.Context(), sql)
		require.True(t, errors.As(err, &said), "not refused: %s (%v)", sql, err)
		require.EqualValues(t, accessDenied, said.Code, "%s: %v", sql, err)
	}
	for i, s := range sides {
		other := sides[1-i].name
		for _, sql := range []string{"SELECT name FROM {saga}.span", "INSERT INTO {saga}.media (sha) VALUES ('x')", "DROP TABLE {saga}.span",
			"ALTER USER {odin}_grafana IDENTIFIED WITH no_authentication", "CREATE TABLE {saga}.mine (a String) ENGINE = MergeTree ORDER BY a",
			"GRANT SELECT ON {saga}.span TO " + s.name.String()} {
			refused(s.conn, chq.Statement(other, sql))
		}
		refused(s.conn, "CREATE USER someone"+made+" IDENTIFIED WITH no_authentication")
		grafana := open(chq.GrafanaUser(s.name), s.password)
		names, err := grafana.Strings(t.Context(), chq.Statement(s.name, "SELECT name, '' FROM {saga}.span_facts WHERE trace = 'tr'"))
		require.NoError(t, err)
		require.Equal(t, [][2]string{{"of " + s.name.String(), ""}}, names)
		refused(grafana, chq.Statement(other, "SELECT name FROM {saga}.span_facts"))
		refused(grafana, chq.Statement(s.name, "SELECT input FROM {saga}.span"))
	}
}
