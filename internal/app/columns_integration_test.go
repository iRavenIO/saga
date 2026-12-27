//go:build integration

package app

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/instance"
	"github.com/iRavenIO/saga/internal/chq"
)

// A later version adds columns, while copies of this one still write. The tables are copies in a database of this
// test alone.
func TestWriter_ATableWithNewColumns_StillWrites(t *testing.T) {
	r := queryService(t)
	name, err := instance.Parse("made" + strings.ToLower(r.s.stack.Tenant[len(r.s.stack.Tenant)-10:]))
	require.NoError(t, err)
	database := name.Database("saga")
	run := func(sql string) {
		t.Helper()
		require.NoError(t, r.s.trace.Exec(t.Context(), sql))
	}
	run("CREATE DATABASE " + database)
	t.Cleanup(func() { require.NoError(t, r.s.trace.Exec(context.Background(), "DROP DATABASE "+database+" SYNC")) })

	spans := chq.Spans{Conn: r.s.trace.Conn, In: name}
	until := r.now.Add(time.Hour)
	for table, c := range map[string]struct {
		write func() error
		read  string
	}{
		"span": {func() error { return spans.Insert(t.Context(), []chq.Row{r.span("tr", "a", time.Hour, nil)}) }, "concat(trace, ' ', span)"},
		"media": {func() error {
			return spans.Files(t.Context(), []chq.File{{SHA: "tr", Type: "a", Bytes: 1, Until: until}})
		}, "concat(sha, ' ', type)"},
		"score": {func() error {
			return spans.Scores(t.Context(), r.s.stack.Tenant, []chq.NewScore{{ID: "a", Trace: "tr", At: r.now, CommentUntil: until, CommentMost: until}})
		}, "concat(trace, ' ', id)"},
	} {
		run("CREATE TABLE " + database + "." + table + " AS {saga}." + table)
		// One at the end, as a migration adds it, and one before the others: the order does not matter either.
		run("ALTER TABLE " + database + "." + table + " ADD COLUMN later String DEFAULT 'unknown', ADD COLUMN sooner UInt32 DEFAULT 7 FIRST")
		require.NoError(t, c.write(), table)
		require.Equal(t, []string{"tr a unknown 7"}, r.s.one(t, "SELECT concat("+c.read+", ' ', later, ' ', toString(sooner)) FROM "+database+"."+table), table)
	}
}

// Rows are written with the names of their columns, so a name that stands beside another value is found here: the
// names are in the order of the tables, as the values are.
func TestWriter_EveryColumnIsNamed(t *testing.T) {
	r := queryService(t)
	for table, names := range chq.Columns() {
		require.Equal(t, r.s.one(t, "SELECT name FROM system.columns WHERE database = '{saga}' AND table = '"+table+"' ORDER BY position"), names, table)
	}
}
