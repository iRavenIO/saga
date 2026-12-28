//go:build integration

package app

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/saga/internal/chq"
)

// ClickHouse's numbers for its refusals.
const (
	unknownColumn = 47
	unknownTable  = 60
	readOnly      = 164
	// A setting outside its bounds, and an answer with more rows than one may have.
	constraintViolation = 452
	tooManyRows         = 396
	accessDenied        = 497
	tablesNotSeen       = 636
)

// seeded migrates and puts one span and one score with content in the store.
func seeded(t *testing.T) *setup {
	t.Helper()
	s := prepare(t)
	s.migrate(t)
	for _, sql := range []string{
		`INSERT INTO {saga}.span (tenant, trace, span, name, at, input, output, media, content_until, row_until)
			VALUES ('t', 'tr', 'sp', 'n', now64(3), 'hidden-input', 'hidden-output', ['hidden-media'],
			now() + INTERVAL 1 DAY, now() + INTERVAL 1 DAY)`,
		`INSERT INTO {saga}.trace (tenant, trace, root_name, first_at, row_until)
			VALUES ('t', 'tr', 'n', now64(3), now() + INTERVAL 1 DAY)`,
		`INSERT INTO {saga}.score (tenant, id, trace, name, comment, at) VALUES ('t', 'scr', 'tr', 'n', 'hidden-comment', now64(3))`,
	} {
		require.NoError(t, s.trace.Exec(context.Background(), sql))
	}
	return s
}

func TestGrafanaUser_CannotSelectInputOutputMediaComment(t *testing.T) {
	s := seeded(t)
	grafana := s.grafana(t, s.password)

	// Made after the grants: they stay closed without anybody naming them.
	for _, sql := range []string{
		`CREATE TABLE {saga}.s1_later (input String) ENGINE = MergeTree ORDER BY input`,
		`CREATE VIEW {saga}.s1_later_view AS SELECT input, output, media FROM {saga}.span`,
		`CREATE DICTIONARY {saga}.s1_later_dictionary (trace String, input String) PRIMARY KEY trace
			SOURCE(CLICKHOUSE(USER '` + s.stack.Var("DEV_TRACE_STORE_USER") + `' PASSWORD '` +
			s.stack.Var("DEV_TRACE_STORE_PASSWORD") + `' DB '{saga}' TABLE 'span')) LAYOUT(COMPLEX_KEY_HASHED()) LIFETIME(0)`,
		`ALTER TABLE {saga}.span ADD COLUMN s1_later String`,
	} {
		require.NoError(t, s.trace.Exec(context.Background(), sql))
	}

	refused := func(sql string, codes ...int32) {
		t.Helper()
		if len(codes) == 0 {
			codes = []int32{accessDenied}
		}
		err := run(grafana, sql)
		var exception *clickhouse.Exception
		require.True(t, errors.As(err, &exception), "not refused: %s (%v)", sql, err)
		require.True(t, slices.Contains(codes, exception.Code), "%s: %v", sql, err)
	}

	for _, column := range []string{"input", "output", "media", "s1_later"} {
		refused("SELECT " + column + " FROM {saga}.span")
		refused("SELECT count() FROM {saga}.span WHERE notEmpty(" + column + ")")
		refused("SELECT "+column+" FROM {saga}.span_facts", unknownColumn)
		refused("SELECT count() FROM {saga}.span_facts WHERE notEmpty("+column+")", unknownColumn)
	}
	refused("SELECT * FROM {saga}.span")
	refused("SELECT comment FROM {saga}.score")
	refused("SELECT * FROM {saga}.score")
	refused("SELECT count() FROM {saga}.score WHERE comment LIKE 'h%'")
	refused("SELECT * FROM {saga}.dataset_item")
	refused("SELECT * FROM {saga}.experiment_row")

	// A filter given as a setting reaches the table behind a view, and columns that are not granted.
	refused("SELECT count() FROM {saga}.span_facts SETTINGS additional_table_filters = {'{saga}.span': 'input LIKE \\'h%\\''}", readOnly)
	refused("SELECT count() FROM {saga}.score SETTINGS additional_table_filters = {'{saga}.score': 'comment LIKE \\'h%\\''}", readOnly)
	refused("SELECT count() FROM {saga}.span_facts SETTINGS profile = 'default', additional_table_filters = {'{saga}.span': '1'}", readOnly)
	refused("SELECT 1 SETTINGS readonly = 0", readOnly)

	// Table functions.
	// The user sees no table of that name at all.
	refused("SELECT input FROM merge('{saga}', '^span$')", tablesNotSeen)
	refused("SELECT * FROM remote('127.0.0.1:9000', {saga}.span)")
	refused("SELECT * FROM cluster('default', {saga}.span)")
	refused("SELECT * FROM view(SELECT input FROM {saga}.span)")
	refused("SELECT * FROM loop({saga}.span) LIMIT 1")
	refused("SELECT * FROM mergeTreeIndex({saga}, span)")

	// Joined to what may be read, or asked for inside it: by the view, the trace and the score.
	refused("SELECT s.input FROM {saga}.trace AS t JOIN {saga}.span AS s ON s.trace = t.trace")
	refused("SELECT count() FROM {saga}.trace WHERE trace IN (SELECT trace FROM {saga}.span WHERE input != '')")
	refused("SELECT (SELECT any(comment) FROM {saga}.score) FROM {saga}.span_facts")
	refused("SELECT trace FROM {saga}.span_facts UNION ALL SELECT output FROM {saga}.span")
	refused("SELECT s.input FROM {saga}.span_facts AS f JOIN {saga}.span AS s USING (trace)")
	// merge() finds the view and nothing that holds content, so the content's columns are not known to it.
	refused("SELECT input FROM merge('{saga}', '^span')", unknownColumn)
	// Nothing outside the server's tables either.
	refused("SELECT * FROM url('http://127.0.0.1:8123/', CSV, 'x String')")
	refused("SELECT * FROM file('x', CSV, 'x String')")
	refused("SELECT * FROM system.users")
	require.Empty(t, names(t, grafana, "SELECT database, name FROM system.tables WHERE name = 'span'"))
	require.Empty(t, names(t, grafana, "SELECT table, name FROM system.columns WHERE name IN ('input', 'output', 'comment')"))

	// What was made later.
	refused("SELECT * FROM {saga}.s1_later")
	refused("SELECT * FROM {saga}.s1_later_view")
	refused("SELECT * FROM {saga}.s1_later_dictionary")
	refused("SELECT dictGet('{saga}.s1_later_dictionary', 'input', tuple('tr'))")
	refused("SELECT * FROM dictionary('{saga}.s1_later_dictionary')")

	// It can make nothing of its own that reads for it.
	refused("CREATE VIEW {saga}.s1_mine AS SELECT input FROM {saga}.span", accessDenied, readOnly)
	refused("CREATE TEMPORARY TABLE s1_mine AS SELECT input FROM {saga}.span", accessDenied, readOnly)
	refused("SHOW CREATE TABLE {saga}.span")

	// The server's own records, which repeat statements and their values.
	refused("SELECT * FROM system.query_log LIMIT 1")
	for _, table := range []string{"processes", "query_views_log", "text_log", "asynchronous_insert_log", "parts",
		"parts_columns", "mutations"} {
		refused("SELECT * FROM system."+table+" LIMIT 1", accessDenied, unknownTable)
	}

	// The content is there to be read: the refusals above are not those of an empty store.
	require.Equal(t, [][2]string{{"hidden-input", "hidden-output"}}, s.rows(t, "SELECT input, output FROM {saga}.span"))
}

func TestGrafanaUser_CanSelectFacts(t *testing.T) {
	// The tables of other products are made only where they are not there, and only those are removed.
	s := seeded(t)
	ctx := context.Background()
	for _, table := range [][2]string{{"{huginn}", "usage"}, {"{odin}", "event"}} {
		name := table[0] + "." + table[1]
		if len(s.rows(t, "SELECT name, name FROM system.tables WHERE database = '"+table[0]+"' AND name = '"+table[1]+"'")) != 0 {
			continue
		}
		had := len(s.rows(t, "SELECT name, name FROM system.databases WHERE name = '"+table[0]+"'")) == 1
		if !had {
			require.NoError(t, s.trace.Exec(ctx, "CREATE DATABASE "+table[0]))
		}
		require.NoError(t, s.trace.Exec(ctx, "CREATE TABLE "+name+" (id String) ENGINE = MergeTree ORDER BY id"))
		t.Cleanup(func() {
			require.NoError(t, s.trace.Exec(ctx, "DROP TABLE "+name+" SYNC"))
			if !had {
				require.NoError(t, s.trace.Exec(ctx, "DROP DATABASE "+table[0]+" SYNC"))
			}
		})
	}

	grafana := s.grafana(t, s.password)
	for _, sql := range []string{
		"SELECT * FROM {saga}.span_facts",
		"SELECT * FROM {saga}.span_facts FINAL WHERE trace = 'tr' SETTINGS max_execution_time = 30",
		"SELECT * FROM {saga}.trace",
		"SELECT tenant, id, trace, span, config, name, value_number, value_text, source, author, judge, at, removed FROM {saga}.score",
		"SELECT * FROM {huginn}.usage LIMIT 1",
		"SELECT * FROM {odin}.event LIMIT 1",
	} {
		require.NoError(t, run(grafana, sql), sql)
	}
	rows, err := grafana.Strings(ctx, "SELECT trace, span FROM {saga}.span_facts")
	require.NoError(t, err)
	require.Equal(t, [][2]string{{"tr", "sp"}}, rows)

	// Everything that is granted, and nothing else.
	require.ElementsMatch(t, strings.Split(chq.Statement(here, strings.Join([]string{
		"GRANT SELECT ON {huginn}.usage TO {odin}_grafana",
		"GRANT SELECT ON {odin}.event TO {odin}_grafana",
		"GRANT SELECT(at, author, config, id, judge, name, removed, source, span, tenant, trace, value_number, value_text) ON {saga}.score TO {odin}_grafana",
		"GRANT SELECT ON {saga}.span_facts TO {odin}_grafana",
		"GRANT SELECT ON {saga}.trace TO {odin}_grafana",
	}, "\n")), "\n"), s.one(t, "SHOW GRANTS FOR {odin}_grafana"))
}

func names(t *testing.T, c *tables, sql string) [][2]string {
	t.Helper()
	rows, err := c.Strings(context.Background(), sql)
	require.NoError(t, err, sql)
	return rows
}

// What one query may take is bounded, and only the time can be chosen, within its bounds.
func TestGrafanaUser_CannotRaiseItsBounds(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	grafana := s.grafana(t, s.password)
	code := func(sql string) int32 {
		t.Helper()
		err := run(grafana, sql)
		var exception *clickhouse.Exception
		require.True(t, errors.As(err, &exception), "not refused: %s (%v)", sql, err)
		return exception.Code
	}
	for _, setting := range []string{
		"max_execution_time = 91", "max_execution_time = 0", "max_memory_usage = 2147483648", "max_memory_usage = 0",
		"max_threads = 8", "max_concurrent_queries_for_user = 100", "max_concurrent_queries_for_user = 0",
		"max_result_rows = 1000000", "max_result_rows = 0", "result_overflow_mode = 'break'", "readonly = 0",
	} {
		require.Contains(t, []int32{readOnly, constraintViolation}, code("SELECT 1 SETTINGS "+setting), setting)
	}
	// 0 is as many threads as there are processors. Where these are just the four that are allowed, nothing is raised and
	// the store lets it through.
	if err := run(grafana, "SELECT 1 SETTINGS max_threads = 0"); err != nil {
		require.Contains(t, []int32{readOnly, constraintViolation}, code("SELECT 1 SETTINGS max_threads = 0"))
	} else {
		require.Equal(t, 4, runtime.NumCPU())
	}
	// The plugin's driver sends the seconds left of the data source's timeout and five more, cut to a whole number:
	// 34 or 35 for 30, 64 or 65 for the plugin's own default of 60.
	for _, seconds := range []string{"34", "35", "64", "65", "90"} {
		require.NoError(t, run(grafana, "SELECT 1 SETTINGS max_execution_time = "+seconds), seconds)
	}
	rows, err := grafana.Strings(context.Background(), `SELECT toString(getSetting('max_execution_time')),
		concat(toString(getSetting('max_memory_usage')), ' ', toString(getSetting('max_threads')), ' ',
		toString(getSetting('max_concurrent_queries_for_user')), ' ', toString(getSetting('max_result_rows')))`)
	require.NoError(t, err)
	require.Equal(t, [][2]string{{"30", "1073741824 4 8 200000"}}, rows)
	// The store counts the rows of an answer block by block, as they pass. An answer of many blocks is ended; one
	// that is made as a single block (arrayJoin over one row) is not counted, and only the bound on memory holds it.
	require.Equal(t, int32(tooManyRows), code(`SELECT a, b FROM (SELECT arrayJoin(range(1000)) AS a) AS x
		CROSS JOIN (SELECT arrayJoin(range(1000)) AS b) AS y`))
}
