//go:build integration

package app

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type dashboardVar struct {
	Name, Type, Query string
}

// The columns of every panel, in the order of the query.
var panelColumns = map[string]string{
	"cost/1":  "time series call_credits guards_credits total_credits",
	"cost/2":  "series call_credits guards_credits total_credits",
	"calls/1": "time series calls", "calls/2": "series calls",
	"tokens/1":  "time series input_tokens output_tokens cached_input_tokens reasoning_tokens",
	"tokens/2":  "series input_tokens output_tokens cached_input_tokens reasoning_tokens",
	"latency/1": "time series p50_ms p95_ms", "latency/2": "series p50_ms p95_ms",
	"first-byte/1": "time series p50_ms p95_ms", "first-byte/2": "series p50_ms p95_ms",
	"errors/1": "time series error_rate", "errors/2": "series error_rate",
	"cache/1": "time series hits hit_rate", "cache/2": "series hits hit_rate calls",
	"guards/1": "time series fired_count", "guards/2": "series fired_count",
	"scores/1": "time series average", "scores/2": "time series scores", "scores/3": "series scores average",
	"routes/1": "route state since", "routes/2": "time series became_unhealthy became_healthy",
}

// The rows of the panels in total by name, and of those that have no dimension, for the calls of the test. One
// call is written twice and counts once. The steps that are no calls count nowhere.
var panelValues = map[string][]string{
	"cost/2":       {"n\t15\t2\t17"},
	"calls/2":      {"n\t2"},
	"tokens/2":     {"n\t13\t24\t1\t1"},
	"latency/2":    {"n\t500\t860"},
	"first-byte/2": {"n\t100\t100"},
	"errors/2":     {"n\t0.5"},
	"cache/2":      {"n\t1\t0.5\t2"},
	// The guard that let the text pass is not there.
	"guards/2": {"Broken error\t1", "Rude refuse\t1", "grd_p block\t1"},
	"scores/3": {"quality\t1\t1", "tone\t1\t\\N"},
}

// filled is a query as the plugin of Grafana sends it, with the macros of a time range and the variables.
func filled(sql string, from, to time.Time, vars map[string]string) string {
	at := func(t time.Time) string { return fmt.Sprintf("toDateTime(%d)", t.Unix()) }
	sql = regexp.MustCompile(`\$__timeFilter\((\w+)\)`).ReplaceAllString(sql, "$1 >= "+at(from)+" AND $1 <= "+at(to))
	sql = regexp.MustCompile(`\$__timeInterval\((\w+)\)`).ReplaceAllString(sql, "toStartOfInterval(toDateTime($1), INTERVAL 3600 second)")
	sql = strings.ReplaceAll(sql, "$__toTime", at(to))
	for name, value := range vars {
		sql = strings.ReplaceAll(sql, "${"+name+"}", value)
		sql = strings.ReplaceAll(sql, "${"+name+":sqlstring}", "'"+strings.ReplaceAll(value, "'", `\'`)+"'")
	}
	return sql
}

func answer(t *testing.T, c *tables, sql string) (columns []string, count int) {
	t.Helper()
	rows, err := c.Query(context.Background(), sql)
	require.NoError(t, err, sql)
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		count++
	}
	require.NoError(t, rows.Err(), sql)
	return rows.Columns(), count
}

func TestDashboards_QueriesRun(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	ctx := context.Background()
	// Odin's table of events, where Odin has not made it.
	if len(s.rows(t, "SELECT name, name FROM system.tables WHERE database = '{odin}' AND name = 'event'")) == 0 {
		had := len(s.rows(t, "SELECT name, name FROM system.databases WHERE name = '{odin}'")) == 1
		if !had {
			require.NoError(t, s.trace.Exec(ctx, "CREATE DATABASE {odin}"))
		}
		require.NoError(t, s.trace.Exec(ctx, `CREATE TABLE {odin}.event (id String, at DateTime64(3, 'UTC'), type LowCardinality(String),
			product LowCardinality(String), actor_kind LowCardinality(String), actor_id String, ids Array(String),
			data String, tenant String) ENGINE = ReplacingMergeTree ORDER BY (toDate(at), type, id)`))
		t.Cleanup(func() {
			require.NoError(t, s.trace.Exec(ctx, "DROP TABLE {odin}.event SYNC"))
			if !had {
				require.NoError(t, s.trace.Exec(ctx, "DROP DATABASE {odin} SYNC"))
			}
		})
	}
	mark := fmt.Sprintf("dash%d", time.Now().UnixNano())
	// The same call in two inserts, and no merge that would make one row of them.
	require.NoError(t, s.trace.Exec(ctx, "SYSTEM STOP MERGES {saga}.span"))
	t.Cleanup(func() { require.NoError(t, s.trace.Exec(context.Background(), "SYSTEM START MERGES {saga}.span")) })
	at := fmt.Sprintf("toDateTime64(%d, 3, 'UTC')", time.Now().Add(-time.Minute).Unix())
	const columns = `INSERT INTO {saga}.span (tenant, trace, span, kind, name, model, provider, user, groups, key, status, ms,
		first_ms, cached, guards, tags, input_token, cached_input_token, output_token, reasoning_token, credits,
		guard_credits, at, written_at, content_until, row_until) VALUES `
	until := ", now() + INTERVAL 1 DAY, now() + INTERVAL 1 DAY)"
	first := columns + `('t', 'tr', 'sp', 'call', 'n', 'm', 'p', 'usr_1', ['grp_1'], 'key_1', 'error', 900, 100, 1,
		'[{"guard":"grd_a","action":"refuse","name":"Polite","verdict":"allow"},' ||
		'{"guard":"grd_r","action":"refuse","name":"Rude","verdict":"refuse"},{"guard":"grd_p","action":"block"},' ||
		'{"guard":"grd_e","action":"refuse","name":"Broken","verdict":"error"}]',
		{'team':'a'}, 3, 1, 4, 1, 5, 2, ` + at + ", " + at + until
	for _, sql := range []string{
		first,
		first,
		columns + `('t', 'tr', 'sp2', 'call', 'n', 'm', 'p', 'usr_1', ['grp_1'], 'key_1', 'ok', 100, 0, 0, '[]', {},
			10, 0, 20, 0, 10, 0, ` + at + ", " + at + until,
		columns + `('t', 'tr', 'step', 'tool', 'n', 'm', 'p', 'usr_1', [], '', 'ok', 5000, 5000, 1, '[]', {},
			100, 100, 100, 100, 100, 100, ` + at + ", " + at + until,
		`INSERT INTO {saga}.score (tenant, id, trace, name, value_number, value_text, at)
			VALUES ('t', 'n1', 'tr', 'quality', 1, '', now64(3)), ('t', 'n2', 'tr', 'tone', 0, 'kind', now64(3))`,
		`INSERT INTO {odin}.event (id, at, type, product, data) VALUES ('` + mark + `', now64(3), 'odin.huginn.alert.raised',
			'huginn', '{"key":"huginn.route.unhealthy.rte_` + mark + `","severity":"warning"}')`,
	} {
		require.NoError(t, s.trace.Exec(ctx, sql))
	}
	require.Equal(t, [][2]string{{"4", "3"}},
		s.rows(t, "SELECT toString(count()), toString(uniqExact(span)) FROM {saga}.span"), "the two rows are both there")

	grafana := s.grafana(t, s.password)
	now := time.Now()
	files, err := filepath.Glob("../../dashboards/*.json")
	require.NoError(t, err)
	ran, valued := map[string]bool{}, map[string]bool{}
	for _, path := range files {
		b, err := os.ReadFile(path)
		require.NoError(t, err)
		var d struct {
			Templating struct{ List []dashboardVar }
			Panels     []struct {
				ID      int
				Targets []struct {
					RawSQL string `json:"rawSql"`
				}
			}
		}
		require.NoError(t, json.Unmarshal(b, &d), path)
		file := strings.TrimSuffix(filepath.Base(path), ".json")

		// The variables, in their order, as Grafana fills them: from the user's own queries.
		vars, choices := map[string]string{}, []string{""}
		for _, v := range d.Templating.List {
			if v.Type == "custom" {
				choices = strings.Split(v.Query, ",")
				continue
			}
			values, err := grafana.Strings(ctx, "SELECT x, x FROM ("+filled(v.Query, now.Add(-time.Hour), now.Add(time.Minute), vars)+") AS q(x)")
			require.NoError(t, err, "%s: %s", path, v.Name)
			require.Len(t, values, 1, "%s: the variable %s", path, v.Name)
			vars[v.Name] = values[0][0]
		}
		for _, choice := range choices {
			vars["by"] = choice
			for _, p := range d.Panels {
				name := fmt.Sprintf("%s/%d", file, p.ID)
				columns, count := answer(t, grafana, filled(p.Targets[0].RawSQL, now.Add(-time.Hour), now.Add(time.Minute), vars))
				require.Equal(t, strings.Fields(panelColumns[name]), columns, "%s by %s", name, choice)
				require.NotZero(t, count, "%s by %s", name, choice)
				if choice == "name" || choice == "" {
					filledIn := filled(p.Targets[0].RawSQL, now.Add(-time.Hour), now.Add(time.Minute), vars)
					if want, has := panelValues[name]; has {
						got := lines(t, grafana, filledIn)
						slices.Sort(got)
						require.Equal(t, want, got, name)
						valued[file] = true
					}
					if name == "routes/1" {
						require.True(t, slices.ContainsFunc(lines(t, grafana, filledIn), func(line string) bool {
							return strings.HasPrefix(line, "rte_"+mark+"\tunhealthy\t")
						}), "the route of the test")
						valued[file] = true
					}
				}
				ran[name] = true
				// A time with nothing in it gives no row, so the panel says that there is no data.
				long := now.AddDate(-20, 0, 0)
				_, count = answer(t, grafana, filled(p.Targets[0].RawSQL, long, long.Add(time.Hour), vars))
				require.Zero(t, count, "%s by %s", name, choice)
			}
		}
	}
	require.Len(t, ran, len(panelColumns))
	require.Len(t, valued, len(files), "a value is asked of every dashboard")

	// Over time only the largest series are shown.
	for i := range 25 {
		require.NoError(t, s.trace.Exec(ctx, columns+fmt.Sprintf(`('t', 'tr', 'x%d', 'call', 'x%d', 'm', 'p', '', [], '', 'ok', 1, 0, 0,
			'[]', {}, 1, 0, 1, 0, 1, 0, `, i, i)+at+", "+at+until))
	}
	b, err := os.ReadFile("../../dashboards/calls.json")
	require.NoError(t, err)
	var d struct {
		Panels []struct {
			Targets []struct {
				RawSQL string `json:"rawSql"`
			}
		}
	}
	require.NoError(t, json.Unmarshal(b, &d))
	sql := filled(d.Panels[0].Targets[0].RawSQL, now.Add(-time.Hour), now.Add(time.Minute),
		map[string]string{"saga": here.Database("saga"), "by": "name", "tag": ""})
	series := lines(t, grafana, "SELECT DISTINCT series FROM ("+sql+")")
	require.Len(t, series, 20)
	require.Contains(t, series, "n", "the largest")
}

// lines gives the rows of an answer, each as its values with tabs between them.
func lines(t *testing.T, c *tables, sql string) []string {
	t.Helper()
	rows, err := c.Strings(context.Background(), "SELECT line, line FROM (SELECT trimRight(formatRow('TSV', *), '\\n') AS line FROM ("+sql+"))")
	require.NoError(t, err, sql)
	out := make([]string, len(rows))
	for i, row := range rows {
		out[i] = row[0]
	}
	return out
}
