//go:build integration

package app

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

// measure is the environment variable that lets the million traces be made. It takes minutes, so the common run
// does not do it.
const measure = "SAGA_MEASURE"

func TestList_OneMillionTraces_Time(t *testing.T) {
	if os.Getenv(measure) == "" {
		t.Logf("NOT MEASURED: set %s=1 to make a million traces and time the lists", measure)
		return
	}
	var disk syscall.Statfs_t
	require.NoError(t, syscall.Statfs(".", &disk))
	require.Greater(t, disk.Bavail*uint64(disk.Bsize), uint64(10<<30), "less than 10 GB is free")
	const total, runs = 1_000_000, 7
	r := queryService(t)
	r.many(t, total)
	// Every tenth trace has a score; it is low for every hundredth.
	require.NoError(t, r.s.trace.Exec(t.Context(), `INSERT INTO {saga}.score SELECT ?, concat('scr', toString(number)),
		concat('t', leftPad(toString(number * 10), 7, '0')), '', '', 'quality', if(number % 10 = 0, 0.1, 0.9), '', 'api', '', '', '',
		now64(3), 0, now() + INTERVAL 1 DAY, now() + INTERVAL 1 DAY, '' FROM numbers(100000)`, r.s.stack.Tenant))

	// first gives the ids that the first page must hold, worked out from the rule the rows were made by.
	first := func(passes func(i int) bool) []string {
		out := []string{}
		for i := 0; i < total && len(out) < 50; i++ {
			if passes(i) {
				out = append(out, fmt.Sprintf("t%07d", i))
			}
		}
		return out
	}
	// A million traces 2.5 seconds apart are 29 days. "all" is every one of them.
	all := "from=" + url.QueryEscape(r.ago(31*24*time.Hour))
	cases := []struct {
		name, query string
		passes      func(int) bool
	}{
		{"none (last 24 hours)", "", func(int) bool { return true }},
		{"range of 31 days", all, func(int) bool { return true }},
		{"user", all + "&user=usr_7", func(i int) bool { return i%1000 == 7 }},
		{"session", all + "&session=s7", func(i int) bool { return i%100_000 == 7 }},
		{"name", all + "&name=name7", func(i int) bool { return i%20 == 7 }},
		{"model", all + "&model=m7", func(i int) bool { return i%10 == 7 }},
		{"status=error", all + "&status=error", func(i int) bool { return i%100 == 7 }},
		{"tag.env", all + "&tag.env=prod", func(i int) bool { return i%4 == 0 }},
		{"min_credits", all + "&min_credits=99", func(i int) bool { return i%100 == 99 }},
		{"min_ms", all + "&min_ms=999", func(i int) bool { return i%1000 == 999 }},
		{"score.quality.below", all + "&score.quality.below=0.5", func(i int) bool { return i%100 == 0 }},
	}
	table := fmt.Sprintf("| List (first page of 50) | Median | Slowest | of %d runs, %d traces |\n|---|---|---|---|\n", runs, total)
	timed := func(name, path string, check func(body string)) {
		var took []time.Duration
		for range runs {
			start := time.Now()
			status, body := r.do(t, r.see, "GET", path, "")
			took = append(took, time.Since(start))
			require.Equal(t, http.StatusOK, status, name+body)
			check(body)
		}
		slices.Sort(took)
		table += fmt.Sprintf("| %s | %d ms | %d ms | |\n", name, took[runs/2].Milliseconds(), took[runs-1].Milliseconds())
	}
	for _, c := range cases {
		want := first(c.passes)
		timed("traces, "+c.name, "/saga/v1/traces?"+c.query, func(body string) {
			require.Equal(t, want, column(t, body, "traces", "trace"), c.name)
		})
	}
	// The page after the first.
	_, body := r.get(t, r.see, "/saga/v1/traces?"+all)
	timed("traces, second page of 31 days", "/saga/v1/traces?"+all+"&cursor="+cursorOf(t, body), func(body string) {
		require.Equal(t, "t0000050", column(t, body, "traces", "trace")[0])
	})
	timed("sessions, 31 days", "/saga/v1/sessions?"+all, func(body string) {
		require.Len(t, column(t, body, "sessions", "session"), 50)
	})
	timed("users, 31 days", "/saga/v1/users?"+all, func(body string) {
		require.Equal(t, "usr_0", column(t, body, "users", "user")[0])
	})
	// The overview reads spans: a million calls, 2.5 seconds apart, the newest now.
	require.NoError(t, r.s.trace.Exec(t.Context(), `INSERT INTO {saga}.span (tenant, trace, span, kind, name, source, at, ms,
		first_ms, status, user, model, credits, level, written_at, content_until, row_until)
		SELECT ?, concat('t', toString(number)), 's', 'call', concat('name', toString(number % 20)), 'huginn',
		now64(3) - toIntervalMillisecond(number * 2500), number % 1000, number % 500, if(number % 100 = 7, 'error', 'ok'),
		concat('usr_', toString(number % 1000)), concat('m', toString(number % 10)), number % 100, 'facts', now64(3),
		now() + INTERVAL 1 DAY, now() + INTERVAL 40 DAY FROM numbers(1000000)`, r.s.stack.Tenant))
	for name, query := range map[string]string{"overview, last 24 hours": "", "overview, 31 days": all} {
		timed(name, "/saga/v1/overview?"+query, func(body string) { require.Contains(t, body, `"value":"m7"`) })
	}
	found, err := r.reader.Traces(t.Context(), domain.Filter{}, nil, 1)
	require.NoError(t, err)
	require.Len(t, found, 1)
	t.Log("\n" + table)
}
