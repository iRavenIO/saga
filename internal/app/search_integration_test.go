//go:build integration

package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"io/fs"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/logx"
	root "github.com/iRavenIO/saga"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/ingest"
	"github.com/stretchr/testify/require"
)

// finds makes a search and wants these traces, in any order, with the whole range looked at.
func (r *reading) finds(t *testing.T, q string, want ...string) string {
	t.Helper()
	status, body := r.search(t, r.dev, `{"q":"`+q+`"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.ElementsMatch(t, append([]string{}, want...), column(t, body, "traces", "trace"), q)
	require.Contains(t, body, `"partial":false`)
	return body
}

// writing starts a writer that keeps content, and the query service on its tables.
func writing(t *testing.T, masks ...string) (*pipeline, *reading) {
	t.Helper()
	p := ingesting(t)
	a := routes(t, p.setup)
	for _, m := range masks {
		status, body := a.do(t, a.token(t, "admin"), "POST", "/saga/v1/masks", m)
		require.Equal(t, http.StatusCreated, status, body)
	}
	w := p.writer(chq.Spans{Conn: p.trace.Conn, In: here})
	w.Capture = func() ingest.Capture { return ingest.Capture{Base: "content", Names: []string{"quiet=facts"}} }
	w.Masks = func(ctx context.Context) (ingest.Masker, string, error) { return a.masks.Compiled(ctx) }
	p.start(t, w, nil, 0)
	return p, queriesOn(t, p.setup)
}

// A search finds what the writer has acknowledged.
func TestSearch_WordOfOutput_WithinAMinute(t *testing.T) {
	p, r := writing(t)
	p.publish(t, record("spoken", "a", m{"input": "who goes there", "output": "It was Huginn, the raven."}))
	p.publish(t, record("silent", "a", m{"output": "nobody"}))
	p.drained(t)
	body := r.finds(t, "huginn RAVEN", "spoken")
	require.Contains(t, body, `"hits":[{"span":"a","side":"output","snippet":"It was Huginn, the raven."}]`)
}

func TestSearch_MaskedWordFindsNothing(t *testing.T) {
	p, r := writing(t, `{"detector":"words","config":{"words":["zanzibar"]}}`)
	p.publish(t, record("masked", "a", m{"input": "a ship to zanzibar tonight", "output": "Zanzibar it is"}))
	p.drained(t)
	r.finds(t, "zanzibar")
	r.finds(t, "ship tonight", "masked")
}

// A call whose name is kept as facts has no content in the store, so there is nothing to find of it.
func TestSearch_ContentNotKept_FindsNothing(t *testing.T) {
	p, r := writing(t)
	call := func(trace, name string) m {
		return record(trace, "cal_"+trace, m{"kind": "call", "source": "huginn", "parent": "", "name": name, "output": "plainword"})
	}
	p.publish(t, call("loud", "loud"))
	p.publish(t, call("quiet", "quiet"))
	p.drained(t)
	r.finds(t, "plainword", "loud")
}

func TestSearch_AllWordsInOneSpan(t *testing.T) {
	r := queryService(t)
	r.write(t,
		r.wrote(t, "asked", "a", "raven hall", "nothing"),
		r.wrote(t, "sides", "a", "the raven", "the hall"),
		r.wrote(t, "apart", "a", "raven", "one"),
		r.wrote(t, "apart", "b", "hall", "two"),
		// The last word of one side and the first of the other are two words.
		r.wrote(t, "joined", "a", "rav", "en hall"))
	r.finds(t, "raven hall", "asked", "sides")
	r.finds(t, "rav en", "joined")
}

var tableOf = regexp.MustCompile(`FROM \w*saga\.\w+ (FINAL )?WHERE tenant = \{p\d+:String\} `)

// Each table has traces of another tenant that would pass but for the tenant.
func TestSearch_NothingOfAnotherTenant(t *testing.T) {
	r := queryService(t)
	other := func(row chq.Row) chq.Row { row.Tenant = "other"; return row }
	r.write(t,
		r.wrote(t, "ours", "a", "raven", ""),
		r.wrote(t, "both", "a", "raven of ours", ""))
	r.write(t, other(r.wrote(t, "theirs", "a", "raven", "")))
	spans := chq.Spans{Conn: r.s.trace.Conn, In: here}
	// Only the spans: these ids are in traces of ours, or in a trace whose row is theirs.
	quiet := r.wrote(t, "quiet", "a", "nothing", "")
	r.write(t, quiet)
	require.NoError(t, spans.Insert(t.Context(), []chq.Row{
		other(r.wrote(t, "quiet", "b", "raven", "")),
		other(r.wrote(t, "both", "b", "raven of theirs", "")),
		r.wrote(t, "theirs", "b", "raven", ""),
	}))
	r.score(t, "other", "ours", "foreign", 1, "", 0)
	r.sent.said()
	body := r.finds(t, "raven", "ours", "both")
	require.NotContains(t, body, "theirs")
	require.NotContains(t, body, "foreign")
	require.NotContains(t, body, `"span":"b"`)

	said := r.sent.said()
	require.GreaterOrEqual(t, strings.Count(said, chq.Statement(here, "FROM {saga}.")), 5, said)
	require.Len(t, tableOf.FindAllString(said, -1), strings.Count(said, chq.Statement(here, "{saga}.")), "a table is read without its tenant: %s", said)
}

// What a reader is no longer shown is not found either, though the rows are still in the store.
func TestSearch_Ended_FindsNothing(t *testing.T) {
	r := queryService(t)
	short := r.wrote(t, "kept", "short", "shortword", "")
	short.RowUntil = r.now.Add(time.Hour)
	r.write(t, r.wrote(t, "kept", "a", "longword", ""), short)
	r.finds(t, "shortword", "kept")

	r.reader.Clock = moved(r.now.Add(2 * time.Hour))
	r.finds(t, "shortword")
	r.finds(t, "longword", "kept")

	r.reader.Clock = moved(r.now.Add(25 * time.Hour))
	r.finds(t, "longword")
	require.Equal(t, []string{"longword", "shortword"}, r.s.one(t, "SELECT input FROM {saga}.span ORDER BY input"),
		"the store has them no longer, so this test shows nothing")
}

// A span that was sent again replaces its row, but the store holds both until it merges them.
func TestSearch_Replaced_FoundOnceAsItIs(t *testing.T) {
	r := queryService(t)
	r.write(t, r.wrote(t, "tr", "a", "oldword common", ""))
	again := r.wrote(t, "tr", "a", "newword common", "")
	again.WrittenAt = r.now.Add(time.Second)
	r.write(t, again)
	hidden := r.wrote(t, "tr", "b", "goneword", "")
	r.write(t, hidden)
	hidden.Input, hidden.Level, hidden.WrittenAt = "", "facts", r.now.Add(time.Second)
	hidden.Span.Input = ""
	r.write(t, hidden)
	require.Len(t, r.s.one(t, "SELECT span FROM {saga}.span"), 4, "the store has merged, so this test shows nothing")
	r.finds(t, "oldword")
	r.finds(t, "goneword")
	r.finds(t, "newword", "tr")
	body := r.finds(t, "common", "tr")
	require.Equal(t, 1, strings.Count(body, `"snippet"`), body)

	// The replaced row takes no place on a page either: the trace that has the word is on the first one.
	r.write(t, r.span("older", "a", time.Hour, func(s *domain.Span) { s.Input = "oldword" }))
	status, body := r.search(t, r.dev, `{"q":"oldword","limit":1}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, []string{"older"}, column(t, body, "traces", "trace"))
}

var skipped = regexp.MustCompile(`(?s)Name: ix_text.*?Granules: (\d+)/(\d+)`)

// filler adds spans with a trace of their own each, whose content is of the words "in" and "out" with a number. They
// are enough for several granules, which is what an index leaves out, also when the store merges them.
func (r *reading) filler(t *testing.T, database string, only ...string) {
	t.Helper()
	for table, sql := range map[string]string{"span": `INSERT INTO ` + database + `.span (tenant, trace, span, kind, name, source, at, status, input, output, level,
		written_at, content_until, row_until) SELECT ?, concat('f', leftPad(toString(number), 6, '0')), 'a', 'call', 'chat', 'huginn', now64(3) - INTERVAL 1 MINUTE, 'ok',
		concat('in', toString(number)), concat('out', toString(number)), 'content', now64(3), now() + INTERVAL 1 DAY, now() + INTERVAL 2 DAY FROM numbers(50000)`,
		"trace": `INSERT INTO ` + database + `.trace (tenant, trace, first_at, last_at, root_name, root_kind, spans, calls, written_at, row_until)
		SELECT ?, concat('f', leftPad(toString(number), 6, '0')), now64(3) - INTERVAL 1 MINUTE, now64(3), 'chat', 'call', 1, 1, now64(3), now() + INTERVAL 2 DAY FROM numbers(50000)`} {
		if len(only) == 0 || slices.Contains(only, table) {
			require.NoError(t, r.s.trace.Exec(t.Context(), sql, r.s.stack.Tenant))
		}
	}
}

// inner cuts out of a statement the part that looks for the spans: EXPLAIN does not go into it.
func inner(q string) string {
	from := strings.Index(q, "(SELECT trace FROM ")
	if from < 0 {
		return q
	}
	depth := 0
	for i, c := range q[from:] {
		switch c {
		case '(':
			depth++
		case ')':
			if depth--; depth == 0 {
				return q[from+1 : from+i]
			}
		}
	}
	return q
}

// explained gives what the store plans for every statement of a search that looks for the words.
func (r *reading) explained(t *testing.T, q string, want ...string) string {
	t.Helper()
	var plans strings.Builder
	r.sent.before = func(ctx context.Context, q string, args []any) {
		if !strings.Contains(q, "hasToken") {
			return
		}
		// A plan has more lines than the answer of the statement may have. The words stay beside it.
		ctx = clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{"max_result_rows": 0}))
		rows, err := r.sent.to.Query(ctx, "EXPLAIN indexes = 1 "+inner(q), args...)
		require.NoError(t, err)
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var line string
			require.NoError(t, rows.Scan(&line))
			plans.WriteString(line + "\n")
		}
		require.NoError(t, rows.Err())
	}
	defer func() { r.sent.before = nil }()
	r.finds(t, q, want...)
	return plans.String()
}

func requirePruned(t *testing.T, plan string) {
	t.Helper()
	found := skipped.FindAllStringSubmatch(plan, -1)
	require.NotEmpty(t, found, "the text index is not used: %s", plan)
	less := false
	for _, f := range found {
		kept, _ := strconv.Atoi(f[1])
		all, _ := strconv.Atoi(f[2])
		less = less || kept < all
	}
	require.True(t, less, "the text index leaves nothing out: %s", plan)
}

// The index is on both sides together, since a word may be in either.
func TestSearch_UsesTheTextIndex(t *testing.T) {
	r := queryService(t)
	r.filler(t, "{saga}")
	requirePruned(t, r.explained(t, "in3 out3", "f000003"))
	requirePruned(t, r.explained(t, "out49999", "f049999"))
}

// elsewhere passes statements on to the tables of another database.
type elsewhere struct {
	to       chq.Querier
	database string
}

func (e elsewhere) Query(ctx context.Context, q string, args ...any) (driver.Rows, error) {
	return e.to.Query(ctx, strings.ReplaceAll(q, here.Database("saga")+".", e.database+"."), args...)
}

// migration is a file of the trace store, statement by statement, for tables in this database.
func migration(t *testing.T, database, name string) []string {
	t.Helper()
	b, err := fs.ReadFile(root.Migrations, "migrations/clickhouse/"+name)
	require.NoError(t, err)
	var out []string
	for _, s := range strings.Split(strings.ReplaceAll(string(b), "{saga}", database), "-- +next") {
		out = append(out, strings.TrimSpace(s))
	}
	return out
}

// Rows that were written before the migration are found before, during and after it, and afterwards with the index.
// The tables are made by the earlier migrations, in a database of this test alone.
func TestMigration_TextIndex_RowsFromBefore(t *testing.T) {
	r := queryService(t)
	database := "made" + strings.ToLower(r.s.stack.Tenant[len(r.s.stack.Tenant)-10:])
	run := func(sql string) {
		t.Helper()
		require.NoError(t, r.s.trace.Exec(t.Context(), sql), sql)
	}
	run("CREATE DATABASE " + database)
	t.Cleanup(func() { require.NoError(t, r.s.trace.Exec(context.Background(), "DROP DATABASE "+database+" SYNC")) })
	table := regexp.MustCompile(`(?m)^(CREATE TABLE IF NOT EXISTS|ALTER TABLE) ` + database + `\.(span|trace|score)\b`)
	for _, file := range []string{"0001_init.sql", "0003_path.sql", "0004_owner.sql", "0005_comment.sql"} {
		for _, sql := range migration(t, database, file) {
			if table.MatchString(sql) {
				run(sql)
			}
		}
	}
	r.filler(t, database)
	r.sent.to = elsewhere{r.s.trace, database}
	r.finds(t, "in2 out2", "f000002")

	for range 2 { // a second time changes nothing
		for _, sql := range migration(t, database, "0006_search.sql") {
			run(sql)
		}
		r.finds(t, "in2 out2", "f000002")
	}
	// A copy of the older version names no index when it writes, so its rows get it too.
	r.write(t, r.wrote(t, "late", "a", "inlate", "outlate"))
	for _, name := range []string{"span", "trace"} {
		run("INSERT INTO " + database + "." + name + " SELECT * FROM {saga}." + name + " WHERE tenant = '" + r.s.stack.Tenant + "'")
	}
	for {
		left := r.s.one(t, "SELECT toString(count()) FROM system.mutations WHERE database = '"+database+"' AND is_done = 0")
		if left[0] == "0" {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	requirePruned(t, r.explained(t, "in2 out2", "f000002"))
	r.finds(t, "inlate outlate", "late")
	require.Equal(t, []string{"ix_text"}, r.s.one(t, "SELECT name FROM system.data_skipping_indices WHERE database = '"+
		database+"' AND table = 'span'"))
}

// To drop the old indexes is a mutation, which waits for the merges that run. The migration does not wait with it: it
// would pass its own time on a large store. Here no merge or mutation ends before the test lets it.
func TestMigration_TextIndex_WaitsForNoMerge(t *testing.T) {
	r := queryService(t)
	database := "held" + strings.ToLower(r.s.stack.Tenant[len(r.s.stack.Tenant)-10:])
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	run := func(sql string) {
		t.Helper()
		require.NoError(t, r.s.trace.Exec(ctx, sql), sql)
	}
	run("CREATE DATABASE " + database)
	t.Cleanup(func() { require.NoError(t, r.s.trace.Exec(context.Background(), "DROP DATABASE "+database+" SYNC")) })
	run(migration(t, database, "0001_init.sql")[0])
	r.filler(t, database, "span")
	run("SYSTEM STOP MERGES " + database + ".span")
	for _, sql := range migration(t, database, "0006_search.sql") {
		run(sql)
	}
	require.NotEqual(t, []string{"0"}, r.s.one(t, "SELECT toString(count()) FROM system.mutations WHERE database = '"+database+"' AND is_done = 0"),
		"nothing was held up, so this test shows nothing")
	run("SYSTEM START MERGES " + database + ".span")
}

// ClickHouse writes every statement into its own logs, with the values of the parameters. A word of a search can be
// a secret, so it must reach the store in another way.
func TestSearch_WordsAreInNoLog(t *testing.T) {
	r := queryService(t)
	logs := &safeBuffer{}
	logx.Setup(logs, "query", true)
	t.Cleanup(func() { logx.Setup(logs, "", false) })
	// The word is made of two halves, so that the questions below do not write it into the logs themselves.
	one, two := "hush"+strings.ToLower(r.s.stack.Tenant[len(r.s.stack.Tenant)-8:]), "secretword"
	word := one + two
	for i := range 3 {
		r.write(t, r.wrote(t, fmt.Sprintf("tr%d", i), "a", "before "+word+" after", ""))
	}
	body := r.finds(t, word, "tr0", "tr1", "tr2")
	require.Contains(t, body, "before "+word+" after")
	status, body := r.search(t, r.dev, `{"q":"`+word+`","limit":2}`)
	require.Equal(t, http.StatusOK, status, body)
	require.NotEmpty(t, cursorOf(t, body))
	r.reader.Bounds = &chq.Limits{Time: time.Minute, Rows: 1, Memory: 1 << 30, Bytes: 1 << 30}
	status, body = r.search(t, r.dev, `{"q":"`+word+`"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, `"partial":true`)

	require.NoError(t, r.s.trace.Exec(t.Context(), "SYSTEM FLUSH LOGS"))
	ours := "%" + r.s.stack.Tenant + "%"
	require.NotEqual(t, []string{"0"}, r.s.one(t, "SELECT toString(count()) FROM system.query_log WHERE query LIKE '%hasToken%' AND query LIKE '"+ours+"'"),
		"the store logged no search, so this test shows nothing")
	for table, columns := range map[string]string{"query_log": "query, formatted_query, exception, toString(Settings)", "text_log": "message",
		"processors_profile_log": "plan_step_description"} {
		require.Equal(t, []string{"0"}, r.s.one(t, "SELECT toString(count()) FROM system."+table+" WHERE event_time > now() - 600 AND positionCaseInsensitive(concat("+
			columns+", ''), concat('"+one+"', '"+two+"')) > 0"), table)
	}
	require.NotContains(t, logs.String(), word)
	require.NotContains(t, dump(t, r.s.store), word)
	// The cache of conditions writes them down at a level of logging that this store may not have on, so it is off.
	require.Equal(t, []string{"0"}, r.s.one(t, "SELECT toString(count()) FROM system.query_log WHERE query LIKE '%hasToken%' AND query LIKE '"+ours+
		"' AND Settings['use_query_condition_cache'] != '0'"))
	// Every statement had its bounds, that of the rows among them.
	require.Equal(t, []string{"0"}, r.s.one(t, "SELECT toString(count()) FROM system.query_log WHERE query LIKE '%hasToken%' AND query LIKE '"+ours+
		"' AND NOT (mapContains(Settings, 'max_result_rows') AND mapContains(Settings, 'max_rows_to_read') AND mapContains(Settings, 'max_bytes_to_read') "+
		"AND mapContains(Settings, 'max_memory_usage') AND mapContains(Settings, 'max_execution_time'))"))
}

// Each bound is held by the store. The answer then says that it is not the whole one.
func TestSearch_BoundsOfTheStore_Partial(t *testing.T) {
	r := queryService(t)
	r.many(t, 200_000)
	var rows []chq.Row
	for i := range 200 {
		rows = append(rows, r.wrote(t, fmt.Sprintf("t%07d", i), "a", strings.Repeat("filler ", 2000)+"needle", ""))
	}
	require.NoError(t, chq.Spans{Conn: r.s.trace.Conn, In: here}.Insert(t.Context(), rows))
	wide := chq.Limits{Time: time.Minute, Rows: 1e9, Memory: 4 << 30, Bytes: 1 << 40}
	r.reader.Bounds = &wide
	status, body := r.search(t, r.dev, `{"q":"needle"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, `"partial":false`)
	require.Len(t, column(t, body, "traces", "trace"), 50)

	rowsBound, memory, size := wide, wide, wide
	rowsBound.Rows, memory.Memory, size.Bytes = 100, 1<<20, 1000
	for name, bound := range map[string]chq.Limits{"rows": rowsBound, "memory": memory, "bytes": size} {
		r.reader.Bounds = &bound
		status, body = r.search(t, r.dev, `{"q":"needle"}`)
		require.Equal(t, http.StatusOK, status, name+body)
		require.Contains(t, body, `"partial":true`, name)
	}
}

// The store ends a statement that takes too long and does not answer with what it has so far. The clock of the service
// stands still here, so only the store can say that the time was over.
func TestSearch_TimeOfTheStore_Partial(t *testing.T) {
	r := queryService(t)
	r.many(t, 200_000)
	r.reader.Clock = moved(r.now)
	r.reader.Bounds = &chq.Limits{Time: time.Millisecond, Rows: 1e9, Memory: 4 << 30, Bytes: 1 << 40}
	status, body := r.search(t, r.dev, `{"q":"needle"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, `"partial":true`)
	require.NotEmpty(t, cursorOf(t, body))
}

// A word is found in every script, whatever signs stand beside it, in the text and in the search alike.
func TestSearch_WordsOfEveryScript(t *testing.T) {
	r := queryService(t)
	texts := map[string]string{
		"quotes":   "He said “Raven” and left",
		"dash":     "the falcon\u2014black as night…",
		"persian":  "«سلام»، می\u200cشود گفت؛ کتاب\u200cها؟",
		"arabic":   "مرحبا، كيف الحال؟",
		"mixed":    "see \u202bعقاب\u202c/Eagle\u200f، ok",
		"chinese":  "我喜欢乌鸦。你好，世界！",
		"latin":    "Élan in the café: naïve ÇA Straße",
		"parts":    "re\u0301sume\u0301 done",
		"emoji":    "owl🦉tree ❤\ufe0fheart 1\ufe0f\u20e3step",
		"greek":    "ΟΔΟΣ'Α ΛΟΓΟΣ",
		"cyrillic": "Привет, МИР!",
		"digits":   "۱۲۳ x²",
		"hindi":    "हिन्दी।भाषा",
	}
	var rows []chq.Row
	for trace, text := range texts {
		rows = append(rows, r.wrote(t, trace, "a", "", text))
	}
	r.write(t, rows...)
	for q, want := range map[string]string{
		"raven": "quotes", "“raven”": "quotes", "falcon": "dash", "black": "dash", "night": "dash",
		"سلام": "persian", "«سلام»،": "persian", "می\u200cشود": "persian", "میشود": "persian", "گفت": "persian", "کتاب\u200cها": "persian",
		"مرحبا": "arabic", "الحال؟": "arabic", "عقاب": "mixed", "eagle": "mixed",
		"我喜欢乌鸦": "chinese", "你好 世界": "chinese",
		"élan": "latin", "CAFÉ": "latin", "cafe\u0301": "latin", "naïve ça": "latin", "straße": "latin", "RÉSUMÉ": "parts",
		"owl": "emoji", "tree": "emoji", "heart": "emoji", "step": "emoji", "🦉owl": "emoji",
		"οδοσ": "greek", "οδος": "greek", "λόγος": "", "ΛΟΓΟΣ": "greek", "привет мир": "cyrillic",
		"۱۲۳": "digits", "x": "digits", "भाषा": "hindi", "हिन्दी": "hindi",
		// What is not found: a part of a run without spaces, a letter without its accent, digits of another script.
		"乌鸦": "", "cafe": "", "123": "", "strasse": "",
	} {
		status, body := r.search(t, r.dev, `{"q":"`+q+`"}`)
		require.Equal(t, http.StatusOK, status, "%q: %s", q, body)
		expected := []string{}
		if want != "" {
			expected = append(expected, want)
		}
		require.Equal(t, expected, column(t, body, "traces", "trace"), "%q", q)
	}
}

// The index is used for words of any script and leaves out what does not hold them.
func TestSearch_UsesTheTextIndex_AnyScript(t *testing.T) {
	r := queryService(t)
	r.filler(t, "{saga}")
	r.write(t, r.wrote(t, "far", "a", "«سلام»", "\u2014Élan\u2014"))
	requirePruned(t, r.explained(t, "سلام élan", "far"))
}

// The piece of text that is shown holds the word, and not something that the word is a part of.
func TestSearch_SnippetShowsTheWord(t *testing.T) {
	r := queryService(t)
	pad := strings.Repeat("filler ", 40)
	r.write(t, r.wrote(t, "tr", "a", "start of it "+pad+"the “ART” here "+pad+"start", ""),
		r.wrote(t, "fa", "a", "کتاب\u200cهایم "+pad+"می\u200cشود، کتاب\u200cها؟ "+pad, ""))
	require.Contains(t, r.finds(t, "art", "tr"), "the “ART” here")
	require.Contains(t, r.finds(t, "کتابها", "fa"), "می\u200cشود، کتاب\u200cها؟")
}

// Pages hold together while traces arrive, and each trace is on one of them once.
func TestSearch_Pages(t *testing.T) {
	r := queryService(t)
	r.write(t, r.wrote(t, "edge", "a", "raven", ""))
	at := func(trace string, ago time.Duration) chq.Row {
		return r.span(trace, "a", ago, func(s *domain.Span) { s.Input = "raven" })
	}
	// Three of one moment, and one at the far end of the range of a day.
	r.write(t, at("same1", time.Hour), at("same2", time.Hour), at("same3", time.Hour), at("far", 23*time.Hour))
	const ask = `{"q":"raven","limit":2%s}`
	status, body := r.search(t, r.dev, fmt.Sprintf(ask, ""))
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, []string{"edge", "same3"}, column(t, body, "traces", "trace"))
	next := cursorOf(t, body)

	r.write(t, at("newer", time.Second), at("same0", 30*time.Minute))
	// Time goes on too: the range of the search is the one it began with.
	r.queries.Clock = moved(r.now.Add(5 * time.Hour))
	var got []string
	for next != "" {
		status, body = r.search(t, r.dev, fmt.Sprintf(ask, `,"cursor":"`+next+`"`))
		require.Equal(t, http.StatusOK, status, body)
		got, next = append(got, column(t, body, "traces", "trace")...), cursorOf(t, body)
	}
	require.Equal(t, []string{"same2", "same1", "far"}, got)
}

// A cursor says nothing, and is good for the caller and the search it was made for.
func TestSearch_Cursor_OnlyItsOwn(t *testing.T) {
	r := queryService(t)
	r.write(t, r.wrote(t, "hushtrace1", "a", "raven hall", ""), r.wrote(t, "hushtrace2", "a", "raven hall", ""))
	other := r.issuer.Token(t, map[string]any{"role": "developer", "sub": "usr_01j00000000000000000000009"})
	status, body := r.search(t, r.dev, `{"q":"raven","limit":1}`)
	require.Equal(t, http.StatusOK, status, body)
	c := cursorOf(t, body)
	require.NotEmpty(t, c)
	raw, err := base64.RawURLEncoding.DecodeString(c)
	require.NoError(t, err)
	// Any byte can be among 32 random ones, so a single one, such as a bracket, tells nothing.
	require.Len(t, raw, 32)
	require.False(t, bytes.Contains(raw, []byte("hush")), "the cursor can be read: %q", raw)

	changed := "A" + c[1:]
	if changed == c {
		changed = "B" + c[1:]
	}
	list := cursorOf(t, second(r.get(t, r.dev, "/saga/v1/traces?limit=1")))
	require.NotEmpty(t, list)
	r.sent.said()
	for name, c := range map[string][2]string{
		"another member":   {other, `{"q":"raven","limit":1,"cursor":"` + c + `"}`},
		"other words":      {r.dev, `{"q":"hall","limit":1,"cursor":"` + c + `"}`},
		"another filter":   {r.dev, `{"q":"raven","status":"ok","limit":1,"cursor":"` + c + `"}`},
		"another range":    {r.dev, `{"q":"raven","from":"` + r.ago(time.Hour) + `","limit":1,"cursor":"` + c + `"}`},
		"a changed cursor": {r.dev, `{"q":"raven","limit":1,"cursor":"` + changed + `"}`},
		"one of a list":    {r.dev, `{"q":"raven","limit":1,"cursor":"` + list + `"}`},
	} {
		status, body := r.search(t, c[0], c[1])
		require.Equal(t, http.StatusBadRequest, status, name+body)
		require.Contains(t, body, `"field":"cursor"`, name)
	}
	require.Empty(t, r.sent.said(), "something was read for a wrong cursor")

	status, body = r.search(t, r.dev, `{"q":"raven","limit":50,"cursor":"`+c+`"}`)
	require.Equal(t, http.StatusOK, status, body)
	require.Equal(t, []string{"hushtrace1"}, column(t, body, "traces", "trace"))

	// Its life is bounded, and what is kept of it names no word and not the cursor.
	kept := slices.DeleteFunc(strings.Split(dump(t, r.s.store), "\n"), func(l string) bool { return !strings.HasPrefix(l, "saga:search:") })
	require.NotEmpty(t, kept)
	require.NotContains(t, dump(t, r.s.store), c)
	require.NotContains(t, dump(t, r.s.store), "raven")
	for _, key := range kept {
		left, err := r.s.store.Run(t.Context(), cache.NewScript("return redis.call('PTTL', KEYS[1])"), []string{key})
		require.NoError(t, err)
		require.Greater(t, left.(int64), int64(0))
		require.NoError(t, r.s.store.Del(t.Context(), key))
	}
	status, body = r.search(t, r.dev, `{"q":"raven","limit":1,"cursor":"`+c+`"}`)
	require.Equal(t, http.StatusBadRequest, status, body)
}

func second(_ int, body string) string { return body }

// The words are never part of a statement, whatever they hold.
func TestSearch_WordsChangeNoStatement(t *testing.T) {
	r := queryService(t)
	r.write(t, r.wrote(t, "tr", "a", "raven", ""))
	statements := func(q string) string {
		r.sent.said()
		status, body := r.search(t, r.dev, q)
		require.Equal(t, http.StatusOK, status, body)
		require.Empty(t, column(t, body, "traces", "trace"), q)
		return r.sent.said()
	}
	plain := statements(`{"q":"one two","user":"plain"}`)
	// Two words each, so that the statement has the same number of them.
	for _, hostile := range []string{"raven%' _x", "'raven') OR'", "{p1:String}", `raven\\\\' .*x`, "raven\\u0000x"} {
		require.Equal(t, plain, statements(`{"q":"`+hostile+`","user":"' OR 1=1 --"}`), hostile)
	}
	require.NotContains(t, plain, "one two")
}
