//go:build integration

package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/rq"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/retain"
	"github.com/iRavenIO/saga/internal/store"
	"github.com/stretchr/testify/require"
)

// removal is the work of the ingest service on the stores of a test, with a clock that the test moves.
type removal struct {
	*reading
	clock   *testkit.FakeClock
	events  *testkit.FakeQueue
	objects *blob.Store
	users   *retain.Users
	spans   chq.Spans
	down    bool
}

func removing(t *testing.T) *removal {
	t.Helper()
	r := &removal{reading: queryService(t)}
	s := r.s
	r.clock = testkit.Clock(time.Now())
	r.events = testkit.Queue(s.stack.Tenant, r.clock)
	r.objects = developmentObjects(t, s, s.stack.Var("DEV_OBJECT_STORE_ENDPOINT"), s.stack.Var("DEV_OBJECT_STORE_SECRET_KEY"))
	r.spans = chq.Spans{Conn: s.trace.Conn, In: here}
	leases := &store.Leases{DB: s.db, Tenant: s.stack.Tenant}
	files := &retain.Files{Tenant: s.stack.Tenant, Cache: s.store, Leases: leases, Clock: r.clock,
		Marks: &store.Gone{DB: s.db, Tenant: s.stack.Tenant},
		Trace: func(context.Context) (retain.Trace, error) {
			if r.down {
				return nil, errors.New("down")
			}
			return r.spans, nil
		},
		Objects: func(context.Context) (retain.Objects, error) { return r.objects, nil }}
	r.users = &retain.Users{Tenant: s.stack.Tenant, Deletions: &store.Deletions{DB: s.db, Tenant: s.stack.Tenant, Clock: r.clock},
		Files: files, Leases: leases, Cache: s.store, Queue: r.events, Clock: r.clock, Holder: "test"}
	return r
}

func (r *removal) deleted(t *testing.T, user string) {
	t.Helper()
	data, err := json.Marshal(map[string]string{"user": user})
	require.NoError(t, err)
	require.NoError(t, r.users.Deleted(t.Context(), queue.Message{Tenant: r.s.stack.Tenant, Data: data}))
}

func (r *removal) put(t *testing.T, sha string) string {
	t.Helper()
	require.NoError(t, r.objects.Put(t.Context(), "media/"+sha, strings.NewReader("made up"), 7))
	t.Cleanup(func() { _ = r.objects.Delete(context.Background(), "media/"+sha) })
	return "odin-media://" + sha + "/image/png"
}

func (r *removal) there(t *testing.T, sha string) bool {
	t.Helper()
	list, err := r.objects.List(t.Context(), "media/"+sha, "")
	require.NoError(t, err)
	return len(list) == 1
}

// holds gives every column of every table of both stores of Saga in which a row of ours holds the text.
func (r *removal) holds(t *testing.T, text string) []string {
	t.Helper()
	var out []string
	columns := read2(t, r.s.db, "SELECT m.name, p.name FROM sqlite_master m, pragma_table_info(m.name) p"+
		" WHERE m.type = 'table' AND m.name LIKE 'saga\\_%' ESCAPE '\\'")
	require.Greater(t, len(columns), 50)
	// What another tenant holds is not ours to remove. Not every table has the column.
	scoped := map[string]bool{}
	for _, c := range columns {
		scoped[c[0]] = scoped[c[0]] || c[1] == "tenant_id"
	}
	for _, c := range columns {
		q := "SELECT count(*) FROM " + c[0] + " WHERE instr(CAST(" + c[1] + " AS TEXT), ?) > 0"
		if scoped[c[0]] {
			q += " AND tenant_id != 'other'"
		}
		var n int64
		require.NoError(t, r.s.db.QueryOne(t.Context(), rq.Strong, rq.Stmt{SQL: q, Args: []any{text}}, &n))
		if n > 0 {
			out = append(out, c[0]+"."+c[1])
		}
	}
	columns = r.s.rows(t, "SELECT table, name FROM system.columns WHERE database = '{saga}'")
	require.Greater(t, len(columns), 100)
	scoped = map[string]bool{}
	for _, c := range columns {
		scoped[c[0]] = scoped[c[0]] || c[1] == "tenant"
	}
	for _, c := range columns {
		q := "SELECT toString(count()), '' FROM {saga}." + c[0] + " WHERE position(toString(`" + c[1] + "`), '" + text + "') > 0"
		if scoped[c[0]] {
			q += " AND tenant != 'other'"
		}
		if r.s.rows(t, q)[0][0] != "0" {
			out = append(out, c[0]+"."+c[1])
		}
	}
	return out
}

func read2(t *testing.T, db *rq.DB, sql string) [][2]string {
	t.Helper()
	rows, err := db.Query(t.Context(), rq.Strong, rq.Stmt{SQL: sql})
	require.NoError(t, err)
	var out [][2]string
	for rows.Next() {
		var v [2]string
		require.NoError(t, rows.Scan(&v[0], &v[1]))
		out = append(out, v)
	}
	return out
}

func (r *removal) sql(t *testing.T, sql string, args ...any) {
	t.Helper()
	_, err := r.s.db.Exec(t.Context(), rq.Stmt{SQL: sql, Args: args})
	require.NoError(t, err, sql)
}

func sha64(c string) string { return strings.Repeat(c, 64) }

func TestDeletedUser_ContentMediaIdGone_EveryTable(t *testing.T) {
	r := removing(t)
	ctx, tenant := t.Context(), r.s.stack.Tenant
	gone, stays := ids.New("usr"), ids.New("usr")
	const word, kept = "zebraword", "keepword"
	own, shared := sha64("a"), sha64("b")
	ownRef, sharedRef := r.put(t, own), r.put(t, shared)

	theirs := func(user, text string, media ...string) func(*domain.Span) {
		return func(s *domain.Span) {
			s.User, s.Key, s.Input, s.Output, s.Session = user, "key_1", text+" in", text+" out", text
			s.Groups, s.Tags, s.Meta = domain.Strings{text}, domain.Pairs{"t": text}, domain.Pairs{"m": text}
			s.Media = media
			s.Credits, s.Usage.InputToken = 7, 3
		}
	}
	span := func(owner, trace, id string, change func(*domain.Span)) chq.Row {
		row := r.span(trace, id, time.Minute, change)
		row.Owner = chq.OwnerOf(owner, "")
		return row
	}
	of := theirs(gone, word, ownRef, sharedRef)
	other := span(gone, "tr-gone", "srv", func(s *domain.Span) { s.Input, s.Parent = "serverword", "c1" })
	mine := span(gone, "tr-gone", "c1", of)
	program := span(gone, "tr-gone", "p1", func(s *domain.Span) {
		theirs(gone, word)(s)
		s.Source, s.Kind, s.Name, s.Tries, s.Code = "api", "tool", word, domain.Structured(`["`+word+`"]`), word
	})
	others := span(stays, "tr-stays", "c2", theirs(stays, kept, sharedRef))
	// The other user's content, and with it the shared file, lasts beyond the days this test lets pass.
	later := time.Now().Add(90 * 24 * time.Hour)
	others.ContentUntil, others.RowUntil = later, later
	// A span of another named user in the same trace is that user's.
	named := span(gone, "tr-gone", "n1", func(s *domain.Span) { s.User, s.Input, s.Parent = stays, "otherword", "c1" })
	foreign := span(gone, "tr-foreign", "c3", theirs(gone, "foreignword"))
	foreign.Tenant = "other"
	call := span("", "tr-call", "c4", func(s *domain.Span) {
		s.Key, s.Input, s.Output, s.Tags = "key_evals", word+" asked", word+" answered", domain.Pairs{"saga": "experiment"}
	})
	r.write(t, mine, other, program, named, others, foreign, call)
	for _, sha := range []string{own, shared} {
		require.NoError(t, r.spans.Files(ctx, []chq.File{{SHA: sha, Type: "image/png", Bytes: 7, Until: later}}))
	}
	score := func(id, trace, span, source, author, comment string) chq.NewScore {
		return chq.NewScore{ID: id, Trace: trace, Span: span, Name: "good", Number: 1, Source: source, Author: author,
			Comment: comment, At: time.Now(), CommentUntil: time.Now().Add(time.Hour), CommentMost: time.Now().Add(time.Hour)}
	}
	require.NoError(t, r.spans.Scores(ctx, tenant, []chq.NewScore{
		score("s1", "tr-gone", "c1", "user", gone, word), score("s2", "tr-gone", "", "review", gone, word),
		score("s3", "tr-stays", "c2", "review", stays, kept), score("s4", "tr-gone", "c1", "review", stays, word+" quoted"),
		score("s5", "tr-stays", "c2", "review", gone, word), score("s6", "tr-call", "", "judge", "", word)}))
	item := func(id, trace, span, text string) chq.Item {
		return chq.Item{ID: id, FromTrace: trace, FromSpan: span, Input: text, Expected: text, Meta: "{}", AddedAt: time.Now()}
	}
	require.NoError(t, r.spans.AddItems(ctx, tenant, "dst_1", 1, []chq.Item{item("dsi_gone", "tr-gone", "c1", word), item("dsi_stays", "tr-stays", "c2", kept)}))
	require.NoError(t, r.spans.AddRow(ctx, tenant, chq.ExperimentRow{Experiment: "exp_1", Item: "dsi_gone", Trace: "tr-call", Output: word, Ms: 5, Credits: 9, At: time.Now()}))
	require.NoError(t, r.spans.AddRow(ctx, tenant, chq.ExperimentRow{Experiment: "exp_1", Item: "dsi_stays", Output: kept, At: time.Now()}))

	filter := func(user string) string { return `{"user":"` + user + `"}` }
	const at = ", tenant_id, created_at, updated_at) VALUES ("
	r.sql(t, "INSERT INTO saga_dataset (id, name, item_version, items"+at+"'dst_1', 'd', 1, 2, ?, 0, 0)", tenant)
	for i, v := range []struct {
		id, owner string
		shared    int
		by        string
	}{{"v1", gone, 0, stays}, {"v2", gone, 1, gone}, {"v3", stays, 0, gone}, {"v4", stays, 0, stays}} {
		r.sql(t, "INSERT INTO saga_view (id, name, owner, shared, page, filter"+at+"?, 'n', ?, ?, 'traces', ?, ?, ?, 0)",
			v.id, v.owner, v.shared, filter(v.by), tenant, i)
	}
	share := func(id, tenant, maker, ender string, ended int) {
		r.sql(t, "INSERT INTO saga_share (id, trace, token_hash, content, seen_to, maker_kind, maker_id, ender_kind, ender_id, expires_at, ended_at"+
			at+"?, 'tr-stays', ?, 1, 0, 'user', ?, 'user', ?, 9999999999999, ?, ?, 0, 0)", id, id, maker, ender, ended, tenant)
	}
	share("shr_1", tenant, gone, "", 0)
	share("shr_2", tenant, stays, gone, 5)
	share("shr_3", tenant, stays, "", 0)
	share("shr_4", "other", gone, "", 0)
	r.sql(t, "INSERT INTO saga_review_item (id, queue, trace, state, assignee, claimed_at, done_by"+at+"'i1', 'q', 'tr-stays', 'done', ?, 1, ?, ?, 0, 0)", gone, gone, tenant)
	r.sql(t, "INSERT INTO saga_review_item (id, queue, trace, state, assignee, claimed_at"+at+"'i2', 'q', 'tr-gone', 'open', ?, 1, ?, 0, 0)", stays, tenant)
	r.sql(t, "INSERT INTO saga_experiment (id, name, dataset, dataset_version, target, state, made_by"+at+"'exp_1', 'e', 'dst_1', 1, ?, 'finished', ?, ?, 0, 0)", filter(gone), gone, tenant)
	r.sql(t, "INSERT INTO saga_prompt_version (prompt, version, body, variables, made_by, made_at"+at+"'p', 1, 'b', '[]', ?, 0, ?, 0, 0)", gone, tenant)
	r.sql(t, "INSERT INTO saga_export (id, made_by, filter, format, with_content, state, expires_at"+at+"'x', ?, ?, 'csv', 0, 'done', 0, ?, 0, 0)", gone, filter(gone), tenant)
	r.sql(t, "INSERT INTO saga_alert_news (id, rule, what, data, actor_kind, actor_id"+at+"'n1', 'alr_1', 'changed', '{}', 'user', ?, ?, 0, 0)", gone, tenant)
	r.sql(t, "INSERT INTO saga_alert_rule (id, title, measure, filter, window_minutes, op, threshold, severity"+at+"'alr_1', 't', 'calls', ?, 5, 'above', 1, 'warning', ?, 0, 0)", filter(gone), tenant)
	r.sql(t, "INSERT INTO saga_review_queue (id, name, configs, filter"+at+"'q', 'q', '[]', ?, ?, 0, 0)", filter(gone), tenant)
	r.sql(t, "INSERT INTO saga_judge (id, name, model_name, instruction, config, filter"+at+"'j', 'j', 'm', 'i', 'c', ?, ?, 0, 0)", filter(gone), tenant)
	require.NotEmpty(t, r.holds(t, gone))
	require.NotEmpty(t, r.holds(t, word))

	// As long as Heimdall publishes the user, the message is not believed.
	record := cache.Key("heimdall", "user", gone)
	require.NoError(t, r.s.store.Set(ctx, record, "{}", time.Hour))
	r.deleted(t, gone)
	require.NoError(t, r.users.Sweep(ctx))
	require.NotEmpty(t, r.holds(t, word))
	require.NoError(t, r.s.store.Del(ctx, record))

	// The trace store is down for a day: nothing is lost, and the admin is told.
	r.down = true
	r.clock.Add(25 * time.Hour)
	require.NoError(t, r.users.Sweep(ctx))
	n, age := r.users.Waiting()
	require.EqualValues(t, 1, n)
	require.GreaterOrEqual(t, age, 25*time.Hour)
	require.Len(t, r.events.Sent("odin.saga.alert.raised"), 1)

	r.down = false
	r.clock.Add(2 * time.Hour)
	require.NoError(t, r.users.Sweep(ctx))
	require.Empty(t, r.holds(t, word))
	require.True(t, r.there(t, own), "a message in the queue may name it")
	require.Equal(t, []string{gone}, read(t, r.s.db, "SELECT user_id FROM saga_deleted_user"), "not done before the second pass")
	require.Len(t, r.events.Sent("odin.saga.share.ended"), 1)
	r.clock.Add(25 * time.Hour)
	require.NoError(t, r.users.Sweep(ctx))
	require.Empty(t, r.holds(t, gone))
	require.Empty(t, r.holds(t, word))
	require.Len(t, r.events.Sent("odin.saga.alert.cleared"), 1)

	// What is not theirs stays.
	require.NotEmpty(t, r.holds(t, stays))
	require.Equal(t, []string{"c2"}, firsts(r.s.rows(t, "SELECT span, '' FROM {saga}.span WHERE tenant != 'other' AND user = '"+stays+"' AND input = '"+kept+" in' AND session = '"+kept+"'")))
	// A server's step without a user in the user's trace is theirs.
	require.Empty(t, r.holds(t, "serverword"))
	require.Len(t, r.s.rows(t, "SELECT span, '' FROM {saga}.span WHERE span = 'srv' AND input = '' AND owner = 'k:'"), 1)
	require.Len(t, r.s.rows(t, "SELECT span, '' FROM {saga}.span WHERE span = 'n1' AND user = '"+stays+"' AND input = 'otherword' AND owner = 'k:'"), 1)
	require.Len(t, r.s.rows(t, "SELECT span, '' FROM {saga}.span WHERE tenant = 'other' AND user = '"+gone+"' AND input = 'foreignword in'"), 1)
	require.Len(t, r.s.rows(t, "SELECT trace, '' FROM {saga}.trace FINAL WHERE tenant = 'other' AND user = '"+gone+"'"), 1)
	// Facts without a person are as they were.
	require.Equal(t, [][2]string{{"14", "6"}}, r.s.rows(t, "SELECT toString(sum(credits)), toString(sum(input_token)) FROM {saga}.span FINAL WHERE trace = 'tr-gone'"))
	require.Equal(t, [][2]string{{"4", "7"}}, r.s.rows(t, "SELECT toString(spans), toString(credits) FROM {saga}.trace FINAL WHERE trace = 'tr-gone'"))
	require.Equal(t, [][2]string{{"5", "9"}}, r.s.rows(t, "SELECT toString(ms), toString(credits) FROM {saga}.experiment_row FINAL WHERE item = 'dsi_gone'"))
	require.Equal(t, []string{"s3"}, firsts(r.s.rows(t, "SELECT id, '' FROM {saga}.score FINAL WHERE comment = '"+kept+"'")))
	require.Equal(t, []string{"s1"}, firsts(r.s.rows(t, "SELECT id, '' FROM {saga}.score FINAL WHERE removed = 1")))
	require.Equal(t, []string{"dsi_stays"}, firsts(r.s.rows(t, "SELECT item, '' FROM {saga}.dataset_item FINAL")))
	require.Equal(t, []string{"1"}, read(t, r.s.db, "SELECT CAST(items AS TEXT) FROM saga_dataset"))
	require.Equal(t, []string{"v2", "v3", "v4"}, read(t, r.s.db, "SELECT id FROM saga_view ORDER BY id"))
	require.Equal(t, []string{"shr_3", "shr_4"}, read(t, r.s.db, "SELECT id FROM saga_share WHERE ended_at = 0 ORDER BY id"))
	require.Equal(t, []string{gone}, read(t, r.s.db, "SELECT maker_id FROM saga_share WHERE tenant_id = 'other'"))
	require.Equal(t, []string{stays}, read(t, r.s.db, "SELECT assignee FROM saga_review_item WHERE id = 'i2'"))
	require.False(t, r.there(t, own))
	require.True(t, r.there(t, shared))
	require.Equal(t, []string{shared}, firsts(r.s.rows(t, "SELECT DISTINCT sha, '' FROM {saga}.media")))
	require.Empty(t, read(t, r.s.db, "SELECT user_id FROM saga_deleted_user"))
}

// A record that arrives after the deletion does not bring the user back.
func TestDeletedUser_LateRecord_GoneAfter25Hours(t *testing.T) {
	r := removing(t)
	ctx := t.Context()
	gone := ids.New("usr")
	late := func(id string) {
		row := r.span("tr-late", id, time.Minute, func(s *domain.Span) { s.User, s.Input = gone, "lateword" })
		row.Owner = chq.OwnerOf(gone, "")
		r.write(t, row)
	}
	late("c1")
	r.deleted(t, gone)
	require.NoError(t, r.users.Sweep(ctx))
	require.Empty(t, r.holds(t, "lateword"))
	require.Equal(t, []string{gone}, read(t, r.s.db, "SELECT user_id FROM saga_deleted_user"))

	late("c2")
	r.clock.Add(24 * time.Hour)
	require.NoError(t, r.users.Sweep(ctx))
	require.NotEmpty(t, r.holds(t, "lateword"), "not yet due")
	r.clock.Add(time.Hour)
	require.NoError(t, r.users.Sweep(ctx))
	require.Empty(t, r.holds(t, "lateword"))
	require.Empty(t, r.holds(t, gone))
}

func TestDeletedUser_MediaSharedWithAnotherUserStays(t *testing.T) {
	r := removing(t)
	ctx := t.Context()
	gone, stays := ids.New("usr"), ids.New("usr")
	own, shared := sha64("c"), sha64("d")
	ownRef, sharedRef := r.put(t, own), r.put(t, shared)
	span := func(user, trace string, media ...string) {
		row := r.span(trace, "c1", time.Minute, func(s *domain.Span) { s.User, s.Media = user, media })
		row.Owner = chq.OwnerOf(user, "")
		r.write(t, row)
		for _, ref := range media {
			sha, typ, _ := domain.Reference(ref)
			require.NoError(t, r.spans.Files(ctx, []chq.File{{SHA: sha, Type: typ, Bytes: 7, Until: row.ContentUntil}}))
		}
	}
	span(gone, "tr-gone", ownRef, sharedRef)
	span(stays, "tr-stays", sharedRef)
	r.deleted(t, gone)
	require.NoError(t, r.users.Sweep(ctx))
	require.True(t, r.there(t, own))
	r.clock.Add(25 * time.Hour)
	require.NoError(t, r.users.Sweep(ctx))
	require.False(t, r.there(t, own))
	require.True(t, r.there(t, shared))
	require.Equal(t, []string{shared}, firsts(r.s.rows(t, "SELECT DISTINCT sha, '' FROM {saga}.media")))
}

func firsts(rows [][2]string) []string {
	out := []string{}
	for _, row := range rows {
		out = append(out, row[0])
	}
	return out
}

func TestMedia_RemovedWithNewestReference(t *testing.T) {
	r := removing(t)
	ctx := t.Context()
	ended, renewed, orphan := sha64("1"), sha64("2"), sha64("3")
	for _, sha := range []string{ended, renewed, orphan} {
		r.put(t, sha)
	}
	row := func(sha string, until time.Duration) chq.File {
		return chq.File{SHA: sha, Type: "image/png", Bytes: 7, Until: r.clock.Now().Add(until)}
	}
	require.NoError(t, r.spans.Files(ctx, []chq.File{row(ended, -2*time.Hour), row(ended, -time.Hour),
		row(renewed, -time.Hour), row(renewed, 48*time.Hour)}))
	require.NoError(t, r.users.Files.Sweep(ctx))
	require.True(t, r.there(t, ended), "the object goes in the second pass")
	require.True(t, r.there(t, renewed))
	require.True(t, r.there(t, orphan), "younger than a day")
	require.Equal(t, []string{renewed}, firsts(r.s.rows(t, "SELECT DISTINCT sha, '' FROM {saga}.media")))

	r.clock.Add(25 * time.Hour)
	require.NoError(t, r.users.Files.Sweep(ctx))
	require.False(t, r.there(t, ended))
	require.True(t, r.there(t, orphan), "marked now")
	require.True(t, r.there(t, renewed))

	r.clock.Add(25 * time.Hour)
	require.NoError(t, r.users.Files.Sweep(ctx))
	require.False(t, r.there(t, orphan))
	require.True(t, r.there(t, renewed))
	require.Zero(t, r.users.Files.Failed.Load())
}

func TestDeletedUser_ManyTraces_OneMutationForEachTable(t *testing.T) {
	r := removing(t)
	ctx, gone := t.Context(), ids.New("usr")
	rows := make([]chq.Row, 3000)
	for i := range rows {
		rows[i] = r.span("tr-many-"+strconv.Itoa(i), "c1", time.Minute, func(s *domain.Span) { s.User, s.Input = gone, "manyword" })
		rows[i].Owner = chq.OwnerOf(gone, "")
	}
	r.write(t, rows...)
	r.deleted(t, gone)
	require.NoError(t, r.users.Sweep(ctx))
	require.Empty(t, r.holds(t, "manyword"))
	require.Equal(t, [][2]string{{"call_end", "1"}, {"dataset_item", "1"}, {"score", "1"}, {"span", "1"}, {"trace", "1"}},
		r.s.rows(t, "SELECT table, toString(uniqExact(mutation_id)) FROM system.mutations WHERE position(command, 'saga:"+gone+":') > 0"+
			" GROUP BY table ORDER BY table"))
}

// More ids than one query may hold are removed in mutations one after another.
func TestMedia_20000Rows_AllRemoved(t *testing.T) {
	r := removing(t)
	ctx := t.Context()
	rows, shas := make([]chq.File, 20000), make([]string, 20000)
	for i := range rows {
		shas[i] = fmt.Sprintf("%064d", i)
		rows[i] = chq.File{SHA: shas[i], Type: "image/png", Bytes: 7, Until: time.Now().Add(time.Hour)}
	}
	require.NoError(t, r.spans.Files(ctx, rows))
	require.NoError(t, r.spans.RemoveMedia(ctx, shas))
	require.Equal(t, [][2]string{{"0", ""}}, r.s.rows(t, "SELECT toString(count()), '' FROM {saga}.media"))
}

// A server's span that arrives between the two passes is emptied by the second.
func TestDeletedUser_ServerSpanBetweenThePasses_Emptied(t *testing.T) {
	r := removing(t)
	ctx, gone, stays := t.Context(), ids.New("usr"), ids.New("usr")
	write := func(user, id, text, owner string) {
		row := r.span("tr-between", id, time.Minute, func(s *domain.Span) { s.User, s.Input = user, text })
		row.Owner = owner
		r.write(t, row)
	}
	write(gone, "c1", "firstword", chq.OwnerOf(gone, ""))
	r.deleted(t, gone)
	require.NoError(t, r.users.Sweep(ctx))
	// The writer gives a later span the owner that the trace has now.
	write("", "srv", "betweenword", "k:")
	write(stays, "n1", "otherword", "k:")
	r.clock.Add(25 * time.Hour)
	require.NoError(t, r.users.Sweep(ctx))
	require.Empty(t, r.holds(t, "betweenword"))
	require.Empty(t, r.holds(t, gone))
	require.Len(t, r.s.rows(t, "SELECT span, '' FROM {saga}.span WHERE span = 'n1' AND user = '"+stays+"' AND input = 'otherword'"), 1)
}

// A mutation that takes longer than anybody waits for an answer is sent once, over a restart too.
func TestDeletedUser_LongMutation_RestartInTheMiddle_SentOnce(t *testing.T) {
	r := removing(t)
	ctx, gone := t.Context(), ids.New("usr")
	row := r.span("tr-long", "c1", time.Minute, func(s *domain.Span) { s.User, s.Input = gone, "longword" })
	row.Owner = chq.OwnerOf(gone, "")
	r.write(t, row)
	merges := func(do string) {
		require.NoError(t, r.spans.Conn.Exec(context.WithoutCancel(ctx), chq.Statement(here, "SYSTEM "+do+" MERGES {saga}.span")))
	}
	merges("STOP")
	t.Cleanup(func() { merges("START") })
	r.deleted(t, gone)
	sent := func() [][2]string {
		return r.s.rows(t, "SELECT toString(uniqExact(mutation_id)), '' FROM system.mutations WHERE table = 'span'"+
			" AND position(command, 'saga:"+gone+":') > 0")
	}
	for range 2 {
		// The sweep is ended while it waits, as when its copy stops.
		short, stop := context.WithTimeout(ctx, 5*time.Second)
		_ = r.users.Sweep(short)
		stop()
		require.Equal(t, "1", sent()[0][0])
	}
	merges("START")
	require.NoError(t, r.users.Sweep(ctx))
	require.Empty(t, r.holds(t, "longword"))
	require.Equal(t, "1", sent()[0][0])
}

// stubborn does not remove one object.
type stubborn struct {
	retain.Objects
	sha string
}

func (s stubborn) Delete(ctx context.Context, key string) error {
	if key == "media/"+s.sha {
		return errors.New("no")
	}
	return s.Objects.Delete(ctx, key)
}

func TestMedia_OneFailureDoesNotStopTheOthers_OnceADay(t *testing.T) {
	r := removing(t)
	ctx := t.Context()
	stuck, ended := sha64("4"), sha64("5")
	var rows []chq.File
	for _, sha := range []string{stuck, ended} {
		r.put(t, sha)
		rows = append(rows, chq.File{SHA: sha, Type: "image/png", Bytes: 7, Until: r.clock.Now().Add(-time.Hour)})
	}
	require.NoError(t, r.spans.Files(ctx, rows))
	r.users.Files.Objects = func(context.Context) (retain.Objects, error) { return stubborn{r.objects, stuck}, nil }
	require.NoError(t, r.users.Files.Sweep(ctx))
	r.clock.Add(25 * time.Hour)
	require.Error(t, r.users.Files.Sweep(ctx))
	require.True(t, r.there(t, stuck))
	require.False(t, r.there(t, ended))
	require.Equal(t, []string{stuck}, read(t, r.s.db, "SELECT sha FROM saga_file_gone"), "its mark stays for the next day")
	require.EqualValues(t, 1, r.users.Files.Failed.Load())

	leases := r.users.Leases
	for i, want := range []bool{true, false, true} {
		if i == 2 {
			r.clock.Add(24 * time.Hour)
		}
		got, err := leases.Once(ctx, "media", "one", r.clock.Now(), 24*time.Hour)
		require.NoError(t, err)
		require.Equal(t, want, got, i)
		r.clock.Add(time.Minute)
	}
}
