package chq

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/iRavenIO/odin/pkg/ids"
)

// The statements that remove what the trace store keeps of a user, and files whose time is over. Each is bound to the tenant and to the one user or to named files, and is safe to run twice. A mutation
// does not run through a view, so each table has its own.

var errNoUser = errors.New("chq: nothing is removed without a tenant and a user's id")

// theirs selects the spans of a user: those that name them, and those without a user in a trace that is theirs, which a
// server of their conversation wrote. Spans that name another user are that user's. Its values are those of whose.
const theirs = "tenant = ? AND (user = ? OR user = '' AND owner = ?)"

func whose(tenant, user string) []any { return []any{tenant, user, OwnerOf(user, "")} }

func (s Spans) texts(ctx context.Context, query string, args ...any) ([]string, error) {
	rows, err := s.query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

// TracesOf gives, in order and after one, at most limit traces that have a span of the user or are the user's.
func (s Spans) TracesOf(ctx context.Context, tenant, user, after string, limit int) ([]string, error) {
	if tenant == "" || !ids.Valid(user, "usr") {
		return nil, errNoUser
	}
	return s.texts(ctx, "SELECT DISTINCT trace FROM {saga}.span WHERE tenant = ? AND (user = ? OR owner = ?) AND trace > ? ORDER BY trace LIMIT ?",
		tenant, user, OwnerOf(user, ""), after, limit)
}

// ItemsOf gives the dataset items that were made from spans of the user in these traces, or from a whole trace of theirs.
func (s Spans) ItemsOf(ctx context.Context, tenant, user string, traces []string) ([]string, error) {
	if tenant == "" || !ids.Valid(user, "usr") {
		return nil, errNoUser
	}
	args := []any{tenant, traces, tenant, OwnerOf(user, "")}
	args = append(append(args, whose(tenant, user)...), traces)
	return s.texts(ctx, "SELECT DISTINCT item FROM {saga}.dataset_item WHERE tenant = ? AND from_trace IN (?)"+
		" AND (from_span = '' AND from_trace IN (SELECT trace FROM {saga}.span WHERE tenant = ? AND owner = ?)"+
		" OR (from_trace, from_span) IN (SELECT trace, span FROM {saga}.span WHERE "+theirs+" AND trace IN (?)))", args...)
}

// CallsOf gives the traces of the calls that experiments made with these items. They hold the content of the items.
func (s Spans) CallsOf(ctx context.Context, tenant string, items []string) ([]string, error) {
	var out []string
	for part := range slices.Chunk(items, chunk) {
		got, err := s.texts(ctx, "SELECT DISTINCT trace FROM {saga}.experiment_row WHERE tenant = ? AND item IN (?) AND trace != ''", tenant, part)
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

// FilesOf gives the references of files in the user's spans of these traces, and in the spans of these experiment calls.
func (s Spans) FilesOf(ctx context.Context, tenant, user string, traces, calls []string) ([]string, error) {
	if tenant == "" || !ids.Valid(user, "usr") {
		return nil, errNoUser
	}
	var out []string
	if len(traces) > 0 {
		got, err := s.texts(ctx, "SELECT DISTINCT arrayJoin(media) FROM {saga}.span WHERE "+theirs+" AND trace IN (?)",
			append(whose(tenant, user), traces)...)
		if err != nil {
			return nil, err
		}
		out = got
	}
	for part := range slices.Chunk(calls, chunk) {
		got, err := s.texts(ctx, "SELECT DISTINCT arrayJoin(media) FROM {saga}.span WHERE tenant = ? AND trace IN (?) AND tags['saga'] = 'experiment'", tenant, part)
		if err != nil {
			return nil, err
		}
		out = append(out, got...)
	}
	return out, nil
}

// Newest gives the latest time of writing of the user's spans, in milliseconds.
func (s Spans) Newest(ctx context.Context, tenant, user string) (int64, error) {
	if tenant == "" || !ids.Valid(user, "usr") {
		return 0, errNoUser
	}
	rows, err := s.query(ctx, "SELECT toUnixTimestamp64Milli(max(written_at)) FROM {saga}.span WHERE "+theirs, whose(tenant, user)...)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	var at int64
	for rows.Next() {
		if err := rows.Scan(&at); err != nil {
			return 0, err
		}
	}
	return at, rows.Err()
}

// Theirs is what a removal has written down of a user, beside the user's id.
type Theirs struct {
	// Items are the dataset items that were made from the user's spans, Calls the experiment calls with them.
	Items, Calls []string
	// Until bounds the spans that are emptied: what was written later is looked at in the next round, so that its
	// files and items are written down first.
	Until int64
	// Sent are the marks of the mutations that a try before this one wrote down in this round.
	Sent []string
}

// Empty takes the content, the free text and the user out of everything that holds it, in one mutation for each table.
// note writes down the mark of each. The spans come last: the others are found through them. Cost, tokens, times, status and key
// stay. What Huginn names is a fact; what a program names is its own text.
func (s Spans) Empty(ctx context.Context, tenant, user string, t Theirs, note func(mark string, done bool) error) error {
	if tenant == "" || !ids.Valid(user, "usr") {
		return errNoUser
	}
	of := "SELECT trace, span FROM {saga}.span WHERE " + theirs + " AND toUnixTimestamp64Milli(written_at) <= ?"
	ofArgs := append(whose(tenant, user), t.Until)
	with := func(first []any, more ...any) []any { return append(slices.Clone(first), more...) }

	score := []command{
		{"UPDATE comment = ''", "tenant = ? AND ((trace, span) IN (" + of + ") OR span = '' AND trace IN" +
			" (SELECT trace FROM {saga}.span WHERE tenant = ? AND (user = ? OR owner = ?)))",
			with(append([]any{tenant}, ofArgs...), tenant, user, OwnerOf(user, ""))},
		// Scores of the source user are removed, and no score keeps the user as its author.
		{"UPDATE removed = if(source = 'user', 1, removed), author = '', comment = ''", "tenant = ? AND author = ?", []any{tenant, user}},
	}
	var rows, items, spans []command
	for part := range slices.Chunk(t.Calls, chunk) {
		score = append(score, command{"UPDATE comment = ''", "tenant = ? AND trace IN (?)", []any{tenant, part}})
		spans = append(spans, command{"UPDATE input = '', output = '', media = [], meta = map()",
			"tenant = ? AND trace IN (?) AND tags['saga'] = 'experiment'", []any{tenant, part}})
	}
	for part := range slices.Chunk(t.Items, chunk) {
		rows = append(rows, command{"UPDATE output = ''", "tenant = ? AND item IN (?)", []any{tenant, part}})
		items = append(items, command{"DELETE", "tenant = ? AND item IN (?)", []any{tenant, part}})
	}
	// Also an item that was made since the items were written down.
	items = append(items, command{"DELETE", "tenant = ? AND ((from_trace, from_span) IN (" + of + ") OR from_span = '' AND from_trace IN" +
		" (SELECT trace FROM {saga}.span WHERE tenant = ? AND owner = ?))",
		with(append([]any{tenant}, ofArgs...), tenant, OwnerOf(user, ""))})

	set := []string{"input = ''", "output = ''", "media = []", "user = ''", "session = ''", "groups = []", "tags = map()", "meta = map()"}
	for _, column := range []string{"name", "code", "model_name", "route", "door", "rule", "policy", "prompt_name", "tries",
		"guards", "ceiling_kind", "ceiling_window"} {
		set = append(set, column+" = if(source = 'huginn', "+column+", '')")
	}
	spans = append(spans,
		command{"UPDATE " + strings.Join(set, ", "), theirs + " AND toUnixTimestamp64Milli(written_at) <= ?", ofArgs},
		// The user leaves the owner of every span, those of others in the user's traces too.
		command{"UPDATE owner = 'k:'", "tenant = ? AND owner = ? AND toUnixTimestamp64Milli(written_at) <= ?",
			[]any{tenant, OwnerOf(user, ""), t.Until}})

	for _, m := range []struct {
		table    string
		commands []command
	}{
		{"score", score},
		{"call_end", []command{{"UPDATE tags = map()", "tenant = ? AND (trace, span) IN (" + of + ")", append([]any{tenant}, ofArgs...)}}},
		{"experiment_row", rows},
		{"dataset_item", items},
		{"span", spans},
	} {
		if err := s.mutate(ctx, m.table, user, m.commands, t.Sent, note); err != nil {
			return err
		}
	}
	return nil
}

// madeAgain is traceRows one millisecond later, so that the new row wins over the one it replaces.
var madeAgain = strings.Replace(traceRows, "addMilliseconds(max(written_at), count())", "addMilliseconds(max(written_at), count() + 1)", 1)

// Remake writes the rows of these traces again from their spans. The older rows go with EmptyTraces, so that no trace
// is ever without a row.
func (s Spans) Remake(ctx context.Context, tenant string, traces []string) error {
	for part := range slices.Chunk(traces, chunk) {
		if err := s.exec(ctx, madeAgain, tenant, part); err != nil {
			return err
		}
	}
	return nil
}

// EmptyTraces removes, of these traces of the user, the rows that a newer one replaces, and empties those that still
// name the user.
func (s Spans) EmptyTraces(ctx context.Context, tenant, user string, traces []string) error {
	if tenant == "" || !ids.Valid(user, "usr") {
		return errNoUser
	}
	var commands []command
	for part := range slices.Chunk(traces, chunk) {
		commands = append(commands, command{"DELETE", "tenant = ? AND (trace, written_at) IN (SELECT trace," +
			" arrayJoin(arrayPopBack(arraySort(groupUniqArray(written_at))))" +
			" FROM {saga}.trace WHERE tenant = ? AND trace IN (?) GROUP BY trace HAVING uniqExact(written_at) > 1)", []any{tenant, tenant, part}})
	}
	commands = append(commands, command{"UPDATE user = '', session = '', root_name = '', names = [], tags = map()",
		"tenant = ? AND user = ?", []any{tenant, user}})
	return s.mutate(ctx, "trace", user, commands, nil, nil)
}

// OwnedOf gives those of these traces that are the user's.
func (s Spans) OwnedOf(ctx context.Context, tenant, user string, traces []string) ([]string, error) {
	if tenant == "" || !ids.Valid(user, "usr") {
		return nil, errNoUser
	}
	return s.texts(ctx, "SELECT DISTINCT trace FROM {saga}.span WHERE tenant = ? AND owner = ? AND trace IN (?)",
		tenant, OwnerOf(user, ""), traces)
}

// Reclaim gives back to the user the spans without a user that hold content in these traces, which were the user's.
// Such a span can arrive after the user left the owner, and takes the owner the trace has then. So it is found and
// emptied as the others are. A span that names another user is not touched.
func (s Spans) Reclaim(ctx context.Context, tenant, user string, traces []string) error {
	if tenant == "" || !ids.Valid(user, "usr") {
		return errNoUser
	}
	var commands []command
	for part := range slices.Chunk(traces, chunk) {
		got, err := s.texts(ctx, "SELECT DISTINCT trace FROM {saga}.span WHERE tenant = ? AND user = '' AND owner = 'k:' AND trace IN (?)"+
			" AND (input != '' OR output != '' OR notEmpty(media) OR notEmpty(tags) OR notEmpty(meta) OR session != '' OR notEmpty(groups)"+
			" OR source != 'huginn' AND name != '')", tenant, part)
		if err != nil {
			return err
		}
		if len(got) > 0 {
			commands = append(commands, command{"UPDATE owner = ?", "tenant = ? AND user = '' AND owner = 'k:' AND trace IN (?)",
				[]any{OwnerOf(user, ""), tenant, got}})
		}
	}
	return s.mutate(ctx, "span", user, commands, nil, nil)
}

// ItemCount is how many items a dataset has now.
func (s Spans) ItemCount(ctx context.Context, tenant, dataset string) (uint64, error) {
	rows, err := s.query(ctx, "SELECT count() FROM {saga}.dataset_item FINAL WHERE tenant = ? AND dataset = ? AND removed_at IS NULL", tenant, dataset)
	if err != nil {
		return 0, err
	}
	defer func() { _ = rows.Close() }()
	var n uint64
	for rows.Next() {
		if err := rows.Scan(&n); err != nil {
			return 0, err
		}
	}
	return n, rows.Err()
}

// EndedFiles gives, in the order of the hashes and after one, the files whose newest end is past.
func (s Spans) EndedFiles(ctx context.Context, now time.Time, after string, limit int) ([]string, error) {
	return s.texts(ctx, "SELECT sha FROM {saga}.media WHERE sha > ? GROUP BY sha HAVING max(until) < fromUnixTimestamp(?) ORDER BY sha LIMIT ?",
		after, now.Unix(), limit)
}

// NamedFiles gives those of these hashes that have a row, and of them those whose end is not past at now.
func (s Spans) NamedFiles(ctx context.Context, shas []string, now time.Time) (named, live []string, err error) {
	rows, err := s.query(ctx, "SELECT sha, max(until) >= fromUnixTimestamp(?) FROM {saga}.media WHERE sha IN (?) GROUP BY sha", now.Unix(), shas)
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var sha string
		var lives uint8
		if err := rows.Scan(&sha, &lives); err != nil {
			return nil, nil, err
		}
		named = append(named, sha)
		if lives != 0 {
			live = append(live, sha)
		}
	}
	return named, live, rows.Err()
}

// Referred gives those of these hashes that a span whose content is not over at now, or a dataset item, still names.
// The table of files has no column for who, so the spans say it. Every tenant of this database counts: more is only
// kept.
func (s Spans) Referred(ctx context.Context, shas []string, now time.Time) ([]string, error) {
	if len(shas) == 0 {
		return nil, nil
	}
	return s.texts(ctx, "SELECT DISTINCT h FROM (SELECT extract(arrayJoin(media), '[0-9a-f]{64}') AS h FROM {saga}.span"+
		" WHERE content_until >= fromUnixTimestamp(?) UNION ALL SELECT arrayJoin(extractAll(concat(input, ' ', expected),"+
		" '[0-9a-f]{64}')) AS h FROM {saga}.dataset_item) WHERE h IN (?)", now.Unix(), shas)
}

// RemoveMedia removes the rows of these files, in one mutation.
func (s Spans) RemoveMedia(ctx context.Context, shas []string) error {
	if slices.Contains(shas, "") {
		return errors.New("chq: no file is named")
	}
	var commands []command
	for part := range slices.Chunk(shas, chunk) {
		commands = append(commands, command{"DELETE", "sha IN (?)", []any{part}})
	}
	return s.mutate(ctx, "media", "media", commands, nil, nil)
}
