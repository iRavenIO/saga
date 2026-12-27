package chq

import (
	"context"
	"errors"
	"slices"
	"time"
)

// NewScore is a score to write. Text is set for a category only.
type NewScore struct {
	ID, Trace, Span, Config, Name string
	Number                        float64
	Text, Source, Author, Comment string
	// App is the application that wrote the score for its user, and Judge the judge that gave it.
	App, Judge string
	At         time.Time
	// CommentUntil is when the comment ends, and CommentMost the latest end that EndComments may give it.
	CommentUntil, CommentMost time.Time
	// Removed says that the row is no score. Every reader skips it.
	Removed bool
}

// scoreInto are the columns of a score that this version writes, as spanInto is for spans.
var scoreInto = []string{"tenant", "id", "trace", "span", "config", "name", "value_number", "value_text", "source", "author", "judge", "comment",
	"at", "removed", "comment_until", "comment_most", "app"}

// values gives a value for each name of scoreInto.
func (v NewScore) values(tenant string) []any {
	removed := uint8(0)
	if v.Removed {
		removed = 1
	}
	return []any{tenant, v.ID, v.Trace, v.Span, v.Config, v.Name, v.Number, v.Text, v.Source, v.Author, v.Judge, v.Comment,
		v.At, removed, v.CommentUntil, v.CommentMost, v.App}
}

// Scores writes scores in one insert, which the store takes whole or not at all. One with the id of an earlier
// score replaces it.
func (s Spans) Scores(ctx context.Context, tenant string, list []NewScore) error {
	rows := make([][]any, len(list))
	for i, v := range list {
		rows[i] = v.values(tenant)
	}
	return s.Conn.InsertInto(ctx, s.table("score"), scoreInto, rows)
}

// wrongEnds are the comments that do not end with the content of their trace, or at their own latest end when that
// is earlier. FINAL reads the rows that a merge will leave: of a span that was sent again only the row written last
// counts, also while the store still has both.
const wrongEnds = ` FROM (SELECT * FROM {saga}.score FINAL WHERE tenant = ? AND trace IN (?)) AS s
INNER JOIN (SELECT trace, max(content_until) AS ends FROM {saga}.span FINAL WHERE tenant = ? AND trace IN (?) GROUP BY trace) AS e
ON s.trace = e.trace WHERE s.comment != '' AND s.comment_until != least(s.comment_most, e.ends)`

// endComments writes these scores again with the right end. Of two rows with the same at, the store keeps the one
// that was written last.
const endComments = `INSERT INTO {saga}.score (tenant, id, trace, span, config, name, value_number, value_text, source,
	author, judge, comment, at, removed, comment_until, comment_most, app)
SELECT s.tenant, s.id, s.trace, s.span, s.config, s.name, s.value_number, s.value_text, s.source,
	s.author, s.judge, s.comment, s.at, s.removed, least(s.comment_most, e.ends), s.comment_most, s.app` + wrongEnds

// looks bounds how often EndComments looks at the same traces. Each look after the first means that another copy
// wrote between the look before it and the write.
const looks = 20

// EndComments gives the comments on these traces the end of the content of their trace, which can be earlier or later
// than the one they have. For a trace without a span it changes nothing. Who writes spans asks for it after the
// insert, and so does who writes a comment: whichever comes second sees the other.
//
// Two copies can change one trace at once, and the one that looked first can write last. So each looks again after
// it wrote, until nothing is wrong.
func (s Spans) EndComments(ctx context.Context, tenant string, traces []string) error {
	for part := range slices.Chunk(traces, chunk) {
		for look := 0; ; look++ {
			wrong, err := s.pairs(ctx, "SELECT s.trace, s.id"+wrongEnds+" LIMIT 1", tenant, part, tenant, part)
			if err != nil {
				return err
			}
			if len(wrong) == 0 {
				break
			}
			if look == looks {
				return errors.New("chq: the ends of comments do not settle")
			}
			if err := s.exec(ctx, endComments, tenant, part, tenant, part); err != nil {
				return err
			}
		}
	}
	return nil
}

// removeScore writes a score again as one that is gone, without its comment. The row is later than the one it replaces,
// whatever the clocks of the copies say.
const removeScore = `INSERT INTO {saga}.score (tenant, id, trace, span, config, name, value_number, value_text, source,
	author, judge, comment, at, removed, comment_until, comment_most, app)
SELECT tenant, id, trace, span, config, name, value_number, value_text, source, author, judge, '',
	greatest(fromUnixTimestamp64Milli(?), addMilliseconds(at, 1)), 1, comment_until, comment_most, app
FROM {saga}.score FINAL WHERE tenant = ? AND trace = ? AND id = ? AND removed = 0`

// RemoveScore takes a score of a trace away, and is false when there is no such score on that trace.
func (s Spans) RemoveScore(ctx context.Context, tenant, trace, id string, now time.Time) (bool, error) {
	there, err := s.pairs(ctx, "SELECT trace, id FROM {saga}.score FINAL WHERE tenant = ? AND trace = ? AND id = ? AND removed = 0", tenant, trace, id)
	if err != nil || len(there) == 0 {
		return false, err
	}
	return true, s.exec(ctx, removeScore, now.UnixMilli(), tenant, trace, id)
}
