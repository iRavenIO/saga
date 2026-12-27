package chq

import (
	"context"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Newest gives when the newest span of a trace was written. found is false when the trace has no span.
func (r *Reader) Newest(ctx context.Context, trace string) (written time.Time, found bool, err error) {
	var a args
	q := "SELECT count(), max(written_at) FROM {saga}.span FINAL WHERE " + r.spansOf(&a, trace, r.Clock.Now(), time.Time{})
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var spans uint64
		err := rows.Scan(&spans, &written)
		found = spans > 0
		return err
	})
	return written, found, err
}

// Shared gives the spans of a trace that were not written later than written, and the scores that were not given later
// than given. It is nil when no span is left. The row of the trace is not read: it counts the later spans too.
func (r *Reader) Shared(ctx context.Context, trace string, content bool, written, given time.Time) (*Tree, error) {
	tree, err := r.tree(ctx, trace, "", r.Clock.Now(), asked{content, written, given})
	if err != nil || len(tree.Spans) == 0 {
		return nil, err
	}
	return tree, nil
}

// Refers tells whether a span of a trace that was not written later than written has content that names a file.
func (r *Reader) Refers(ctx context.Context, trace, sha string, written time.Time) (yes bool, err error) {
	var a args
	now := r.Clock.Now()
	q := "SELECT count() FROM {saga}.span FINAL WHERE " + r.spansOf(&a, trace, now, written) + " AND content_until > " + a.instant(now) +
		" AND arrayExists(m -> startsWith(m, " + a.text("odin-media://"+sha+"/") + "), media)"
	err = r.each(ctx, q, a, func(rows driver.Rows) error {
		var spans uint64
		err := rows.Scan(&spans)
		yes = spans > 0
		return err
	})
	return yes, err
}
