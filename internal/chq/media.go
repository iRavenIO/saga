package chq

import (
	"context"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Stored is a media file as the table saga.media describes it.
type Stored struct {
	Type  string
	Bytes uint64
}

// Media tells what is stored under a hash. A file whose time has passed is not there, whether the store has
// removed its row or not. The table has no column for the tenant: an installation has one.
func (r *Reader) Media(ctx context.Context, sha string) (file Stored, found bool, err error) {
	var a args
	query := "SELECT argMax(type, until), argMax(bytes, until), max(until) FROM {saga}.media WHERE sha = " +
		a.text(sha) + " GROUP BY sha"
	err = r.each(ctx, query, a, func(rows driver.Rows) error {
		var until time.Time
		if err := rows.Scan(&file.Type, &file.Bytes, &until); err != nil {
			return err
		}
		found = until.After(r.Clock.Now())
		return nil
	})
	if err != nil || !found {
		return Stored{}, false, err
	}
	return file, true, nil
}
