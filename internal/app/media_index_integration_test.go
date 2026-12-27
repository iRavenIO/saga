//go:build integration

package app

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The question for the traces that show a file is answered with an index over media.
func TestShowing_UsesTheIndexOfMedia(t *testing.T) {
	s := prepare(t)
	s.migrate(t)
	// The plan of an empty table names no index.
	require.NoError(t, s.trace.Exec(context.Background(), `INSERT INTO {saga}.span (tenant, trace, span, at, media, content_until, row_until)
		VALUES ('t', 'a', 's', now64(3), ['odin-media://a/image/png'], now() + INTERVAL 1 DAY, now() + INTERVAL 1 DAY),
		('t', 'b', 's', now64(3), [], now() + INTERVAL 1 DAY, now() + INTERVAL 1 DAY)`))
	rows, err := s.trace.Query(context.Background(), `EXPLAIN indexes = 1 SELECT DISTINCT trace FROM {saga}.span
		WHERE tenant = 't' AND content_until > now() AND has(media, 'odin-media://a/image/png') LIMIT 20`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var plan []string
	for rows.Next() {
		var line string
		require.NoError(t, rows.Scan(&line))
		plan = append(plan, line)
	}
	require.NoError(t, rows.Err())
	require.Contains(t, strings.Join(plan, "\n"), "ix_media")
}
