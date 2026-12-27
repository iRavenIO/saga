package domain

import (
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func parse(t *testing.T, query string) (Filter, string) {
	t.Helper()
	q, err := url.ParseQuery(query)
	require.NoError(t, err)
	return ParseFilter(q)
}

func TestParseFilter_ReadsEveryName(t *testing.T) {
	f, field := parse(t, "from=2026-01-01T00:00:00Z&to=2026-01-02T00:00:00Z&user=u&session=s&name=a&name=b&model=m"+
		"&provider=p&status=ok&kind=call&tag.env=prod&min_credits=1&max_credits=2&min_ms=3&max_ms=4"+
		"&score.a.b.below=0.5&q=word")
	require.Empty(t, field)
	require.Equal(t, []string{"a", "b"}, f.Name)
	require.Equal(t, map[string]string{"env": "prod"}, f.Tags)
	require.Equal(t, &ScoreFilter{Name: "a.b", Op: "below", Value: 0.5}, f.Score)
	require.EqualValues(t, []uint64{1, 2, 3, 4}, []uint64{*f.MinCredits, *f.MaxCredits, *f.MinMs, *f.MaxMs})
}

func TestParseFilter_RefusesWithoutRepeatingTheCaller(t *testing.T) {
	long := strings.Repeat("x", 300)
	for query, field := range map[string]string{
		"tenant=other": "query", "order=user": "query", "tag.Hush=1": "tags", "user=a&user=b": "user", "from=yesterday": "from",
		"from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z": "from", "status=hush": "status", "min_ms=-1": "min_ms",
		"score.q.equals=1": "score", "score.q.below=NaN": "score", "score.q.below=1&score.r.above=1": "score",
		"name=" + long: "name", "user=" + long: "user",
	} {
		_, got := parse(t, query)
		require.Equal(t, field, got, query)
	}
}
