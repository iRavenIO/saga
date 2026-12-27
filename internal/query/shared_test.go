package query

import (
	"reflect"
	"strings"
	"testing"

	"github.com/iRavenIO/saga/internal/chq"
	"github.com/stretchr/testify/require"
)

func TestGate_BoundsOneNameAndAll(t *testing.T) {
	var g gate
	enter := func(who string, want bool) func() {
		t.Helper()
		leave, ok := g.enter(who, 2, 3)
		require.Equal(t, want, ok, who)
		return leave
	}
	a := enter("a", true)
	enter("a", true)
	enter("a", false)
	b := enter("b", true)
	enter("c", false)
	a()
	enter("a", true)
	b()
	enter("a", false)
	enter("b", true)
}

// jsonNames gives the JSON names of the fields of a struct, those of embedded ones included.
func jsonNames(t reflect.Type) []string {
	var out []string
	for f := range t.Fields() {
		if f.Anonymous {
			of := f.Type
			if of.Kind() == reflect.Pointer {
				of = of.Elem()
			}
			out = append(out, jsonNames(of)...)
			continue
		}
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		out = append(out, name)
	}
	return out
}

// What a link shows is a list of its own. A field that a span or a score gets later is in none of the two lists here,
// so this fails until somebody decides whether everybody may see it.
func TestShared_EveryFieldIsShownOrLeftOut(t *testing.T) {
	for _, c := range []struct {
		full, shown any
		leftOut     []string
	}{
		{chq.Span{}, sharedSpan{}, []string{"tenant", "trace", "session", "user", "groups", "key", "client", "caller",
			"written_at", "content_until", "row_until"}},
		{chq.Score{}, sharedScore{}, []string{"id", "trace", "config", "author", "app", "judge"}},
	} {
		require.ElementsMatch(t, jsonNames(reflect.TypeOf(c.full)), append(jsonNames(reflect.TypeOf(c.shown)), c.leftOut...))
	}
}
