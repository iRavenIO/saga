package ingest

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/stretchr/testify/require"
)

// elsewhere gives the rows of this user that are not in the trace.
func elsewhere(s *shelf, user, trace string) (out []chq.Row) {
	for _, r := range s.kept {
		if r.User == user && r.Trace != trace {
			out = append(out, r)
		}
	}
	return out
}

// A call that Huginn served is on record whatever trace its caller named.
func TestMoved_CallInTheTraceOfAnother_IsInOneOfItsOwn(t *testing.T) {
	for _, level := range []string{"content", "facts"} {
		s := newShelf()
		w := copyOf(t, s)
		w.Capture = func() Capture { return Capture{Base: level, MaxKB: 16} }
		write(t, w, by(t, "alice", "huginn", "tr", "cal_a", nil))
		call := by(t, "bob", "huginn", "tr", "cal_b", obj{"credits": 7, "parent": "cal_a", "at": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)})
		// The same message again, by itself and twice in a batch.
		write(t, w, call)
		write(t, w, call, call)
		write(t, w, by(t, "alice", "api", "tr", "more", nil))
		require.Len(t, s.holds(), 3)
		for _, r := range s.kept {
			require.Equal(t, r.User == "alice", r.Trace == "tr")
		}
		bobs := elsewhere(s, "bob", "tr")
		require.Len(t, bobs, 1)
		r := bobs[0]
		require.Equal(t, "u:bob", r.Owner)
		require.EqualValues(t, 7, r.Credits)
		require.Equal(t, level == "content", r.Input == "from [email]")
		require.Contains(t, []string(r.Cut), "trace:not_yours")
		// Nothing of it says whose the asked trace is, or which.
		b, err := json.Marshal(r)
		require.NoError(t, err)
		require.NotContains(t, string(b), "alice")
		require.NotContains(t, string(b), "cal_a")
		require.NotContains(t, string(b), `"tr"`)
		require.EqualValues(t, 3, w.Refused.Load(), "each time it came")
	}
}

// Nobody can take the trace such a call goes to, before it or afterwards.
func TestMoved_ItsTraceCannotBeTaken(t *testing.T) {
	s := newShelf()
	w := copyOf(t, s)
	write(t, w, by(t, "alice", "huginn", "tr", "cal_a", nil))
	write(t, w, by(t, "bob", "huginn", "tr", "cal_b", nil))
	bobs := elsewhere(s, "bob", "tr")
	require.Len(t, bobs, 1)
	to := bobs[0].Trace

	s = newShelf()
	w = copyOf(t, s)
	write(t, w, by(t, "alice", "huginn", "tr", "cal_a", nil))
	write(t, w, by(t, "eve", "huginn", to, "cal_e", nil), by(t, "eve", "api", to, "x", nil), by(t, "key_s", "api", to, "y", nil))
	write(t, w, by(t, "bob", "huginn", "tr", "cal_b", nil))
	n := 0
	for at, r := range s.kept {
		if at[0] == to {
			require.Equal(t, "u:bob", r.Owner)
			n++
		}
	}
	require.Equal(t, 1, n)
	require.Len(t, elsewhere(s, "eve", to), 1, "her call is on record too")
}

// A caller cannot fill a trace with spans of a program and then make calls in it that are not written.
func TestMoved_CallInAFullTrace(t *testing.T) {
	s := newShelf()
	w := copyOf(t, s)
	full := &filled{shelf: s, by: [3]string{"tr", "bob", ""}}
	w.Store = full
	write(t, w, by(t, "bob", "api", "tr", "a", nil))
	full.yes = true
	call := by(t, "bob", "huginn", "tr", "cal_b", nil)
	write(t, w, call, by(t, "bob", "api", "tr", "b", nil))
	write(t, w, call)
	bobs := elsewhere(s, "bob", "tr")
	require.Len(t, bobs, 1)
	require.Contains(t, []string(bobs[0].Cut), "trace:full")
	require.Len(t, s.holds(), 2)
}

// Bob gets the same answer for a trace of another as for a new one, and the route asks no store about it, so it
// can take no other time either. What Huginn answers comes before the writer has the record.
func TestMoved_TheSenderLearnsNothing(t *testing.T) {
	s := serve(t, "content")
	s.store.owners = map[string]chq.Owned{"tr": of(userA, "")}
	s.store.steps = nil
	answers := map[string]bool{}
	for _, trace := range []string{"tr", "free"} {
		status, body := s.post(s.user(userB), spansPath, obj{"spans": []obj{s.span("a", obj{"trace": trace})}})
		require.Equal(t, 202, status)
		answers[body] = true
	}
	require.Len(t, answers, 1)
	require.Empty(t, s.store.steps)
	require.Len(t, s.published(), 2)
}

func TestMoved_TwoCopies_OneRow(t *testing.T) {
	s, cache := newShelf(), testkit.Cache(testkit.Clock(time.Now()))
	for range 2 {
		w := copyOf(t, s)
		w.Cache = cache
		write(t, w, by(t, "alice", "huginn", "tr", "cal_a", nil))
		write(t, w, by(t, "bob", "huginn", "tr", "cal_b", nil))
	}
	require.Len(t, s.holds(), 2)
	require.True(t, strings.HasPrefix(s.holds()[0], "own_"))
}

// filled is a store in which one caller has all the spans it may have in a trace.
type filled struct {
	*shelf
	by  [3]string
	yes bool
}

func (f *filled) Full(context.Context, string, []string, int) ([][3]string, error) {
	if !f.yes {
		return nil, nil
	}
	return [][3]string{f.by}, nil
}
