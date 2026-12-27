package ingest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

// shelf is a store that keeps one row for each trace and span, as the table does. meet runs after a look, so that
// two copies can be made to look before either writes.
type shelf struct {
	*memory
	mu   sync.Mutex
	kept map[[2]string]chq.Row
	meet func()
	err  error
}

func (s *shelf) Insert(_ context.Context, rows []chq.Row) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range rows {
		s.kept[place(r.Span)] = r
	}
	return nil
}

func (s *shelf) PublishPlain(context.Context, string, any) error { return nil }

func (s *shelf) Owners(context.Context, string, []string) (map[string]chq.Owned, error) {
	s.mu.Lock()
	out := map[string]chq.Owned{}
	for id, r := range s.kept {
		out[id[0]] = chq.Owned{Owner: r.Owner}
	}
	s.mu.Unlock()
	if s.meet != nil {
		s.meet()
	}
	return out, s.err
}

func (s *shelf) Writers(context.Context, string, []string, []string) (map[[2]string]chq.SpanWriter, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[[2]string]chq.SpanWriter{}
	for id, r := range s.kept {
		out[id] = writerOf(r.Span)
	}
	return out, nil
}

func (s *shelf) holds() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := []string{}
	for id, r := range s.kept {
		out = append(out, id[0]+"/"+id[1]+" "+r.User+r.Key+" "+r.Source+" "+r.Name)
	}
	slices.Sort(out)
	return out
}

// asked is holds without the traces that Saga made for calls.
func (s *shelf) asked() []string {
	return slices.DeleteFunc(s.holds(), func(v string) bool { return strings.HasPrefix(v, "own_") })
}

func newShelf() *shelf { return &shelf{memory: &memory{}, kept: map[[2]string]chq.Row{}} }

// copyOf is one copy of the writer on this store.
func copyOf(t *testing.T, s *shelf) *Writer {
	w, _ := writer(t, "facts")
	w.Store, w.Live = s, s
	return w
}

// by makes a record of a user, or of a key when who begins with key_.
func by(t *testing.T, who, source, trace, span string, more obj) *queue.Delivery {
	r := obj{"trace": trace, "source": source, "kind": "tool", "user": who}
	if source == "huginn" {
		r["kind"] = "call"
	}
	if who == "" || strings.HasPrefix(who, "key_") {
		r["user"], r["key"] = "", who
	}
	for k, v := range more {
		r[k] = v
	}
	return delivery(t, span, r)
}

func write(t *testing.T, w *Writer, batch ...*queue.Delivery) {
	t.Helper()
	require.NoError(t, w.Write(t.Context(), batch))
}

// A user who knows the id of a trace does not get into it, by a program or by Huginn, and its owner goes on.
func TestOwner_AnotherUserAfterwards_IsNotInIt(t *testing.T) {
	for name, more := range map[string]obj{"now": nil, "with an earlier time": {"at": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)}} {
		for _, source := range []string{"huginn", "api"} {
			s := newShelf()
			w := copyOf(t, s)
			write(t, w, by(t, "alice", "api", "tr", "a", nil))
			write(t, w, by(t, "bob", source, "tr", "b", more))
			write(t, w, by(t, "alice", "api", "tr", "c", nil), by(t, "alice", "huginn", "tr", "d", nil), by(t, "bob", source, "tr", "e", more))
			require.Equal(t, []string{"tr/a alice api chat", "tr/c alice api chat", "tr/d alice huginn chat"}, s.asked(), "%s %s", name, source)
			require.Equal(t, "u:alice", s.kept[[2]string{"tr", "a"}].Owner)
			// What a program sent is dropped, and gets no trace of its own.
			require.Len(t, s.holds(), map[string]int{"api": 3, "huginn": 5}[source])
		}
	}
}

// The stream says who was first, also when a message comes again and is late in its batch.
func TestOwner_FirstInTheStream_NotInTheBatch(t *testing.T) {
	s := newShelf()
	bob, alice := by(t, "bob", "huginn", "tr", "b", obj{"at": time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)}), by(t, "alice", "api", "tr", "a", nil)
	bob.Sequence, alice.Sequence = 9, 4
	write(t, copyOf(t, s), bob, alice)
	require.Equal(t, []string{"tr/a alice api chat"}, s.asked())
}

// Both copies have looked and seen no trace before either writes.
func TestOwner_TwoCopiesAtTheSameMoment_OneWins(t *testing.T) {
	for range 20 {
		s, cache := newShelf(), testkit.Cache(testkit.Clock(time.Now()))
		var both, done sync.WaitGroup
		both.Add(2)
		s.meet = func() { both.Done(); both.Wait() }
		for _, who := range []string{"alice", "bob"} {
			w := copyOf(t, s)
			w.Cache = cache
			batch := []*queue.Delivery{by(t, who, "huginn", "tr", who, nil)}
			done.Go(func() { _ = w.Write(t.Context(), batch) })
		}
		done.Wait()
		require.Len(t, s.asked(), 1)
		// Whoever won goes on, and the other does not come in later.
		s.meet = nil
		won := s.kept[place(firstOf(s).Span)].User
		w := copyOf(t, s)
		w.Cache = cache
		write(t, w, by(t, "alice", "api", "tr", "more", nil), by(t, "bob", "api", "tr", "more", nil))
		require.Len(t, s.asked(), 2)
		for _, r := range s.kept {
			require.Equal(t, won == r.User, r.Trace == "tr")
		}
	}
}

func firstOf(s *shelf) chq.Row {
	for _, r := range s.kept {
		if !domain.IsOwnTrace(r.Trace) {
			return r
		}
	}
	return chq.Row{}
}

func TestOwner_TraceOfAServer(t *testing.T) {
	s := newShelf()
	w := copyOf(t, s)
	write(t, w, by(t, "key_s", "api", "tr", "root", nil))
	write(t, w, by(t, "bob", "api", "tr", "b", nil), by(t, "bob", "huginn", "tr", "c", nil), by(t, "bob", "huginn", "tr", "d", obj{"key": "key_bob"}),
		// The same key acts for a user, and another key of the installation adds to it.
		by(t, "alice", "huginn", "tr", "e", obj{"key": "key_s"}), by(t, "key_other", "api", "tr", "f", nil))
	require.Equal(t, []string{"tr/e alicekey_s huginn chat", "tr/f key_other api chat", "tr/root key_s api chat"}, s.asked())
	require.Equal(t, "k:key_s", s.kept[[2]string{"tr", "e"}].Owner)
	// A server adds to the trace of a user too, and it stays the user's.
	write(t, w, by(t, "alice", "api", "hers", "a", nil))
	write(t, w, by(t, "key_s", "api", "hers", "b", nil))
	require.Equal(t, "u:alice", s.kept[[2]string{"hers", "b"}].Owner)
}

// The first writer of a span keeps its place, whoever else may write in the trace.
func TestOwner_SpanOfAnotherWriter_IsNotReplaced(t *testing.T) {
	first := map[string]*queue.Delivery{
		"a server": by(t, "key_s", "api", "tr", "s1", nil), "huginn": by(t, "alice", "huginn", "tr", "s1", nil),
		"her own key": by(t, "alice", "api", "tr", "s1", obj{"key": "key_a"}), "her other program": by(t, "alice", "api", "tr", "s1", obj{"client": "cli_a"}),
	}
	for name, d := range first {
		for _, at := range []string{"stored", "in the same batch"} {
			s := newShelf()
			w := copyOf(t, s)
			hers := by(t, "alice", "api", "tr", "own", nil)
			instead := by(t, "alice", "api", "tr", "s1", obj{"name": "instead"})
			if at == "stored" {
				write(t, w, hers, d)
				write(t, w, instead)
			} else {
				write(t, w, hers, d, instead)
			}
			require.Len(t, s.asked(), 2, name)
			require.Equal(t, "chat", s.kept[[2]string{"tr", "s1"}].Name, "%s, %s", name, at)
			// Its own writer writes it again.
			write(t, w, d)
			require.Len(t, s.asked(), 2, name)
		}
	}
}

func TestOwner_SpanOfAnotherWriter_TwoCopiesAtTheSameMoment(t *testing.T) {
	s, cache := newShelf(), testkit.Cache(testkit.Clock(time.Now()))
	w := copyOf(t, s)
	w.Cache = cache
	write(t, w, by(t, "alice", "api", "tr", "a", nil))
	look := &looking{shelf: s}
	look.both.Add(2)
	var done sync.WaitGroup
	refused := [2]bool{}
	for i, who := range []string{"alice", "key_s"} {
		w := copyOf(t, s)
		w.Store, w.Cache = look, cache
		done.Go(func() {
			kept, _, err := w.owned(t.Context(), decoded(t, by(t, who, "api", "tr", "s1", nil)), []*queue.Delivery{{}})
			refused[i] = err == nil && len(kept) == 0
		})
	}
	done.Wait()
	require.NotEqual(t, refused[0], refused[1], "one has the place and the other does not")
}

// looking lets two copies read the writers of a span before either claims it.
type looking struct {
	*shelf
	both sync.WaitGroup
}

func (l *looking) Writers(ctx context.Context, tenant string, traces, spans []string) (map[[2]string]chq.SpanWriter, error) {
	out, err := l.shelf.Writers(ctx, tenant, traces, spans)
	l.both.Done()
	l.both.Wait()
	return out, err
}

// When it cannot be known whose a trace is, nothing is written and the batch waits. It keeps its claim.
func TestOwner_NotKnown_NothingWritten(t *testing.T) {
	s, clk := newShelf(), testkit.Clock(time.Now())
	cache := testkit.Cache(clk)
	w := copyOf(t, s)
	w.Cache = cache
	s.err = errors.New("away")
	require.Error(t, w.Write(t.Context(), []*queue.Delivery{by(t, "alice", "api", "tr", "a", nil)}))
	s.err = nil
	cache.SetDown(true)
	require.Error(t, w.Write(t.Context(), []*queue.Delivery{by(t, "alice", "huginn", "tr", "a", nil)}))
	require.Empty(t, s.asked())
	cache.SetDown(false)
	stopped := make(chan struct{})
	close(stopped)
	w.Capture = func() Capture { return Capture{Base: "content", MaxKB: 1} }
	w.Stopping = stopped
	for range 2 {
		require.Error(t, w.Write(t.Context(), []*queue.Delivery{by(t, "alice", "api", "tr", "a", nil)}))
		clk.Add(claimFor - time.Minute)
	}
	w.Stopping = nil
	write(t, w, by(t, "bob", "api", "tr", "b", nil))
	require.Empty(t, s.asked())
	write(t, w, by(t, "alice", "api", "tr", "a", nil))
	require.Len(t, s.asked(), 1)
}

// A span that is refused leaves no claim: whoever comes next has the trace, or the place in it.
func TestOwner_RefusedSpan_ClaimsNothing(t *testing.T) {
	bad := obj{"media": []string{"odin-media://" + strings.Repeat("ab", 32) + "/text/html"}}
	for _, together := range []bool{false, true} {
		s := newShelf()
		w := copyOf(t, s)
		w.Capture = func() Capture { return Capture{Base: "content", MaxKB: 16} }
		refused, next := by(t, "bob", "huginn", "tr", "cal_b", bad), by(t, "alice", "huginn", "tr", "cal_a", nil)
		if together {
			write(t, w, refused, next)
		} else {
			write(t, w, refused)
			require.Empty(t, s.holds())
			write(t, w, next)
		}
		require.Equal(t, []string{"tr/cal_a alice huginn chat"}, s.holds())
		require.Equal(t, "u:alice", s.kept[[2]string{"tr", "cal_a"}].Owner)
	}
	// The part of one key in the trace is full, so the place of its span stays free.
	s := newShelf()
	w := copyOf(t, s)
	write(t, w, by(t, "alice", "api", "tr", "a", nil))
	w.Store = &filled{shelf: s, by: [3]string{"tr", "", "key_s"}, yes: true}
	write(t, w, by(t, "key_s", "api", "tr", "b", nil))
	write(t, w, by(t, "alice", "api", "tr", "b", nil))
	require.Equal(t, []string{"tr/a alice api chat", "tr/b alice api chat"}, s.holds())
}

// While the file of the first is looked for, another writes to the trace. The first has it already, whether or not its
// file is there, and keeps its record: nobody has two owners in a trace.
func TestOwner_AnotherWhileAFileIsLookedFor(t *testing.T) {
	for _, there := range []bool{true, false} {
		s, cache := newShelf(), testkit.Cache(testkit.Clock(time.Now()))
		w, other := copyOf(t, s), copyOf(t, s)
		w.Cache, other.Cache = cache, cache
		w.Capture = func() Capture { return Capture{Base: "content", MaxKB: 16} }
		once := sync.Once{}
		w.Media = &meanwhile{there: there, do: func() {
			once.Do(func() { write(t, other, by(t, "alice", "huginn", "tr", "cal_a", nil)) })
		}}
		write(t, w, by(t, "bob", "huginn", "tr", "cal_b", obj{"media": []string{"odin-media://" + strings.Repeat("ab", 32) + "/image/png"}}))
		require.Equal(t, "u:bob", s.kept[[2]string{"tr", "cal_b"}].Owner)
		require.NotContains(t, s.holds(), "tr/cal_a alice huginn chat")
	}
}

type meanwhile struct {
	there bool
	do    func()
}

func (m *meanwhile) Size(context.Context, string) (int64, bool, error) {
	m.do()
	return 7, m.there, nil
}
func (m *meanwhile) Head(context.Context, string) ([]byte, error) { return nil, nil }

func decoded(t *testing.T, d *queue.Delivery) []*domain.Span {
	t.Helper()
	s, err := domain.Decode(d.Data)
	require.NoError(t, err)
	return []*domain.Span{s}
}
