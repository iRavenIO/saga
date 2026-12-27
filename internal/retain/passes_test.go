package retain

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/blob"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	someone = "usr_01hzzzzzzzzzzzzzzzzzzzzzzz"
	picture = "0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f0f"
)

// trace is a trace store that holds only what these tests ask about.
type trace struct {
	// theirs are the traces with a span that names the user, items and files what their spans give.
	theirs, items, files []string
	// rows are the files that have a row, named those that a span or an item still refers to.
	rows, named []string
	// did is every change, in order, and emptied what each Empty was given.
	did       []string
	emptied   []chq.Theirs
	failing   error
	reclaimed int
}

func (f *trace) TracesOf(_ context.Context, _, _, after string, limit int) ([]string, error) {
	i, _ := slices.BinarySearch(f.theirs, after+"\x00")
	return f.theirs[i:min(i+limit, len(f.theirs))], nil
}
func (f *trace) ItemsOf(context.Context, string, string, []string) ([]string, error) {
	return f.items, nil
}
func (f *trace) CallsOf(context.Context, string, []string) ([]string, error) { return nil, nil }
func (f *trace) FilesOf(_ context.Context, _, _ string, traces, _ []string) ([]string, error) {
	if len(traces) == 0 {
		return nil, nil
	}
	var out []string
	for _, sha := range f.files {
		out = append(out, "odin-media://"+sha+"/image/png")
	}
	return out, nil
}

// Newest is what is left of the user's spans: nothing once they were emptied.
func (f *trace) Newest(context.Context, string, string) (int64, error) {
	return int64(len(f.theirs)), nil
}
func (f *trace) Empty(_ context.Context, _, _ string, t chq.Theirs, note func(string, bool) error) error {
	f.did, f.emptied = append(f.did, "empty"), append(f.emptied, t)
	if err := note("m", false); err != nil {
		return err
	}
	if f.failing != nil {
		return f.failing
	}
	f.theirs, f.items, f.files = nil, nil, nil
	return note("m", true)
}
func (f *trace) Remake(context.Context, string, []string) error {
	f.did = append(f.did, "remake")
	return nil
}
func (f *trace) OwnedOf(_ context.Context, _, _ string, traces []string) ([]string, error) {
	return traces, nil
}
func (f *trace) Reclaim(_ context.Context, _, _ string, traces []string) error {
	f.reclaimed = len(traces)
	return nil
}
func (f *trace) EmptyTraces(context.Context, string, string, []string) error {
	f.did = append(f.did, "old rows")
	return nil
}
func (f *trace) ItemCount(context.Context, string, string) (uint64, error) { return 0, nil }
func (f *trace) EndedFiles(context.Context, time.Time, string, int) ([]string, error) {
	return nil, nil
}
func among(list, of []string) []string {
	var out []string
	for _, v := range list {
		if slices.Contains(of, v) {
			out = append(out, v)
		}
	}
	return out
}
func (f *trace) NamedFiles(_ context.Context, shas []string, _ time.Time) ([]string, []string, error) {
	return among(shas, f.rows), among(shas, f.rows), nil
}
func (f *trace) Referred(_ context.Context, shas []string, _ time.Time) ([]string, error) {
	return among(shas, f.named), nil
}
func (f *trace) RemoveMedia(_ context.Context, shas []string) error {
	f.did = append(f.did, "media")
	f.rows = slices.DeleteFunc(f.rows, func(v string) bool { return slices.Contains(shas, v) })
	return nil
}

type objects map[string]bool

func (o objects) Delete(_ context.Context, key string) error { delete(o, key); return nil }
func (o objects) List(_ context.Context, prefix, after string) ([]blob.Object, error) {
	var out []blob.Object
	for key := range o {
		if strings.HasPrefix(key, prefix) && key > after {
			out = append(out, blob.Object{Key: key})
		}
	}
	return out, nil
}

type marks map[string]time.Time

func (m marks) Mark(_ context.Context, shas []string, at time.Time) error {
	for _, sha := range shas {
		m[sha] = at
	}
	return nil
}
func (m marks) Add(_ context.Context, shas []string, at time.Time) error {
	for _, sha := range shas {
		if _, there := m[sha]; !there {
			m[sha] = at
		}
	}
	return nil
}
func (m marks) Since(context.Context, []string) (map[string]time.Time, error) { return m, nil }
func (m marks) Old(_ context.Context, before time.Time, after string, _ int) ([]string, error) {
	var out []string
	for sha, at := range m {
		if !at.After(before) && sha > after {
			out = append(out, sha)
		}
	}
	slices.Sort(out)
	return out, nil
}
func (m marks) Forget(_ context.Context, shas []string) error {
	for _, sha := range shas {
		delete(m, sha)
	}
	return nil
}

// one user's row, as saga_deleted_user holds it.
type row struct {
	user   *store.DeletedUser
	next   time.Time
	traces []string
}

func (r *row) Add(context.Context, string) error { return nil }
func (r *row) Due(context.Context, int) ([]store.DeletedUser, error) {
	return []store.DeletedUser{*r.user}, nil
}
func (r *row) Keep(_ context.Context, u store.DeletedUser) error {
	u.Tries, u.Reached = r.user.Tries, r.user.Reached
	*r.user = u
	return nil
}
func (r *row) Progress(_ context.Context, _ string, reached int) error {
	r.user.Tries, r.user.Reached = 0, reached
	return nil
}
func (r *row) AddTraces(_ context.Context, _ string, traces, _ []string) error {
	r.traces = add(r.traces, traces)
	return nil
}
func (r *row) TracesKept(context.Context, string) ([]string, []string, error) {
	return r.traces, r.traces, nil
}
func (r *row) Later(_ context.Context, _ string, next time.Time) error {
	r.user.Tries, r.next = r.user.Tries+1, next
	return nil
}
func (r *row) Again(_ context.Context, _ string, next time.Time) error { r.next = next; return nil }
func (r *row) Done(context.Context, string) error                      { r.user = nil; return nil }
func (r *row) Waiting(context.Context, time.Duration) (int, time.Time, error) {
	return 0, time.Time{}, nil
}
func (r *row) RemovePerson(context.Context, string) ([]store.Share, error) {
	return []store.Share{{ID: "shr_1", Trace: "tr"}}, nil
}
func (r *row) Datasets(context.Context) ([]string, error)     { return nil, nil }
func (r *row) SetItems(context.Context, string, uint64) error { return nil }

type leases struct{ claimed []time.Duration }

func (l *leases) Claim(_ context.Context, _, _ string, _ time.Time, life time.Duration) (bool, error) {
	l.claimed = append(l.claimed, life)
	return true, nil
}
func (l *leases) Once(context.Context, string, string, time.Time, time.Duration) (bool, error) {
	return true, nil
}
func (l *leases) Release(context.Context, string, string) error { return nil }

type world struct {
	clock   *testkit.FakeClock
	trace   *trace
	objects objects
	marks   marks
	row     *row
	leases  *leases
	users   *Users
}

func newWorld() *world {
	clk := testkit.Clock(time.Unix(1_800_000_000, 0))
	w := &world{clock: clk, trace: &trace{}, objects: objects{"media/" + picture: true}, marks: marks{}, leases: &leases{},
		row: &row{user: &store.DeletedUser{ID: someone, DeletedAt: clk.Now()}}}
	cache := testkit.Cache(clk)
	files := &Files{Tenant: "ours", Marks: w.marks, Cache: cache, Leases: w.leases, Clock: clk,
		Trace:   func(context.Context) (Trace, error) { return w.trace, nil },
		Objects: func(context.Context) (Objects, error) { return w.objects, nil }}
	w.users = &Users{Tenant: "ours", Deletions: w.row, Files: files, Leases: w.leases, Cache: cache,
		Queue: testkit.Queue("ours", clk), Clock: clk, Holder: "test"}
	return w
}

func (w *world) theirPicture() {
	w.trace.theirs, w.trace.files, w.trace.rows = []string{"tr"}, []string{picture}, []string{picture}
}

func (w *world) sweep(t *testing.T) {
	t.Helper()
	require.NoError(t, w.users.Sweep(t.Context()))
}

func TestDeletedUser_ObjectGoesInTheSecondPass_ThenDone(t *testing.T) {
	w := newWorld()
	w.theirPicture()
	w.clock.Add(time.Minute)
	w.sweep(t)
	require.Empty(t, w.trace.rows)
	require.True(t, w.objects["media/"+picture], "a message in the queue may name it")
	require.Contains(t, w.marks, picture)
	require.Equal(t, w.marks[picture].Add(Again), w.row.next)
	// A look before the time is out removes nothing and does not count the user as done.
	w.clock.Add(Again - 2*time.Minute)
	w.sweep(t)
	require.NotNil(t, w.row.user)
	require.True(t, w.objects["media/"+picture])
	w.clock.Add(2 * time.Minute)
	w.sweep(t)
	require.Empty(t, w.objects)
	require.Empty(t, w.marks)
	require.Nil(t, w.row.user)
}

func TestDeletedUser_QueuedMessageNamesTheFile_ItStays(t *testing.T) {
	w := newWorld()
	w.theirPicture()
	w.sweep(t)
	// Another user's call with the same picture waited in the queue, and is written now.
	w.clock.Add(23 * time.Hour)
	w.trace.named, w.trace.rows = []string{picture}, []string{picture}
	w.clock.Add(2 * time.Hour)
	w.sweep(t)
	require.True(t, w.objects["media/"+picture])
	require.Equal(t, []string{picture}, w.trace.rows)
	require.Nil(t, w.row.user)
}

func TestFiles_TwoPasses(t *testing.T) {
	w := newWorld()
	// An object without a row, old enough to be nobody's.
	require.NoError(t, w.users.Files.Sweep(t.Context()))
	require.True(t, w.objects["media/"+picture])
	w.clock.Add(Again - time.Minute)
	require.NoError(t, w.users.Files.Sweep(t.Context()))
	require.True(t, w.objects["media/"+picture])
	w.clock.Add(time.Minute)
	require.NoError(t, w.users.Files.Sweep(t.Context()))
	require.Empty(t, w.objects)
}

func TestDeletedUser_ManyTraces_OneEmptying_NewRowsBeforeOldOnesGo(t *testing.T) {
	w := newWorld()
	for i := range 3000 {
		w.trace.theirs = append(w.trace.theirs, fmt.Sprintf("tr%05d", i))
	}
	w.trace.items = []string{"itm_1"}
	w.sweep(t)
	require.Equal(t, []string{"empty", "remake", "old rows"}, w.trace.did)
	require.Zero(t, w.trace.reclaimed)
	// The second look cleans the items again, though no span names the user any more.
	w.clock.Add(Again)
	w.sweep(t)
	require.Len(t, w.trace.emptied, 2)
	require.Equal(t, 3000, w.trace.reclaimed, "the second look asks in the user's traces")
	require.Equal(t, []string{"itm_1"}, w.trace.emptied[1].Items)
	require.Nil(t, w.row.user)
}

func TestDeletedUser_FailedChange_AlertAtOnce(t *testing.T) {
	w := newWorld()
	events := testkit.Queue("ours", w.clock)
	w.users.Queue = events
	w.trace.failing = chq.ErrMutation
	w.row.user.Tries = 7
	w.sweep(t)
	require.Equal(t, 8, w.row.user.Tries)
	require.Len(t, events.Sent("odin.saga.alert.raised"), 1)
	require.Len(t, events.Sent("odin.saga.share.ended"), 1)
	require.Equal(t, &queue.Actor{Kind: "system"}, events.Sent("odin.saga.share.ended")[0].Actor)
}

// The log line names what stopped it, and a right that nobody gave raises the alert at once: no later try helps.
func TestDeletedUser_NotRemoved_SaysWhy(t *testing.T) {
	for _, c := range []struct {
		err    error
		why    string
		alerts int
	}{
		{fmt.Errorf("saga: %w", &clickhouse.Exception{Code: 497, Message: "north: Not enough privileges"}), "trace_store_right", 1},
		{chq.ErrMutation, "trace_store_change", 1},
		{context.DeadlineExceeded, "too_long", 0},
		{&clickhouse.Exception{Code: 159, Message: "timeout"}, "other", 0},
	} {
		t.Run(c.why, func(t *testing.T) {
			var log bytes.Buffer
			logx.Setup(&log, "", false)
			defer logx.Setup(os.Stdout, "", false)
			w := newWorld()
			events := testkit.Queue("ours", w.clock)
			w.users.Queue = events
			w.trace.failing = c.err
			w.sweep(t)
			require.Contains(t, log.String(), `"error_kind":"`+c.why+`"`)
			require.NotContains(t, log.String(), "privileges")
			require.Len(t, events.Sent("odin.saga.alert.raised"), c.alerts)
			require.NotNil(t, w.row.user, "it is tried again")
		})
	}
}

func TestFiles_SweepThatFails_TriedAgainSoon(t *testing.T) {
	w := newWorld()
	w.users.Files.Trace = func(context.Context) (Trace, error) { return nil, context.DeadlineExceeded }
	w.users.Files.daily(t.Context(), "test")
	require.Equal(t, []time.Duration{retryAfter}, w.leases.claimed)
}

// A try that fails where the last one did does not start the waits anew.
func TestDeletedUser_SameFailureAgain_WaitsLonger(t *testing.T) {
	w := newWorld()
	w.theirPicture()
	w.users.Files.Objects = func(context.Context) (Objects, error) { return nil, context.DeadlineExceeded }
	for range 3 {
		w.theirPicture()
		w.sweep(t)
	}
	require.Equal(t, 3, w.row.user.Tries)
}

// A round that was cut while a mutation ran goes on with the same time and marks, also when the mutation finished
// meanwhile and no span names the user any more.
func TestDeletedUser_CutRound_GoesOnAsItBegan(t *testing.T) {
	w := newWorld()
	w.theirPicture()
	w.trace.failing = context.Canceled
	w.sweep(t)
	w.trace.failing, w.trace.theirs = nil, nil
	w.sweep(t)
	require.Equal(t, int64(1), w.trace.emptied[1].Until)
	require.Equal(t, []string{"m"}, w.trace.emptied[1].Sent)
	require.Empty(t, w.row.user.Sent)
}
