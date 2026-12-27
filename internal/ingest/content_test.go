package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/content"
	"github.com/stretchr/testify/require"
)

// memory is a store that keeps what it was given.
type memory struct {
	rows  []chq.Row
	files []chq.File
	live  []any
	// ended has the traces whose comments were held to the end of their content. Two copies of the writer can share
	// one shelf, so it has a lock.
	mu    sync.Mutex
	ended []string
}

func (m *memory) EndComments(_ context.Context, _ string, traces []string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ended = append(m.ended, traces...)
	return nil
}

func (m *memory) Insert(_ context.Context, r []chq.Row) error {
	m.rows = append(m.rows, r...)
	return nil
}
func (*memory) RemoveMedia(context.Context, string) error { return nil }

func (m *memory) Files(_ context.Context, f []chq.File) error {
	m.files = append(m.files, f...)
	return nil
}
func (m *memory) Traces(context.Context, string, []string) error                   { return nil }
func (m *memory) Full(context.Context, string, []string, int) ([][3]string, error) { return nil, nil }
func (m *memory) Stored(context.Context, string, []string, []string) (map[[2]string]bool, error) {
	return nil, nil
}
func (m *memory) Owners(context.Context, string, []string) (map[string]chq.Owned, error) {
	return nil, nil
}
func (m *memory) Writers(context.Context, string, []string, []string) (map[[2]string]chq.SpanWriter, error) {
	return nil, nil
}
func (m *memory) PublishPlain(_ context.Context, _ string, data any) error {
	m.live = append(m.live, data)
	return nil
}

type files map[string]int64

func (f files) Size(_ context.Context, sha string) (int64, bool, error) {
	n, ok := f[sha]
	return n, ok, nil
}

func (f files) Head(context.Context, string) ([]byte, error) { return []byte("\x89PNG\r\n\x1a\n"), nil }

const mail = "grace@example.test"

var sha = strings.Repeat("0f", 32)

func writer(t *testing.T, base string, names ...string) (*Writer, *memory) {
	t.Helper()
	store := &memory{}
	masks, err := content.Compile([]content.Mask{{Detector: "email"}})
	require.NoError(t, err)
	clk := testkit.Clock(time.Now())
	return &Writer{Tenant: "t", Store: store, Live: store, Cache: testkit.Cache(clk), Clock: clk, Most: MaxTraceSpans,
		Days:    func() (int, int) { return 90, 400 },
		Capture: func() Capture { return Capture{Base: base, Names: names, MaxKB: 16} },
		Masks:   func(context.Context) (Masker, string, error) { return masks, "1", nil },
		Media:   files{sha: 7}}, store
}

func delivery(t *testing.T, span string, more map[string]any) *queue.Delivery {
	t.Helper()
	r := map[string]any{"trace": "tr", "span": span, "name": "chat", "at": time.Now().UTC().Format(time.RFC3339),
		"ms": 1, "status": "ok", "input": "from " + mail, "output": "to " + mail,
		"media": []string{"odin-media://" + sha + "/image/png"}, "cut": []string{"media:too_large", mail}}
	for k, v := range more {
		r[k] = v
	}
	b, err := json.Marshal(r)
	require.NoError(t, err)
	return &queue.Delivery{Data: b}
}

func TestFacts_NoContentColumnEverFilled(t *testing.T) {
	program := map[string]any{"source": "api", "kind": "tool"}
	for _, c := range []struct {
		base  string
		names []string
		from  map[string]any
		level string
	}{
		{"", nil, nil, "facts"},
		{"all", nil, nil, "facts"},
		{"facts", nil, nil, "facts"},
		{"off", nil, nil, "off"},
		{"content", nil, nil, "content"},
		{"content", []string{"chat=facts"}, nil, "facts"},
		{"content", []string{"chat=off"}, nil, "off"},
		{"content", []string{"chat"}, nil, "facts"},
		{"content", []string{"chat=loud"}, nil, "facts"},
		{"facts", []string{"chat=content"}, nil, "content"},
		{"", []string{"chat=content"}, nil, "facts"},
		// A program's span has the base level: a name's level is not for it.
		{"facts", []string{"chat=content"}, program, "facts"},
		{"content", []string{"chat=facts"}, program, "content"},
	} {
		w, store := writer(t, c.base, c.names...)
		require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "s", c.from)}))
		require.Len(t, store.rows, 1)
		row := store.rows[0]
		require.Equal(t, c.level, row.Level, "%q %q", c.base, c.names)
		stored, err := json.Marshal([]any{row.Span, store.live, store.files})
		require.NoError(t, err)
		require.NotContains(t, string(stored), mail, "%q %q", c.base, c.names)
		if c.level == "content" {
			require.Equal(t, "from [email]|to [email]", row.Input+"|"+row.Output)
			require.Equal(t, []string{"media:too_large"}, []string(row.Cut))
			require.Len(t, row.Media, 1)
			require.Equal(t, []chq.File{{SHA: sha, Type: "image/png", Bytes: 7, Until: row.ContentUntil}}, store.files)
		} else {
			require.Empty(t, row.Input+row.Output)
			require.Empty(t, row.Media)
			require.Empty(t, row.Cut)
			require.Empty(t, store.files)
		}
	}
}

func TestContent_CutNamesSide(t *testing.T) {
	w, store := writer(t, "content")
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "s",
		map[string]any{"output": strings.Repeat("z ", 20000), "cut": []string{}})}))
	require.Len(t, store.rows[0].Output, 16<<10)
	require.Equal(t, []string{"output"}, []string(store.rows[0].Cut))
}

type everything struct{}

func (everything) Size(context.Context, string) (int64, bool, error) { return 1, true, nil }
func (everything) Head(context.Context, string) ([]byte, error)      { return nil, nil }

// A reference that is not well formed is refused also when the store would answer that it has a file.
func TestMedia_MalformedReference_RecordRefused(t *testing.T) {
	for _, ref := range []string{"odin-media://" + sha + "/text/html", "from " + mail} {
		w, store := writer(t, "content")
		w.Media = everything{}
		require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "bad", map[string]any{"media": []string{ref}})}))
		require.Empty(t, store.rows, ref)
	}
}

func TestMedia_BadReference_RecordRefused_AbsentFile_Kept(t *testing.T) {
	for _, ref := range []string{"odin-media://" + sha + "/text/html", "from " + mail} {
		w, store := writer(t, "content")
		require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "bad", map[string]any{"media": []string{ref}}),
			delivery(t, "good", nil)}))
		require.Len(t, store.rows, 1, ref)
		require.Equal(t, "good", store.rows[0].Span.Facts.Span)
	}
	w, store := writer(t, "content")
	absent := "odin-media://" + strings.Repeat("ee", 32) + "/image/png"
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "absent", map[string]any{"media": []string{absent}}),
		delivery(t, "good", nil)}))
	require.Len(t, store.rows, 2)
	for _, r := range store.rows {
		if r.Span.Facts.Span == "absent" {
			require.Empty(t, r.Media)
			require.Contains(t, []string(r.Cut), "media:missing")
		}
	}
}

// does is a masker that does what the test says.
type does func(text string) string

func (f does) Apply(text string, _ int, _, _ bool) (string, bool, bool) { return f(text), false, true }

func (w *Writer) masker(f does) {
	w.Masks = func(context.Context) (Masker, string, error) { return f, "1", nil }
}

func TestMasks_NotLoaded_NothingWritten(t *testing.T) {
	w, store := writer(t, "content")
	w.Masks = func(context.Context) (Masker, string, error) { return nil, "", errors.New("down") }
	require.Error(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "s", nil)}))
	require.Empty(t, store.rows)
	require.Empty(t, store.files)
	require.Empty(t, store.live)
}

// The same text panics every time, so its record must not hold back the batch.
func TestMasks_PanicOnOneRecord_ItsFactsAndTheRestOfTheBatch(t *testing.T) {
	log := &bytes.Buffer{}
	logx.Setup(log, "ingest", false)
	w, store := writer(t, "content")
	w.masker(func(text string) string {
		if strings.Contains(text, "poison") {
			panic(text)
		}
		return "masked"
	})
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "a", nil),
		delivery(t, "b", map[string]any{"output": "poison " + mail}), delivery(t, "c", nil)}))
	var got []string
	for _, r := range store.rows {
		got = append(got, strings.Join([]string{r.Span.Facts.Span, r.Level, r.Input, r.Output,
			strconv.Itoa(len(r.Media)), strconv.Itoa(len(r.Cut))}, " "))
	}
	require.Equal(t, []string{"a content masked masked 1 1", "b facts   0 0", "c content masked masked 1 1"}, got)
	require.Len(t, store.files, 2)
	require.Len(t, store.live, 3)
	require.EqualValues(t, 1, w.Unmasked.Load())
	require.Equal(t, 1, strings.Count(log.String(), "ingest.record_unmasked"))
	require.NotContains(t, log.String(), "poison")
	require.NotContains(t, log.String(), mail)
}

// timed is a store that refuses a call whose time is over.
type timed struct{ *memory }

func (s timed) Insert(ctx context.Context, r []chq.Row) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return s.memory.Insert(ctx, r)
}

// The time of this test is that of its bubble: the sleep takes none.
func TestMasks_LongMasking_TakesNothingFromTheTimeToWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, store := writer(t, "content")
		w.Store = timed{store}
		w.masker(func(string) string { time.Sleep(time.Hour); return "masked" })
		require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "s", nil)}))
		require.Len(t, store.rows, 1)
	})
}

func TestMasks_StopBetweenRecords_BatchGivenBackUnwritten(t *testing.T) {
	w, store := writer(t, "content")
	stop := make(chan struct{})
	w.Stopping = stop
	calls := 0
	w.masker(func(string) string {
		if calls++; calls == 1 {
			close(stop)
		}
		return "masked"
	})
	require.Error(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "a", nil), delivery(t, "b", nil)}))
	require.Equal(t, 2, calls, "the two sides of the first record and no more")
	require.Empty(t, store.rows)
	require.Empty(t, store.files)
	require.Empty(t, store.live)
}

func TestMasks_ChangedWhileMasking_BatchWaits(t *testing.T) {
	w, store := writer(t, "content")
	reads := 0
	w.Masks = func(context.Context) (Masker, string, error) {
		reads++
		return content.Masks{}, strings.Repeat("v", reads), nil
	}
	require.Error(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "s", nil)}))
	require.Empty(t, store.rows)
}
