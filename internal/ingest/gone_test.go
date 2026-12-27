package ingest

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/stretchr/testify/require"
)

// A look after writing says which files are gone, and waits for a file that is being removed.
func TestMedia_RowWrittenWhileItsFileGoes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		kept, marked, gone := "kept", "marked", "gone"
		cache := testkit.Cache(testkit.Clock(time.Now()))
		disk := files{kept: 1, marked: 1}
		w := &Writer{Tenant: "t", Cache: cache, Media: disk}
		require.NoError(t, cache.Set(t.Context(), GoneKey("t", marked), "1", time.Minute))
		go func() {
			time.Sleep(time.Second)
			delete(disk, marked)
			_ = cache.Del(context.Background(), GoneKey("t", marked))
		}()
		got := w.gone(t.Context(), []chq.File{{SHA: kept}, {SHA: marked}, {SHA: gone}, {SHA: gone}})
		require.Equal(t, map[string]bool{marked: true, gone: true}, got)
	})
}

// A file that is gone when its message is taken costs the reference, and nothing else of the record of the call.
func TestMedia_GoneWhileTheMessageWaited_CallKept(t *testing.T) {
	w, store := writer(t, "content")
	w.Media = files{}
	d := delivery(t, "c1", map[string]any{"source": "huginn", "kind": "call", "credits": 7})
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{d}))
	require.Len(t, store.rows, 1)
	require.Empty(t, store.rows[0].Media)
	require.Contains(t, []string(store.rows[0].Cut), "media:missing")
	require.NotEmpty(t, store.rows[0].Input)
}

// fading has every file once: it goes between the two looks.
type fading struct {
	files
	asked map[string]int
}

func (f fading) Size(_ context.Context, sha string) (int64, bool, error) {
	f.asked[sha]++
	return 7, f.asked[sha] == 1, nil
}

func TestMedia_GoneAfterTheRowsWereWritten_RowsWrittenOver(t *testing.T) {
	w, store := writer(t, "content")
	w.Media = fading{asked: map[string]int{}}
	require.NoError(t, w.Write(t.Context(), []*queue.Delivery{delivery(t, "c1", map[string]any{"source": "huginn", "kind": "call"})}))
	require.Len(t, store.rows, 2)
	first, again := store.rows[0], store.rows[1]
	require.NotEmpty(t, first.Media)
	require.Empty(t, again.Media)
	require.Contains(t, []string(again.Cut), "media:missing")
	require.True(t, again.WrittenAt.After(first.WrittenAt))
	require.NotEmpty(t, store.ended, "the batch ends, and its traces are made")
}

// lagging is an object store that takes a while for each question, or does not answer once it is down.
type lagging struct {
	takes time.Duration
	down  func() bool
}

func (s lagging) Size(ctx context.Context, _ string) (int64, bool, error) {
	if s.down() {
		<-ctx.Done()
		return 0, false, ctx.Err()
	}
	time.Sleep(s.takes)
	return 7, true, nil
}

func (s lagging) Head(context.Context, string) ([]byte, error) {
	return []byte("\x89PNG\r\n\x1a\n"), nil
}

// full is a batch of 2000 spans with two files each, of 16 callers.
func full(t *testing.T) []*queue.Delivery {
	batch := make([]*queue.Delivery, 2000)
	for i := range batch {
		sha := func(n int) string {
			s := strconv.Itoa(n)
			return "odin-media://" + "0000000000000000000000000000000000000000000000000000000000000000"[len(s):] + s + "/image/png"
		}
		batch[i] = delivery(t, "c"+strconv.Itoa(i), map[string]any{"source": "huginn", "kind": "call", "key": "key" + strconv.Itoa(i%16),
			"media": []string{sha(2 * i), sha(2*i + 1)}})
	}
	return batch
}

func TestMedia_SlowStoreAndAFullBatch_Ends(t *testing.T) {
	for name, down := range map[string]bool{"slow": false, "silent after the rows": true} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w, store := writer(t, "content")
				w.Media = lagging{takes: 8 * time.Millisecond, down: func() bool { return down && len(store.files) > 0 }}
				batch := full(t)
				began := time.Now()
				require.NoError(t, w.Write(t.Context(), batch))
				require.Less(t, time.Since(began), 3*time.Minute)
				require.Len(t, store.rows, 2000, "no row is written over: every reference stays")
				require.Len(t, store.rows[0].Media, 2)
				require.NotEmpty(t, store.ended)
			})
		})
	}
}
