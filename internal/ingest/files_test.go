package ingest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/stretchr/testify/require"
)

// slow answers after a while. It has no file whose hash begins with dead, and never answers for one with beef.
type slow struct{ wait time.Duration }

func (s slow) Size(ctx context.Context, sha string) (int64, bool, error) {
	wait := s.wait
	if strings.HasPrefix(sha, "beef") {
		wait = time.Hour
	}
	select {
	case <-ctx.Done():
		return 0, false, ctx.Err()
	case <-time.After(wait):
		return 7, !strings.HasPrefix(sha, "dead"), nil
	}
}

func (slow) Head(context.Context, string) ([]byte, error) { return []byte("\x89PNG\r\n\x1a\n"), nil }

// The time of these tests is that of their bubble: the waits take none.
func TestFiles_OneCallersMany_TakeNoTimeFromOthers(t *testing.T) {
	for _, hash := range []string{"dead", "beef"} {
		synctest.Test(t, func(t *testing.T) {
			w, mem := writer(t, "content")
			w.Media = slow{50 * time.Millisecond}
			var batch []*queue.Delivery
			for i := range 100 {
				var refs []string
				for n := range 16 {
					refs = append(refs, fmt.Sprintf("odin-media://%s%060d/image/png", hash, i*16+n))
				}
				batch = append(batch, by(t, "mallory", "api", "m", fmt.Sprint("m", i), obj{"media": refs}))
			}
			for i := range 40 {
				batch = append(batch, by(t, fmt.Sprint("user", i), "huginn", fmt.Sprint("h", i), "call", nil),
					by(t, fmt.Sprint("user", i), "api", fmt.Sprint("p", i), "step", nil))
			}
			write(t, w, batch...)
			require.Len(t, mem.rows, 180)
			for _, r := range mem.rows[100:] {
				require.Len(t, r.Media, 1, "%s %s %v", r.User, r.Source, r.Cut)
				require.NotContains(t, []string(r.Cut), "media:store")
			}
			// Who asked for too much is told by the note.
			require.Contains(t, []string(mem.rows[99].Cut), "media:store")
		})
	}
}

// The files of programs are looked for after those of Huginn, and what follows still has its own time.
func TestFiles_LongLooking_TakesNothingFromTheTimeToWrite(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w, mem := writer(t, "content")
		w.Store, w.Media = timed{mem}, slow{time.Second}
		masks := w.Masks
		w.Masks = func(ctx context.Context) (Masker, string, error) {
			if ctx.Err() != nil {
				return nil, "", ctx.Err()
			}
			return masks(ctx)
		}
		var batch []*queue.Delivery
		for i := range 160 {
			batch = append(batch, by(t, fmt.Sprint("user", i), "api", fmt.Sprint("t", i), "s", obj{"media": []string{
				fmt.Sprintf("odin-media://beef%060d/image/png", i)}}))
		}
		write(t, w, batch...)
		require.Len(t, mem.rows, 160)
	})
}
