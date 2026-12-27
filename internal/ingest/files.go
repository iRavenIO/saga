package ingest

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

// files asks the object store for every file that the spans of programs refer to, or else those of Huginn. Each caller, that is a user and a key, has a time of their own. When that is over, or the store does
// not answer, the rest of this caller's spans are written without their references, with the note media:store.
// Nobody loses a reference because another's took long.
//
// A span loses a reference whose file is not there, with a note, and keeps all else: a missing file never costs the
// record of a call. A program's span loses one that does not begin as its type does too. The program is not told,
// because a user must not learn which files of others are kept.
func (w *Writer) files(ctx context.Context, spans []*domain.Span, programs bool) map[string]int64 {
	found := map[string]int64{}
	var mu sync.Mutex
	callers := map[[2]string][]*domain.Span{}
	for _, s := range spans {
		if (s.Source != fromHuginn) == programs && len(s.Media) > 0 {
			callers[[2]string{s.User, s.Key}] = append(callers[[2]string{s.User, s.Key}], s)
		}
	}
	each(callers, func(_ [2]string, theirs []*domain.Span) {
		sizes := w.filesOf(ctx, theirs, programs)
		mu.Lock()
		defer mu.Unlock()
		maps.Copy(found, sizes)
	})
	return found
}

// GoneKey is the mark of a file that is being removed.
func GoneKey(tenant, sha string) string { return cache.Key("saga", "gone", tenant, sha) }

// gone is asked after the rows of files were written, and gives the files that are not there any more. Whoever removes
// a file marks it first, then looks for its rows, then removes it. So one of the two sees the other: a row written
// before the look keeps the file, and after it the mark is waited for. A file that cannot be asked about in time keeps
// its reference. Each file is asked about once, and the time grows with their number, so that a batch always ends.
func (w *Writer) gone(ctx context.Context, files []chq.File) map[string]bool {
	shas := map[string]struct{}{}
	for _, f := range files {
		shas[f.SHA] = struct{}{}
	}
	ctx, cancel := context.WithTimeout(ctx, mediaFor+time.Duration(len(shas))*perFile)
	defer cancel()
	out := map[string]bool{}
	var mu sync.Mutex
	unasked := 0
	each(shas, func(sha string, _ struct{}) {
		there, err := w.there(ctx, sha)
		mu.Lock()
		defer mu.Unlock()
		switch {
		case err != nil:
			unasked++
		case !there:
			out[sha] = true
		}
	})
	if unasked > 0 {
		logx.Event(ctx, "ingest.media_not_checked", logx.ErrorKind("media"), logx.Count(unasked))
	}
	return out
}

// there waits until nobody removes the file, and asks whether it is there.
func (w *Writer) there(ctx context.Context, sha string) (bool, error) {
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		_, marked, err := w.Cache.Get(ctx, GoneKey(w.Tenant, sha))
		if err != nil {
			return false, err
		}
		if !marked {
			break
		}
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		case <-time.After(markPoll):
		}
	}
	_, there, err := w.Media.Size(ctx, sha)
	return there, err
}

// without takes the references to these files out of the rows, notes it, and gives the rows that changed, to be written
// over those that are there.
func without(rows []chq.Row, gone map[string]bool) []chq.Row {
	var out []chq.Row
	for _, r := range rows {
		var kept domain.Strings
		for _, ref := range r.Media {
			if sha, _, _ := domain.Reference(ref); !gone[sha] {
				kept = append(kept, ref)
			}
		}
		if len(kept) == len(r.Media) {
			continue
		}
		s := *r.Span
		s.Media, s.Cut = kept, append(slices.Clip(s.Cut), "media:missing")
		r.Span, r.WrittenAt = &s, r.WrittenAt.Add(time.Millisecond)
		out = append(out, r)
	}
	return out
}

// filesOf looks up the files of one caller's spans.
func (w *Writer) filesOf(ctx context.Context, spans []*domain.Span, program bool) map[string]int64 {
	ctx, cancel := context.WithTimeout(ctx, mediaFor)
	defer cancel()
	found := map[string]int64{}
	absent, heads := map[string]bool{}, map[string][]byte{}
	// look says why a file is not kept, or "" when it is.
	look := func(sha, typ string) (string, error) {
		if _, known := found[sha]; !known && !absent[sha] {
			size, ok, err := w.Media.Size(ctx, sha)
			if err != nil {
				return "", err
			}
			if ok {
				found[sha] = size
			} else {
				absent[sha] = true
			}
		}
		if absent[sha] {
			return "missing", nil
		}
		if !program {
			return "", nil
		}
		if _, known := heads[sha]; !known {
			var head []byte
			if found[sha] > 0 {
				var err error
				if head, err = w.Media.Head(ctx, sha); err != nil {
					return "", err
				}
			}
			heads[sha] = head
		}
		if !domain.LooksLike(typ, heads[sha]) {
			return "type", nil
		}
		return "", nil
	}
	away := false
	for _, s := range spans {
		var kept domain.Strings
		for _, ref := range s.Media {
			sha, typ, _ := domain.Reference(ref)
			var why string
			if !away {
				var err error
				if why, err = look(sha, typ); err != nil {
					// One question that fails is enough: each further one could take its time too.
					away = true
					logx.Event(ctx, "ingest.media_not_checked", logx.ErrorKind("media"))
				}
			}
			if away {
				kept, s.Cut = nil, append(s.Cut, "media:store")
				break
			}
			if why == "" {
				kept = append(kept, ref)
			} else {
				s.Cut = append(s.Cut, "media:"+why)
			}
		}
		s.Media = kept
	}
	return found
}
