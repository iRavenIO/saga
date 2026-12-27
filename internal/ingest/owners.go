package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

const (
	// claimFor is how long a claim stands in the cache. It covers the time until the rows of its batch can be read
	// by every copy. A copy claims at most writeFor after it looked for those rows, which is far less.
	claimFor = time.Hour
	// atOnce bounds the questions of one batch to the cache, and the callers whose files are looked up.
	atOnce = 16
)

// Why a call is not in the trace its caller asked for. The notes stand in cut and say nothing of that trace.
const (
	notYours  = "trace:not_yours"
	traceFull = "trace:full"
)

// ownership is what a batch needs to know of whose each trace is.
type ownership struct {
	// owners has the owner of each trace.
	owners map[string]string
	// moved has the note of each call that got a trace of its own.
	moved map[*domain.Span]string
}

// move gives a call of Huginn a trace of its own, which its caller owns. Traces are the record of what the models
// were asked, so no header may keep a call out of them. Nobody else can write to that trace. The parent goes: it
// is a span of the asked trace.
func (o *ownership) move(s *domain.Span, note string) {
	s.Trace, s.Parent = domain.OwnTrace(s.Facts.Span), ""
	o.owners[s.Trace], o.moved[s] = chq.OwnerOf(s.User, s.Key), note
}

// owned refuses each span that its sender may not write: one in the trace of another, and one in the place of a
// span that another wrote. Nobody is told, since an answer that says so would say that the trace is there. A call
// of Huginn in the trace of another is not refused but moved.
//
// A trace has one owner for good: the user of the first span that was accepted, and when that has none, its key.
// First is who comes first here, and never who names the earlier time. The rows of the trace name the owner. For
// a trace without rows the cache decides, with a set that only one copy can win.
//
// A claim keeps others out for an hour, so it is made only for a span that will be written: whatever else refuses a
// span comes before the claim it makes.
func (w *Writer) owned(ctx context.Context, spans []*domain.Span, from []*queue.Delivery) ([]*domain.Span, *ownership, error) {
	owners, err := w.owners(ctx, spans)
	if err != nil {
		return nil, nil, failed(ctx, "traces", err)
	}
	o := &ownership{owners: owners, moved: map[*domain.Span]string{}}
	spans, from = keep(spans, from, func(s *domain.Span) bool {
		if !domain.IsOwnTrace(s.Trace) && joins(owners[s.Trace], s) {
			return true
		}
		if s.Source != fromHuginn {
			return false
		}
		o.move(s, notYours)
		return true
	})
	if spans, from, err = w.bounded(ctx, spans, from, o); err != nil {
		return nil, nil, err
	}
	writers, err := w.writers(ctx, spans)
	if err != nil {
		return nil, nil, failed(ctx, "traces", err)
	}
	spans, _ = keep(spans, from, func(s *domain.Span) bool { return writers[place(s)] == writerOf(s) })
	return spans, o, nil
}

// joins says whether a span may be in the trace of this owner. A span without a user comes from a server of the
// installation, which may add to any trace. A server may also act for a user in a trace that its own key began.
func joins(owner string, s *domain.Span) bool {
	return s.User == "" || owner == chq.OwnerOf(s.User, "") || s.Key != "" && owner == chq.OwnerOf("", s.Key)
}

func place(s *domain.Span) [2]string { return [2]string{s.Trace, s.Facts.Span} }

func writerOf(s *domain.Span) chq.SpanWriter {
	return chq.SpanWriter{Source: s.Source, User: s.User, Key: s.Key, Client: s.Client}
}

// keep refuses the spans that do not pass.
func keep(spans []*domain.Span, from []*queue.Delivery, passes func(*domain.Span) bool) ([]*domain.Span, []*queue.Delivery) {
	kept, keptFrom := spans[:0], from[:0]
	for i, s := range spans {
		if !passes(s) {
			from[i].Refuse()
			continue
		}
		kept, keptFrom = append(kept, s), append(keptFrom, from[i])
	}
	return kept, keptFrom
}

func (w *Writer) owners(ctx context.Context, spans []*domain.Span) (map[string]string, error) {
	if len(spans) == 0 {
		return map[string]string{}, nil
	}
	stored, err := w.Store.Owners(ctx, w.Tenant, traces(spans))
	if err != nil {
		return nil, err
	}
	owners, fresh := map[string]string{}, map[string]string{}
	for _, s := range spans {
		if o, ok := stored[s.Trace]; ok {
			owners[s.Trace] = o.Owner
		} else if _, ok := fresh[s.Trace]; !ok {
			fresh[s.Trace] = chq.OwnerOf(s.User, s.Key)
		}
	}
	return owners, claims(ctx, w, fresh, func(trace string) string { return cache.Key("saga", "owner", w.Tenant, trace) }, owners, claimFor)
}

// writers gives who has each place in a trace: who wrote the row that is there, or the first who claims it. Only
// Huginn makes the ids of its calls, and no program may use one, so a call needs no claim.
func (w *Writer) writers(ctx context.Context, spans []*domain.Span) (map[[2]string]chq.SpanWriter, error) {
	if len(spans) == 0 {
		return nil, nil
	}
	ids := make([]string, len(spans))
	for i, s := range spans {
		ids[i] = s.Facts.Span
	}
	stored, err := w.Store.Writers(ctx, w.Tenant, traces(spans), ids)
	if err != nil {
		return nil, err
	}
	out, fresh := map[[2]string]chq.SpanWriter{}, map[[2]string]string{}
	for _, s := range spans {
		at, by := place(s), writerOf(s)
		if v, ok := stored[at]; ok {
			out[at] = v
		} else if _, ok := out[at]; !ok {
			out[at] = by
			if s.Source != fromHuginn {
				b, err := json.Marshal(by)
				if err != nil {
					return nil, err
				}
				fresh[at] = string(b)
			}
		}
	}
	won := map[[2]string]string{}
	if err := claims(ctx, w, fresh, func(at [2]string) string { return cache.Key("saga", "span", w.Tenant, at[0], at[1]) }, won, claimFor); err != nil {
		return nil, err
	}
	for at, v := range won {
		var by chq.SpanWriter
		if err := json.Unmarshal([]byte(v), &by); err != nil {
			return nil, err
		}
		out[at] = by
	}
	return out, nil
}

// claims puts into won what holds for each key, for so long: the wanted value, or the one of who was first.
func claims[K comparable](ctx context.Context, w *Writer, wanted map[K]string, key func(K) string, won map[K]string, long time.Duration) error {
	var mu sync.Mutex
	var failure error
	each(wanted, func(k K, value string) {
		got, err := w.claim(ctx, key(k), value, long)
		mu.Lock()
		defer mu.Unlock()
		won[k], failure = got, errors.Join(failure, err)
	})
	return failure
}

func (w *Writer) claim(ctx context.Context, key, value string, long time.Duration) (string, error) {
	// A claim can end between the two questions.
	for range 3 {
		done, err := w.Cache.SetNX(ctx, key, value, long)
		if err != nil || done {
			return value, err
		}
		got, ok, err := w.Cache.Get(ctx, key)
		if err != nil {
			return "", err
		}
		if ok && got == value {
			// A batch that is tried again keeps its claim.
			err = w.Cache.Expire(ctx, key, long)
		}
		if ok || err != nil {
			return got, err
		}
	}
	return "", errors.New("ingest: a claim could not be made")
}

// each calls do for every entry, atOnce at a time.
func each[K comparable, V any](list map[K]V, do func(K, V)) {
	var all sync.WaitGroup
	room := make(chan struct{}, atOnce)
	for k, v := range list {
		room <- struct{}{}
		all.Go(func() {
			defer func() { <-room }()
			do(k, v)
		})
	}
	all.Wait()
}

// inOrder sorts a batch by its order in the stream: a message that comes again is in it later than it was sent.
func inOrder(batch []*queue.Delivery) []*queue.Delivery {
	batch = slices.Clone(batch)
	slices.SortStableFunc(batch, func(a, b *queue.Delivery) int {
		switch {
		case a.Sequence < b.Sequence:
			return -1
		case a.Sequence > b.Sequence:
			return 1
		}
		return 0
	})
	return batch
}
