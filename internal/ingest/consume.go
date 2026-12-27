// Package ingest takes spans from the queue and from programs and writes them to the trace store.
package ingest

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

const (
	// Stream, Name, Subject and Live are where Saga's writer reads and what it publishes.
	Stream  = "TRACE"
	Name    = "saga-ingest"
	Subject = "odin.cmd.saga.trace"
	Live    = "odin.live.saga.spans"

	batchSpans = 2000
	// MaxTraceSpans bounds the spans one caller, that is a user and a key, has in one trace, so that the work of
	// one batch is bounded. Copies that write at the same time can pass it by
	// one batch each.
	MaxTraceSpans = 10_000
	writeFor      = time.Minute
	// keptFor is how long the stream of commands keeps a message (odin/pkg/queue): a span that is further ahead
	// could never be written.
	keptFor = 24 * time.Hour
	// The sources of a span: Huginn, and a program through POST /saga/v1/spans or the OpenTelemetry route.
	fromHuginn  = "huginn"
	fromProgram = "api"
	fromOTLP    = "otlp"
	// mediaFor bounds the questions about one caller's files in a batch, so that a store that hangs takes no more.
	mediaFor = 10 * time.Second
	// perFile is what each further file adds to the time of the look after writing, and markPoll how often a file that
	// is being removed is asked about.
	perFile  = 20 * time.Millisecond
	markPoll = 100 * time.Millisecond
)

// Store is where spans are written. chq.Spans is one.
type Store interface {
	Insert(ctx context.Context, rows []chq.Row) error
	Files(ctx context.Context, files []chq.File) error
	Traces(ctx context.Context, tenant string, traces []string) error
	Full(ctx context.Context, tenant string, traces []string, most int) ([][3]string, error)
	Stored(ctx context.Context, tenant string, traces, spans []string) (map[[2]string]bool, error)
	Owners(ctx context.Context, tenant string, traces []string) (map[string]chq.Owned, error)
	Writers(ctx context.Context, tenant string, traces, spans []string) (map[[2]string]chq.SpanWriter, error)
	EndComments(ctx context.Context, tenant string, traces []string) error
}

// Masker cuts and masks one side of a call. content.Masks is one.
type Masker interface {
	Apply(text string, limit int, unfinished, streamed bool) (out string, cut, readable bool)
}

// Media tells the size of a stored file, whether it is there at all, and how it begins.
type Media interface {
	Size(ctx context.Context, sha string) (bytes int64, found bool, err error)
	Head(ctx context.Context, sha string) ([]byte, error)
}

// Capture is what the settings say is kept. The zero value keeps no content.
type Capture struct {
	Base  string
	Names []string
	MaxKB int
}

// Publisher sends what no stream keeps. *queue.Conn is one.
type Publisher interface {
	PublishPlain(ctx context.Context, subject string, data any) error
}

// Writer is the one writer of spans. Any number of copies may run.
type Writer struct {
	Tenant string
	Store  Store
	// Cache settles whose a trace is when several copies meet it at once.
	Cache cache.Client
	Live  Publisher
	// LiveSubject is Live, except in a test.
	LiveSubject string
	// Capture is read for each batch.
	Capture func() Capture
	// Masks gives the masks as they are now, and a stamp that changes when they do.
	Masks func(context.Context) (Masker, string, error)
	Media Media
	// Stopping is closed when the service is told to stop. The context that Write gets does not end then.
	Stopping <-chan struct{}
	// Days is how long content and facts are kept.
	Days  func() (content, facts int)
	Clock clock.Clock
	// Most is MaxTraceSpans, except in a test.
	Most int
	// Unmasked counts the records whose content was dropped because a mask panicked on it.
	Unmasked atomic.Int64
	// Refused counts the records that were dropped, and the calls that got a trace of their own.
	Refused atomic.Int64
	// Ahead counts the records whose sender's clock was too far ahead to be believed.
	Ahead atomic.Int64
	// Undated counts the deliveries of which the queue did not say when it took the message.
	Undated atomic.Int64
}

// lastDay is the latest time the columns of the store can hold.
var lastDay = time.Date(2105, 1, 1, 0, 0, 0, 0, time.UTC)

func until(at time.Time, days int) time.Time {
	if t := at.AddDate(0, 0, min(days, 100_000)); t.Before(lastDay) {
		return t
	}
	return lastDay
}

// Write handles one batch of the queue: the spans, then the rows of their traces, then the live facts. The queue
// acknowledges the batch only when it returns nil, and every step does no harm when it is done again.
func (w *Writer) Write(ctx context.Context, batch []*queue.Delivery) error {
	now := w.Clock.Now()
	contentDays, factsDays := w.Days()
	factsDays = max(factsDays, contentDays)

	capture := w.Capture()
	perName, readable := domain.LevelNames(capture.Names)
	if !readable {
		capture.Base, perName = domain.LevelFacts, nil
		logx.Event(ctx, "capture.names_unreadable")
	}
	if capture.MaxKB <= 0 {
		capture.MaxKB = 256
	}

	spans := make([]*domain.Span, 0, len(batch))
	levels := map[*domain.Span]string{}
	from := make([]*queue.Delivery, 0, len(batch))
	arrived, err := w.arrivals(ctx, batch)
	if err != nil {
		return failed(ctx, "arrivals", err)
	}
	// clocks has the note of each span whose time was corrected.
	clocks := map[*domain.Span]string{}
	for _, d := range inOrder(batch) {
		// What the queue has taken is not in the future, whatever the clock of this copy says.
		present := now
		if arrived[d].After(now) {
			present = arrived[d]
		}
		s, err := domain.Decode(d.Data)
		if err == nil {
			if by := aheadBy(s, d.At, arrived[d]); by > domain.MaxAhead+domain.Skew && by <= keptFor {
				// More than clocks may differ: it would wait for hours, and the alert rules with it.
				clocks[s] = clockNote + s.At.UTC().Format("2006-01-02T15:04:05.000Z")
				s.At = home(s, d.At, arrived[d])
			}
			err = s.Validate(w.Tenant, present, factsDays)
		}
		var wrong *domain.Invalid
		if errors.As(err, &wrong) && *wrong == (domain.Invalid{Field: "at", Rule: "future"}) && s.At.Sub(present) <= keptFor {
			// The clock of its sender is ahead by a little: it is left until it can be written.
			d.Later(later(s.At.Sub(present)))
			continue
		}
		if err != nil {
			// The field and the rule are our own words; nothing of the record is written to the log.
			d.Refuse()
			continue
		}
		level := domain.Level(capture.Base, nil, "", "")
		if s.Source == fromHuginn {
			level = domain.Level(capture.Base, perName, s.Name, "")
		}
		if level != domain.LevelContent {
			s.Input, s.Output, s.Media, s.Cut = "", "", nil, nil
		} else if slices.ContainsFunc(s.Media, func(ref string) bool { _, _, ok := domain.Reference(ref); return !ok }) {
			d.Refuse()
			continue
		}
		levels[s] = level
		s.At = s.At.UTC().Truncate(time.Millisecond)
		spans, from = append(spans, s), append(from, d)
	}
	if n := len(clocks); n > 0 {
		w.Ahead.Add(int64(n))
		logx.Event(ctx, "ingest.clock_ahead", logx.Count(n))
	}
	before, cancel := context.WithTimeout(ctx, writeFor)
	defer cancel()
	spans, whose, err := w.owned(before, spans, from)
	if err != nil {
		return err
	}
	if len(spans) == 0 {
		return nil
	}
	// found holds the file of each reference that is kept. The files of a span are looked for once it is known that it
	// will be written. The time this takes depends on what was sent, so it is not taken from the time of the calls to
	// the stores. Neither is that of the masking: detect bounds its work, and the queue keeps the messages in progress
	// for as long as it takes.
	found := w.files(ctx, spans, false)
	maps.Copy(found, w.files(ctx, spans, true))
	before, cancel = context.WithTimeout(ctx, writeFor)
	defer cancel()
	masks, stamp, err := w.masks(before, spans, levels)
	if err != nil {
		return failed(ctx, "masks", err)
	}
	if err := w.mask(ctx, masks, spans, levels, capture.MaxKB<<10); err != nil {
		return err
	}
	outer := ctx
	ctx, cancel = context.WithTimeout(ctx, writeFor)
	defer cancel()
	if masks != nil {
		_, now, err := w.Masks(ctx)
		if err == nil && now != stamp {
			err = errors.New("ingest: the masks changed")
		}
		if err != nil {
			return failed(ctx, "masks", err)
		}
	}

	written := now.UTC().Truncate(time.Millisecond)
	rows := make([]chq.Row, len(spans))
	for i, s := range spans {
		// These notes are facts, so they stand at every level.
		for _, note := range []string{whose.moved[s], clocks[s]} {
			if note != "" {
				s.Cut = append(s.Cut, note)
			}
		}
		rows[i] = chq.Row{Span: s, Level: levels[s], Owner: whose.owners[s.Trace], WrittenAt: written, ContentUntil: until(s.At, contentDays),
			RowUntil: until(s.At, factsDays)}
	}
	if err := w.Store.Insert(ctx, rows); err != nil {
		return failed(ctx, "insert", err)
	}
	var files []chq.File
	for _, r := range rows {
		for _, ref := range r.Media {
			sha, typ, _ := domain.Reference(ref)
			files = append(files, chq.File{SHA: sha, Type: typ, Bytes: uint64(found[sha]), Until: r.ContentUntil})
		}
	}
	if len(files) > 0 {
		if err := w.Store.Files(ctx, files); err != nil {
			return failed(ctx, "insert", err)
		}
		gone := w.gone(outer, files)
		// The look took its own time: the writes that follow have theirs again.
		ctx, cancel = context.WithTimeout(outer, writeFor)
		defer cancel()
		if again := without(rows, gone); len(again) > 0 {
			if err := w.Store.Insert(ctx, again); err != nil {
				return failed(ctx, "insert", err)
			}
		}
	}
	if err := w.Store.Traces(ctx, w.Tenant, traces(spans)); err != nil {
		return failed(ctx, "traces", err)
	}
	// These spans can move the end of the content of their traces, and the comments end with it.
	if err := w.Store.EndComments(ctx, w.Tenant, traces(spans)); err != nil {
		return failed(ctx, "traces", err)
	}
	for _, s := range spans {
		if err := w.Live.PublishPlain(ctx, w.LiveSubject, s.Facts); err != nil {
			return failed(ctx, "live", err)
		}
	}
	for _, s := range spans {
		if whose.moved[s] != "" {
			w.Refused.Add(1)
			logx.Event(ctx, "ingest.call_moved")
		}
	}
	return nil
}

// masks reads the masks when a span of the batch has content. When they cannot be read or made, nothing of the
// batch is written and its messages wait.
func (w *Writer) masks(ctx context.Context, spans []*domain.Span, levels map[*domain.Span]string) (Masker, string, error) {
	if !slices.ContainsFunc(spans, func(s *domain.Span) bool { return levels[s] == domain.LevelContent }) {
		return nil, "", nil
	}
	return w.Masks(ctx)
}

// mask cuts and masks the content of the batch, record by record. A record whose mask panics keeps its facts
// only, since its text would panic again every time. When the service is stopping, the batch is given back.
func (w *Writer) mask(ctx context.Context, masks Masker, spans []*domain.Span, levels map[*domain.Span]string, limit int) error {
	for _, s := range spans {
		if levels[s] != domain.LevelContent {
			continue
		}
		select {
		case <-w.Stopping:
			return errors.New("ingest: the service is stopping")
		default:
		}
		if !maskSpan(masks, s, limit) {
			s.Input, s.Output, s.Media, s.Cut = "", "", nil, nil
			levels[s] = domain.LevelFacts
			w.Unmasked.Add(1)
			logx.Event(ctx, "ingest.record_unmasked", logx.ErrorKind("panic"))
		}
	}
	return nil
}

// maskSpan is false when a mask panicked. The value of the panic can hold the text, so it goes no further.
func maskSpan(masks Masker, s *domain.Span, limit int) (done bool) {
	defer func() {
		if recover() != nil {
			done = false
		}
	}()
	cut := domain.CutNotes(s.Cut)
	for _, side := range []struct {
		name string
		text *string
	}{{"input", &s.Input}, {"output", &s.Output}} {
		if *side.text == "" {
			continue
		}
		out, was, readable := masks.Apply(*side.text, limit, slices.Contains(cut, side.name),
			side.name == "output" && s.Stream)
		*side.text = out
		if !readable {
			cut = append(cut, "unreadable:"+side.name)
		}
		if was && !slices.Contains(cut, side.name) {
			cut = append(cut, side.name)
		}
	}
	s.Cut = cut
	return true
}

func failed(ctx context.Context, kind logx.Word, err error) error {
	logx.Event(ctx, "ingest.not_written", logx.ErrorKind(kind))
	return errors.Join(errors.New("ingest: the batch was not written"), err)
}

func traces(spans []*domain.Span) []string {
	out := make([]string, len(spans))
	for i, s := range spans {
		out[i] = s.Trace
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// bounded refuses the new spans of a caller whose part of a trace is full, and moves the calls of Huginn. A span that is stored already
// passes, so that a message that comes again still finishes what an earlier try began.
func (w *Writer) bounded(ctx context.Context, spans []*domain.Span, from []*queue.Delivery, whose *ownership) ([]*domain.Span, []*queue.Delivery, error) {
	if len(spans) == 0 {
		return spans, from, nil
	}
	full, err := w.Store.Full(ctx, w.Tenant, traces(spans), w.Most)
	if err != nil {
		return nil, nil, failed(ctx, "traces", err)
	}
	if len(full) == 0 {
		return spans, from, nil
	}
	isFull := func(s *domain.Span) bool { return slices.Contains(full, [3]string{s.Trace, s.User, s.Key}) }
	var ids, in []string
	for _, s := range spans {
		if isFull(s) {
			ids, in = append(ids, s.Facts.Span), append(in, s.Trace)
		}
	}
	stored, err := w.Store.Stored(ctx, w.Tenant, in, ids)
	if err != nil {
		return nil, nil, failed(ctx, "traces", err)
	}
	spans, from = keep(spans, from, func(s *domain.Span) bool {
		if !isFull(s) || stored[place(s)] {
			return true
		}
		if s.Source != fromHuginn {
			return false
		}
		whose.move(s, traceFull)
		return true
	})
	return spans, from, nil
}

// later is how long a span that is ahead by this much waits: until it is no longer more ahead than a span may
// be. The queue holds a wait to at most 5 minutes and is asked again after it, so a span from a clock that is up
// to 10 minutes ahead is written before it has waited 5 minutes, which is when saga.ingest.behind is raised.
func later(ahead time.Duration) time.Duration { return ahead - domain.MaxAhead }

// arrivals is when the queue took each message. That is the same however often a message is delivered, so what is made of
// it is the same too, and the store replaces a row by its equal. When the queue does not say it, the time of the first
// delivery is taken, which the cache keeps for longer than the queue keeps a message.
func (w *Writer) arrivals(ctx context.Context, batch []*queue.Delivery) (map[*queue.Delivery]time.Time, error) {
	out, unknown := make(map[*queue.Delivery]time.Time, len(batch)), map[*queue.Delivery]string{}
	first := strconv.FormatInt(w.Clock.Now().UnixMilli(), 10)
	for _, d := range batch {
		if out[d] = d.Arrived; d.Arrived.IsZero() {
			unknown[d] = first
		}
	}
	if len(unknown) == 0 {
		return out, nil
	}
	w.Undated.Add(int64(len(unknown)))
	ctx, cancel := context.WithTimeout(ctx, writeFor)
	defer cancel()
	won := map[*queue.Delivery]string{}
	if err := claims(ctx, w, unknown, func(d *queue.Delivery) string {
		return cache.Key("saga", "arrived", w.Tenant, cmp.Or(d.ID, strconv.FormatUint(d.Sequence, 10)))
	}, won, keptFor+claimFor); err != nil {
		return nil, err
	}
	for d, v := range won {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, err
		}
		out[d] = time.UnixMilli(ms)
	}
	return out, nil
}

// clockNote begins the note in cut of a span whose time was corrected. The time that was given follows it.
const clockNote = "clock:"

// aheadBy is by how much the clock that dated a span is ahead of the queue. A message of Huginn is sent by the clock that
// dated its span, so the time of sending tells it for a call too that began long before, and all spans of one gateway
// are treated alike. The message of a program's span is sent by us, and says nothing of the program's clock.
func aheadBy(s *domain.Span, sent string, arrived time.Time) time.Duration {
	by := s.At.Sub(arrived)
	if t, err := time.Parse(time.RFC3339Nano, sent); err == nil && (s.Source == "" || s.Source == fromHuginn) {
		by = max(by, t.Sub(arrived))
	}
	return by
}

// home gives a span from a clock that is wrong its right time: as long before the arrival of its message as it began
// before that was sent, by the one clock that made both times. When the message does not tell that, the span ended as
// it arrived.
func home(s *domain.Span, sent string, arrived time.Time) time.Time {
	ago := time.Duration(min(s.Ms, domain.MaxMs)) * time.Millisecond
	if t, err := time.Parse(time.RFC3339Nano, sent); err == nil {
		if d := t.Sub(s.At); d >= 0 && d <= domain.MaxMs*time.Millisecond {
			ago = d
		}
	}
	return arrived.Add(-ago)
}

// Options are how the writer takes from the queue.
func (w *Writer) Options(ready func() bool, delay time.Duration) queue.BatchOptions {
	return queue.BatchOptions{Max: batchSpans, Delay: delay, Ready: ready,
		Refused: func(ctx context.Context, sequence uint64) {
			w.Refused.Add(1)
			logx.Event(ctx, "ingest.record_refused", logx.Count(int(sequence)))
		}}
}
