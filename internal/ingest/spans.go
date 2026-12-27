package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/content"
	"github.com/iRavenIO/saga/internal/domain"
)

const (
	mostSpans     = 100
	mostSpanBytes = 4 << 20
	// mostRefs bounds the references to files in one request: the writer looks for each.
	mostRefs = 100
	// maxRecord is the largest record the queue takes, with room for the envelope. Huginn has the same bound.
	maxRecord = 1<<20 - 16<<10
	// sendFor bounds the sending of one batch.
	sendFor = 30 * time.Second
)

// spanFields are what a program may say of a span. Whose it is and what it cost are not
// among them.
var spanFields = map[string]bool{"trace": true, "span": true, "parent": true, "kind": true, "name": true, "at": true, "ms": true,
	"status": true, "session": true, "tags": true, "meta": true, "input": true, "output": true, "media": true}

// postSpans checks the whole batch and then sends every span to the queue, where the one writer takes them.
func (h *Handlers) postSpans(w http.ResponseWriter, r *http.Request) error {
	b, err := h.begin(r, fromProgram)
	if err != nil {
		return err
	}
	err = readList(r, "spans", mostSpans, mostSpanBytes, func(i int, raw json.RawMessage) error {
		err := known(raw, spanFields)
		if err == nil {
			var s *domain.Span
			if s, err = domain.Decode(raw); err == nil {
				err = b.add(s)
			}
		}
		return refusal("span_invalid", i, err)
	})
	if err != nil {
		return err
	}
	if err := b.send(r.Context()); err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusAccepted, map[string]int{"accepted": len(b.spans)})
}

// batch is the spans of one request, whichever route it came by. Every rule that both routes have is here.
type batch struct {
	h      *Handlers
	source string
	caller credential.Caller
	now    time.Time
	days   int
	keep   bool
	spans  []*domain.Span
	refs   int
	seen   map[[2]string]bool
}

// begin refuses a request that could not be taken whatever is in it.
func (h *Handlers) begin(r *http.Request, source string) (*batch, error) {
	days := h.FactsDays()
	if days <= 0 {
		return nil, noSettings()
	}
	if err := h.Room.open(r.Context()); err != nil {
		return nil, err
	}
	return &batch{h: h, source: source, caller: credential.From(r.Context()), now: h.Clock.Now(), days: days, keep: h.keepsContent(),
		seen: map[[2]string]bool{}}, nil
}

// add gives a span to the caller and takes it into the batch. A span that breaks a rule is a *domain.Invalid.
func (b *batch) add(s *domain.Span) error {
	c := b.caller
	s.Source, s.User, s.Key, s.Client, s.Groups, s.Caller = b.source, c.User, c.Key, c.Client, c.Groups, "user"
	if c.Kind == credential.Key {
		s.Caller = "key"
	}
	if err := s.Validate(b.h.Tenant, b.now, b.days); err != nil {
		return err
	}
	if slices.ContainsFunc(s.Media, func(ref string) bool { _, _, ok := domain.Reference(ref); return !ok }) {
		return &domain.Invalid{Field: "media", Rule: "form"}
	}
	if b.seen[place(s)] {
		return &domain.Invalid{Field: "span", Rule: "twice"}
	}
	b.seen[place(s)] = true
	if b.refs += len(s.Media); b.refs > mostRefs {
		return &domain.Invalid{Field: "media", Rule: "count"}
	}
	if !b.keep {
		s.Input, s.Output, s.Media = "", "", nil
	}
	b.spans = append(b.spans, s)
	return nil
}

// send counts the batch against the bounds of its caller and puts every span into the queue.
func (b *batch) send(ctx context.Context) error {
	if len(b.spans) == 0 {
		return nil
	}
	limit := b.h.Capture().MaxKB << 10
	if limit <= 0 {
		limit = 256 << 10
	}
	records, bytes := make([]json.RawMessage, len(b.spans)), int64(0)
	for i, s := range b.spans {
		var err error
		if records[i], err = fit(s, limit+content.Margin); err != nil {
			return err
		}
		bytes += int64(len(records[i])) + envelope
	}
	held, err := b.h.Room.hold(ctx, "spans", b.caller, int64(len(b.spans)), bytes)
	if err != nil {
		return err
	}
	// A batch that is taken is sent whole, also when the caller leaves now.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sendFor)
	defer cancel()
	actor := queue.Actor{Kind: "user", ID: b.caller.User}
	if b.caller.Kind == credential.Key {
		actor = queue.Actor{Kind: "key", ID: b.caller.Key}
	}
	for i, record := range records {
		bytes -= int64(len(record)) + envelope
		if err := b.h.Queue.Publish(ctx, Subject, actor, record); err != nil {
			// The one that failed may be stored all the same, so it stays counted. Those after it were not tried.
			held.back(ctx, int64(len(records)-i-1), bytes)
			return err
		}
	}
	return nil
}

// fit cuts each side at limit, names the sides that were cut and encodes the record. It cuts further until the
// queue takes the record. The writer cuts again, after the masks.
func fit(s *domain.Span, limit int) (json.RawMessage, error) {
	in, out := s.Input, s.Output
	for {
		s.Input, s.Output, s.Cut = clip(in, limit), clip(out, limit), nil
		if len(s.Input) < len(in) {
			s.Cut = append(s.Cut, "input")
		}
		if len(s.Output) < len(out) {
			s.Cut = append(s.Cut, "output")
		}
		b, err := json.Marshal(s)
		if err != nil || len(b) <= maxRecord {
			return b, err
		}
		if s.Input == "" && s.Output == "" {
			return nil, errors.New("ingest: the facts of a span are larger than a record")
		}
		limit = int(int64(min(limit, max(len(in), len(out)))) * maxRecord / int64(len(b)) * 9 / 10)
	}
}

// clip is at most n bytes of s, ending on a whole character.
func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:max(n, 0)]
}
