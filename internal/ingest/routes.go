package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

// scope is what a key needs for these routes, and another application with a user's token.
const scope = "saga.ingest"

// ScoreStore is what the routes need of the trace store. chq.Spans is one.
type ScoreStore interface {
	Owners(ctx context.Context, tenant string, traces []string) (map[string]chq.Owned, error)
	Scores(ctx context.Context, tenant string, list []chq.NewScore) error
	EndComments(ctx context.Context, tenant string, traces []string) error
	RemoveScore(ctx context.Context, tenant, trace, id string, now time.Time) (bool, error)
}

// Configs reads the score configs. *store.ScoreConfigs is one.
type Configs interface {
	Find(ctx context.Context, ids, names []string) ([]store.ScoreConfig, error)
	Hold(ctx context.Context, c store.ScoreConfig) (bool, error)
}

// Uploads is what the routes need of the object store.
type Uploads interface {
	Size(ctx context.Context, sha string) (bytes int64, found bool, err error)
	PresignPut(ctx context.Context, key string, headers http.Header, life time.Duration) (string, error)
}

// Handlers are the routes that programs send to.
type Handlers struct {
	Tenant  string
	Queue   queue.Publisher
	Clock   clock.Clock
	Scores  ScoreStore
	Configs Configs
	Uploads Uploads
	// Capture is read for each request.
	Capture func() Capture
	// Masks gives the masks as they are now, and a stamp that changes when they do.
	Masks func(context.Context) (Masker, string, error)
	// Room bounds what programs send.
	Room *Room
	// ContentDays is how long content is kept, FactsDays how long facts are, and MaxMedia the most bytes of a file; 0 while the settings cannot be
	// read, and then nothing is taken.
	ContentDays, FactsDays func() int
	MaxMedia               func() int64
	// Dropped counts the scores of users on traces that are not theirs, or not there.
	Dropped atomic.Int64
}

// Register adds the routes. An application sends its user's records from a page, so they are open to the listed
// origins. The handlers bind what a user sends to that user.
func (h *Handlers) Register(rt *authz.Router) {
	rule := authz.Rule{Permission: scope, AllowUser: true, UserScope: scope}
	// A run sends the spans of its own work with its own credential. They are its user's, so they stand in one trace with
	// what Huginn writes of its calls.
	spans := rule
	spans.Run = true
	rt.Handle("POST /saga/v1/spans", h.postSpans, spans, httpx.OtherOrigins(), httpx.Rate("saga.spans", spansAMinute))
	// The same count as /spans: a second way in gives nobody more.
	rt.Handle("POST /saga/v1/otlp/v1/traces", h.postOTLP, spans, httpx.OtherOrigins(), httpx.Rate("saga.spans", spansAMinute))
	rt.Handle("POST /saga/v1/scores", h.postScores, rule, httpx.OtherOrigins(), httpx.Rate("saga.scores", scoresAMinute))
	// No AllowUser and no scope of a user: only a member's role opens it.
	rt.Handle("DELETE /saga/v1/scores/{id}", h.deleteScore, authz.Rule{Permission: "saga.scores.write"})
	rt.Handle("POST /saga/v1/media", h.postMedia, rule, httpx.OtherOrigins(), httpx.Rate("saga.media", mediaAMinute))
}

// noSettings is the answer while the settings cannot be read: they are an entry of the cache.
func noSettings() error { return errs.New("cache_unavailable") }

// storeFailed is the answer when a store fails. Its own words can hold values, so they go nowhere.
func storeFailed(ctx context.Context, store string, err error) error {
	if errors.Is(err, context.Canceled) {
		return err
	}
	logx.Event(ctx, "ingest.store_failed", logx.ErrorKind(logx.Word("store")))
	return errs.New("store_unavailable", map[string]any{"store": store})
}

// level is what is kept of what a program sends. Only the base level counts.
func (h *Handlers) keepsContent() bool {
	return domain.Level(h.Capture().Base, nil, "", "") == domain.LevelContent
}

var errTooLarge = errors.New("ingest: the body is too large")

// capped gives at most left bytes and then fails, so that nothing after them is read.
type capped struct {
	r    io.Reader
	left int64
	over bool
	// broken is set when the reader failed before its end. Go 1.27.0 takes io.ErrUnexpectedEOF after a JSON text for the end.
	broken bool
}

func (c *capped) Read(p []byte) (int, error) {
	if c.left <= 0 {
		var one [1]byte
		if n, err := c.r.Read(one[:]); n == 0 {
			return 0, err
		}
		c.over = true
		return 0, errTooLarge
	}
	n, err := c.r.Read(p[:min(int64(len(p)), c.left)])
	c.left -= int64(n)
	c.broken = c.broken || err != nil && !errors.Is(err, io.EOF)
	return n, err
}

// readList reads a body of the form {"<field>": [...]} and gives each element to each as it comes. It stops at the
// first byte or element that is one too many, before the rest is read.
func readList(r *http.Request, field string, most int, maxBytes int64, each func(i int, raw json.RawMessage) error) error {
	tooLarge := errs.New("invalid_request", map[string]any{"max_bytes": maxBytes})
	if r.ContentLength > maxBytes {
		return tooLarge
	}
	body := &capped{r: r.Body, left: maxBytes}
	wrong := func(err error) error {
		if body.over {
			return tooLarge
		}
		return err
	}
	d := json.NewDecoder(body)
	for _, want := range []json.Token{json.Delim('{'), field, json.Delim('[')} {
		if t, err := d.Token(); err != nil || t != want {
			return wrong(httpx.Invalid(field))
		}
	}
	n := 0
	for ; d.More(); n++ {
		if n == most {
			return errs.New("invalid_request", map[string]any{"field": field, "max": most})
		}
		var raw json.RawMessage
		if err := d.Decode(&raw); err != nil || !utf8.Valid(raw) {
			return wrong(errs.New("invalid_request"))
		}
		if err := each(n, raw); err != nil {
			return err
		}
	}
	for _, want := range []json.Token{json.Delim(']'), json.Delim('}')} {
		if t, err := d.Token(); err != nil || t != want {
			return wrong(errs.New("invalid_request"))
		}
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return wrong(errs.New("invalid_request"))
	}
	if n == 0 {
		return httpx.Invalid(field)
	}
	return nil
}

var fieldName = regexp.MustCompile(`^[A-Za-z_]{1,32}$`)

// known refuses a record with a field that is not one of the list, byte for byte.
func known(raw json.RawMessage, fields map[string]bool) error {
	var got map[string]json.RawMessage
	if json.Unmarshal(raw, &got) != nil || got == nil {
		return &domain.Invalid{Field: "record", Rule: "form"}
	}
	for name := range got {
		if !fields[name] {
			if !fieldName.MatchString(name) {
				name = "record"
			}
			return &domain.Invalid{Field: name, Rule: "unknown"}
		}
	}
	return nil
}

// refusal says which record of a list breaks which rule. It holds nothing of the record.
func refusal(code string, index int, err error) error {
	var wrong *domain.Invalid
	if !errors.As(err, &wrong) {
		return err
	}
	return errs.New(code, map[string]any{"index": index, "field": wrong.Field, "rule": wrong.Rule})
}
