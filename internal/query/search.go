package query

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/cache"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/queue"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

const (
	mostSearchBytes = 16 << 10
	mostWords       = 10
	defaultPage     = 50
	mostPage        = 200

	// searchesAMinute and searchesAtOnce are for one caller, over all copies of the service.
	searchesAMinute = 60
	searchesAtOnce  = 2
	// searchesInACopy is for all callers in one copy. A search runs one statement at a time, and the pool of the trace
	// store has 10 connections, so the lists always have six. It also bounds the memory of all searches of a copy at
	// the store to four times that of one statement. One caller can take half of it.
	searchesInACopy = 4
	// placeLife is longer than any search takes. It ends the place of a copy that was lost in the middle of one.
	placeLife = 2 * time.Minute
	// retrySoon is the wait in seconds that a caller is told who finds no place.
	retrySoon = 5

	cursorLife  = time.Hour
	cursorBytes = 32

	// looked is the record of a search. It is published before anything is read.
	looked = "odin.saga.content.searched"
)

// words splits a text into the words a search looks for: letters, marks and digits of any script, in lower case.
// Everything else ends a word. This is the rule of chq/words.go, by which the store cuts the texts; the store puts
// these words into the same form as the texts.
func words(q string) []string {
	var once []string
	for _, w := range strings.FieldsFunc(joiners.Replace(q), func(r rune) bool {
		return !unicode.In(r, unicode.L, unicode.M, unicode.Nd) || ofSigns(r)
	}) {
		w = strings.ToLower(w)
		if strings.ContainsFunc(w, func(r rune) bool { return unicode.In(r, unicode.L, unicode.Nd) }) && !slices.Contains(once, w) {
			once = append(once, w)
		}
	}
	return once
}

// joiners takes out the two characters that only say how letters are joined, as in Persian: a word is the same with
// and without them.
var joiners = strings.NewReplacer("\u200c", "", "\u200d", "")

// ofSigns tells of a mark that goes with a sign: the forms of emoji and what encloses a character.
func ofSigns(r rune) bool { return r >= 0xFE00 && r <= 0xFE0F || r >= 0x20D0 && r <= 0x20FF }

// search answers POST /saga/v1/search. The body is a filter with q, and cursor and limit.
func (h *Handlers) search(w http.ResponseWriter, r *http.Request) error {
	caller := credential.From(r.Context())
	// The route asks for saga.content.read. The answer lists traces as well, which has a permission of its own.
	if err := (authz.Rule{Permission: readTraces}).Decide(caller); err != nil {
		return err
	}
	var in struct {
		domain.Filter
		Cursor string `json:"cursor"`
		Limit  *int   `json:"limit"`
	}
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, mostSearchBytes))
	d.DisallowUnknownFields()
	if d.Decode(&in) != nil || r.URL.RawQuery != "" {
		return httpx.Invalid("body")
	}
	f, limit := in.Filter, defaultPage
	if in.Limit != nil {
		limit = *in.Limit
	}
	if field := f.Check(); field != "" {
		return httpx.Invalid(field)
	}
	if limit < 1 || limit > mostPage {
		return httpx.Invalid("limit")
	}
	found := words(f.Q)
	if len(found) == 0 || len(found) > mostWords {
		return httpx.Invalid("q")
	}
	if h.Kept != nil && !h.Kept() {
		return errs.New("content_not_kept")
	}
	who, _ := domain.CountedAs(caller)
	var after *chq.After
	if in.Cursor != "" {
		// The range is the one the search began with, also when the caller named none.
		at, err := h.resume(r.Context(), in.Cursor, who, in.Filter)
		if err != nil {
			return err
		}
		f.From, f.To, after = at.from(), at.to(), at.after()
	} else if field := h.bounds(&f); field != "" {
		return httpx.Invalid(field)
	}
	leave, err := h.place(r.Context(), who)
	if err != nil {
		return err
	}
	defer leave()
	// What cannot be recorded is not read.
	if err := h.record(r.Context(), caller, in.Filter); err != nil {
		return err
	}
	page, err := h.Traces.Search(r.Context(), f, found, after, limit)
	if err != nil {
		return err
	}
	var more *string
	if page.Next != nil {
		c, err := h.remember(r.Context(), who, in.Filter, f, *page.Next)
		if err != nil {
			return err
		}
		more = &c
	}
	var shown []string
	for _, t := range page.Found {
		if len(t.Hits) > 0 {
			shown = append(shown, t.Trace.Trace)
		}
	}
	h.Record.Open(r.Context(), caller, shown...)
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, map[string]any{"traces": page.Found, "next_cursor": more, "partial": page.Partial})
}

// place takes one of the places of this copy, and one of the few a caller has for searches that run at once. The
// returned function gives both back. Nobody waits for one: a request that waits is held open for nothing.
func (h *Handlers) place(ctx context.Context, who string) (func(), error) {
	if h.searching.Add(1) > searchesInACopy {
		h.searching.Add(-1)
		return nil, errs.New("rate_limited", map[string]any{"retry_after": retrySoon})
	}
	for n := range searchesAtOnce {
		key := cache.Key("saga", "searching", who, strconv.Itoa(n))
		free, err := h.Searches.SetNX(ctx, key, "1", placeLife)
		if err != nil {
			h.searching.Add(-1)
			return nil, err
		}
		if free {
			return func() {
				h.searching.Add(-1)
				ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
				defer cancel()
				// A place that cannot be given back ends with its life.
				_ = h.Searches.Del(ctx, key)
			}, nil
		}
	}
	h.searching.Add(-1)
	return nil, errs.New("rate_limited", map[string]any{"retry_after": retrySoon})
}

// doer is a caller as an event names them.
func doer(c credential.Caller) queue.Actor {
	if c.Kind == credential.Key {
		return queue.Actor{Kind: c.Kind, ID: c.Key}
	}
	return queue.Actor{Kind: c.Kind, ID: c.User}
}

// record publishes who searches, and by which filters: the names of the fields and nothing that is in them.
func (h *Handlers) record(ctx context.Context, c credential.Caller, f domain.Filter) error {
	f.Q = ""
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil {
		return err
	}
	names := slices.Sorted(maps.Keys(fields))
	if h.Events.Publish(ctx, looked, doer(c), map[string]any{"filters": append([]string{}, names...)}) != nil {
		return errs.New("queue_unavailable")
	}
	return nil
}

// mark is where a search goes on: the range it began with, the last place, and for whom and for what it is. The
// cursor is a random name of it. It is kept under the hash of that name, so neither the cursor nor the cache tells
// anything of the search.
type mark struct {
	From int64  `json:"from"`
	To   int64  `json:"to"`
	At   int64  `json:"at"`
	ID   string `json:"id"`
	// Piece is that of chq.After, in milliseconds.
	Piece int64  `json:"piece"`
	Of    string `json:"of"`
}

func (m mark) from() time.Time { return time.UnixMilli(m.From).UTC() }
func (m mark) to() time.Time   { return time.UnixMilli(m.To).UTC() }
func (m mark) after() *chq.After {
	return &chq.After{At: time.UnixMilli(m.At).UTC(), ID: m.ID, Piece: time.Duration(m.Piece) * time.Millisecond}
}

func markKey(cursor string) string {
	sum := sha256.Sum256([]byte(cursor))
	return cache.Key("saga", "search", hex.EncodeToString(sum[:]))
}

// markOf binds a cursor to its caller and its search. The cursor is the key of the sum and is not in the cache, so who
// reads the cache cannot try words against it.
func markOf(cursor, who string, asked domain.Filter) (string, error) {
	b, err := json.Marshal([]any{who, asked})
	if err != nil {
		return "", err
	}
	sum := hmac.New(sha256.New, []byte(cursor))
	sum.Write(b)
	return hex.EncodeToString(sum.Sum(nil)), nil
}

func (h *Handlers) remember(ctx context.Context, who string, asked, ranged domain.Filter, next chq.After) (string, error) {
	random := make([]byte, cursorBytes)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	c := base64.RawURLEncoding.EncodeToString(random)
	of, err := markOf(c, who, asked)
	if err != nil {
		return "", err
	}
	b, err := json.Marshal(mark{ranged.From.UnixMilli(), ranged.To.UnixMilli(), next.At.UnixMilli(), next.ID, next.Piece.Milliseconds(), of})
	if err != nil {
		return "", err
	}
	return c, h.Searches.Set(ctx, markKey(c), string(b), cursorLife)
}

// resume finds the mark of a cursor. One that has ended, of another caller or of another search is no cursor.
func (h *Handlers) resume(ctx context.Context, c, who string, asked domain.Filter) (mark, error) {
	var m mark
	if len(c) != base64.RawURLEncoding.EncodedLen(cursorBytes) {
		return m, httpx.Invalid("cursor")
	}
	kept, found, err := h.Searches.Get(ctx, markKey(c))
	if err != nil {
		return m, err
	}
	of, err := markOf(c, who, asked)
	if err != nil {
		return m, err
	}
	if !found || json.Unmarshal([]byte(kept), &m) != nil || !hmac.Equal([]byte(m.Of), []byte(of)) {
		return m, httpx.Invalid("cursor")
	}
	return m, nil
}
