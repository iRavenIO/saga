package query

import (
	"net/http"
	"time"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
)

const (
	// defaultRange is the range of a list that names none.
	defaultRange = 24 * time.Hour
	// defaultDays is the longest range while saga.keep.facts_days cannot be read; it is the setting's default.
	defaultDays = 400
	// mostSessionTraces is the most traces the page of one session holds.
	mostSessionTraces = 1000
)

// cursor is the sort key of the last row of a page. It comes back from the caller and is trusted no more than
// any other input.
type cursor struct {
	T int64  `json:"t"`
	I string `json:"i"`
}

func readCursor(s string) (*chq.After, error) {
	if s == "" {
		return nil, nil
	}
	var c cursor
	if err := httpx.DecodeCursor(s, &c); err != nil {
		return nil, err
	}
	// The bound is the year 2200 in milliseconds.
	if c.T < 0 || c.T > 7_258_118_400_000 || c.I == "" || len(c.I) > 256 {
		return nil, httpx.Invalid("cursor")
	}
	return &chq.After{At: time.UnixMilli(c.T).UTC(), ID: c.I}, nil
}

// next cuts a list that was asked one row longer than a page, and makes the cursor when there is more.
func next[T any](rows []T, limit int, key func(T) (time.Time, string)) ([]T, *string) {
	if len(rows) <= limit {
		return rows, nil
	}
	at, id := key(rows[limit-1])
	c := httpx.EncodeCursor(cursor{at.UnixMilli(), id})
	return rows[:limit], &c
}

// listing reads what every list of traces, sessions and users takes: the filter with its range, and the page.
func (h *Handlers) listing(r *http.Request) (domain.Filter, *chq.After, int, error) {
	var none domain.Filter
	page, err := httpx.ReadPage(r)
	if err != nil {
		return none, nil, 0, err
	}
	after, err := readCursor(page.Cursor)
	if err != nil {
		return none, nil, 0, err
	}
	q := r.URL.Query()
	q.Del("cursor")
	q.Del("limit")
	f, field := domain.ParseFilter(q)
	// A word of the content is for search alone, which needs saga.content.read.
	if field == "" && f.Q != "" {
		field = "q"
	}
	if field != "" {
		return none, nil, 0, httpx.Invalid(field)
	}
	if field := h.bounds(&f); field != "" {
		return none, nil, 0, httpx.Invalid(field)
	}
	return f, after, page.Limit, nil
}

// bounds gives a filter the range it did not name, and the field to refuse when the range is too long.
func (h *Handlers) bounds(f *domain.Filter) string {
	if f.To.IsZero() {
		f.To = h.Clock.Now().Add(time.Millisecond)
	}
	if f.From.IsZero() {
		f.From = f.To.Add(-defaultRange)
	}
	days := int64(defaultDays)
	if h.Days != nil {
		if set := h.Days(); set > 0 {
			days = set
		}
	}
	if !f.From.Before(f.To) || f.To.Sub(f.From) > time.Duration(days)*24*time.Hour {
		return "from"
	}
	return ""
}

// mayReadContent tells whether the caller holds saga.content.read.
func mayReadContent(r *http.Request) bool {
	return authz.Rule{Permission: readContent}.Decide(credential.From(r.Context())) == nil
}

func (h *Handlers) listTraces(w http.ResponseWriter, r *http.Request) error {
	f, after, limit, err := h.listing(r)
	if err != nil {
		return err
	}
	rows, err := h.Traces.Traces(r.Context(), f, after, limit+1)
	if err != nil {
		return err
	}
	rows, more := next(rows, limit, func(t chq.Trace) (time.Time, string) { return t.FirstAt, t.Trace })
	return httpx.JSON(w, http.StatusOK, map[string]any{"traces": rows, "next_cursor": more})
}

func (h *Handlers) countTraces(w http.ResponseWriter, r *http.Request) error {
	f, _, _, err := h.listing(r)
	if err != nil {
		return err
	}
	counts, err := h.Traces.Counts(r.Context(), f)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, counts)
}

func (h *Handlers) getTrace(w http.ResponseWriter, r *http.Request) error {
	id := r.PathValue("id")
	if !domain.ValidID(id) {
		return errs.New("trace_not_found")
	}
	// span is the one name the route takes: the trace then comes with that span alone.
	query := r.URL.Query()
	only, asked := query["span"]
	query.Del("span")
	if len(query) > 0 {
		return httpx.Invalid("query")
	}
	var span string
	if asked {
		if len(only) > 1 {
			return httpx.Invalid("span")
		}
		if span = only[0]; !domain.ValidID(span) {
			return errs.New("trace_not_found")
		}
	}
	tree, err := h.Traces.Trace(r.Context(), id, span, mayReadContent(r))
	if err != nil {
		return err
	}
	if tree == nil {
		return errs.New("trace_not_found")
	}
	if tree.Content && tree.Said() {
		h.Record.Open(r.Context(), credential.From(r.Context()), id)
	}
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, tree)
}

func (h *Handlers) listSessions(w http.ResponseWriter, r *http.Request) error {
	f, after, limit, err := h.listing(r)
	if err != nil {
		return err
	}
	rows, err := h.Traces.Sessions(r.Context(), f, after, limit+1)
	if err != nil {
		return err
	}
	rows, more := next(rows, limit, func(s chq.Session) (time.Time, string) { return s.LastAt, s.Session })
	return httpx.JSON(w, http.StatusOK, map[string]any{"sessions": rows, "next_cursor": more})
}

// named is the id of a session or a user as it stands in the path.
func named(r *http.Request) (string, error) {
	id := r.PathValue("id")
	if id == "" || len(id) > 256 {
		return "", errs.New("not_found")
	}
	return id, nil
}

// getSession answers a session over everything that is kept of it.
func (h *Handlers) getSession(w http.ResponseWriter, r *http.Request) error {
	id, err := named(r)
	if err != nil {
		return err
	}
	sums, err := h.Traces.Sessions(r.Context(), domain.Filter{Session: id}, nil, 1)
	if err != nil {
		return err
	}
	if len(sums) == 0 {
		return errs.New("not_found")
	}
	traces, err := h.Traces.SessionTraces(r.Context(), id, mostSessionTraces)
	if err != nil {
		return err
	}
	out := map[string]any{"session": sums[0], "traces": traces}
	if sums[0].Traces > uint64(len(traces)) {
		out["truncated"] = true
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func (h *Handlers) listUsers(w http.ResponseWriter, r *http.Request) error {
	f, after, limit, err := h.listing(r)
	if err != nil {
		return err
	}
	rows, err := h.Traces.Users(r.Context(), f, after, limit+1)
	if err != nil {
		return err
	}
	rows, more := next(rows, limit, func(u chq.User) (time.Time, string) { return u.LastAt, u.User })
	return httpx.JSON(w, http.StatusOK, map[string]any{"users": rows, "next_cursor": more})
}

// getUser answers a user over everything that is kept of them.
func (h *Handlers) getUser(w http.ResponseWriter, r *http.Request) error {
	id, err := named(r)
	if err != nil {
		return err
	}
	rows, err := h.Traces.Users(r.Context(), domain.Filter{User: id}, nil, 1)
	if err != nil {
		return err
	}
	if len(rows) == 0 {
		return errs.New("not_found")
	}
	return httpx.JSON(w, http.StatusOK, rows[0])
}
