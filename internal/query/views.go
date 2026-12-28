package query

import (
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	// mostName and mostFilter bound a view..
	mostName   = 200
	mostFilter = 8 << 10
)

// pageName is the page of the panel a view belongs to..
var pageName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

type view struct {
	ID     string          `json:"id"`
	Name   string          `json:"name"`
	Page   string          `json:"page"`
	Filter json.RawMessage `json:"filter"`
	Shared bool            `json:"shared"`
	Owner  string          `json:"owner"`
	// QLeftOut says that the filter has a search that the caller may not see.
	QLeftOut bool `json:"q_left_out,omitempty"`
}

type newView struct {
	Name   string          `json:"name"`
	Page   string          `json:"page"`
	Filter json.RawMessage `json:"filter"`
	Shared bool            `json:"shared"`
}

// showView is a view as this caller sees it. The words of a search are words of the content, so of another's
// view they are given only to a caller who holds saga.content.read.
func showView(r *http.Request, v store.View) (view, error) {
	out := view{ID: v.ID, Name: v.Name, Page: v.Page, Filter: json.RawMessage(v.Filter), Shared: v.Shared, Owner: v.Owner}
	if v.Owner == person(r) || mayReadContent(r) {
		return out, nil
	}
	var f domain.Filter
	err := json.Unmarshal(out.Filter, &f)
	if err == nil && f.Q != "" {
		f.Q, out.QLeftOut = "", true
		out.Filter, err = json.Marshal(f)
	}
	// What cannot be read is not given.
	if err != nil {
		return view{}, errs.New("internal_error")
	}
	return out, nil
}

// person is who a view belongs to: the user of the caller, or the key when it acts for nobody.
func person(r *http.Request) string {
	c := credential.From(r.Context())
	if c.User != "" {
		return c.User
	}
	return c.Key
}

// savedFilter checks a filter and gives it in the one form it is stored in.
func savedFilter(raw json.RawMessage) (string, error) {
	if len(raw) == 0 || len(raw) > mostFilter {
		return "", httpx.Invalid("filter")
	}
	var f domain.Filter
	d := json.NewDecoder(strings.NewReader(string(raw)))
	d.DisallowUnknownFields()
	if d.Decode(&f) != nil || f.Check() != "" {
		return "", httpx.Invalid("filter")
	}
	out, err := json.Marshal(f)
	if err != nil {
		return "", httpx.Invalid("filter")
	}
	return string(out), nil
}

func viewID(r *http.Request) (string, error) {
	id := r.PathValue("id")
	if !ids.Valid(id, "viw") {
		return "", errs.New("not_found")
	}
	return id, nil
}

func viewFault(err error) error {
	if errors.Is(err, store.ErrNoView) {
		return errs.New("not_found")
	}
	if errors.Is(err, store.ErrTooManyViews) {
		return httpx.Invalid("views")
	}
	return fault(err)
}

func (h *Handlers) listViews(w http.ResponseWriter, r *http.Request) error {
	page, err := httpx.ReadPage(r)
	if err != nil {
		return err
	}
	var c cursor
	if page.Cursor != "" {
		if err := httpx.DecodeCursor(page.Cursor, &c); err != nil {
			return err
		}
		if !ids.Valid(c.I, "viw") {
			return httpx.Invalid("cursor")
		}
	}
	list, err := h.Views.List(r.Context(), person(r), c.T, c.I, page.Limit+1)
	if err != nil {
		return viewFault(err)
	}
	var more *string
	if len(list) > page.Limit {
		list = list[:page.Limit]
		last := list[len(list)-1]
		s := httpx.EncodeCursor(cursor{last.CreatedAt, last.ID})
		more = &s
	}
	out := make([]view, len(list))
	for i, v := range list {
		if out[i], err = showView(r, v); err != nil {
			return err
		}
	}
	return httpx.JSON(w, http.StatusOK, map[string]any{"views": out, "next_cursor": more})
}

func (h *Handlers) getView(w http.ResponseWriter, r *http.Request) error {
	id, err := viewID(r)
	if err != nil {
		return err
	}
	v, err := h.Views.Get(r.Context(), person(r), id)
	if err != nil {
		return viewFault(err)
	}
	out, err := showView(r, v)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusOK, out)
}

func (h *Handlers) createView(w http.ResponseWriter, r *http.Request) error {
	if id, ok := once.Found(r.Context()); ok {
		v, err := h.Views.Get(r.Context(), person(r), id)
		if err != nil {
			return viewFault(err)
		}
		out, err := showView(r, v)
		if err != nil {
			return err
		}
		return httpx.JSON(w, http.StatusCreated, out)
	}
	var in newView
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Name == "" || utf8.RuneCountInString(in.Name) > mostName {
		return httpx.Invalid("name")
	}
	if !pageName.MatchString(in.Page) {
		return httpx.Invalid("page")
	}
	filter, err := savedFilter(in.Filter)
	if err != nil {
		return err
	}
	v, err := h.Views.Create(r.Context(),
		store.View{Name: in.Name, Page: in.Page, Filter: filter, Shared: in.Shared, Owner: person(r)})
	if err != nil {
		return viewFault(err)
	}
	out, err := showView(r, v)
	if err != nil {
		return err
	}
	return httpx.JSON(w, http.StatusCreated, out)
}

// deleteView removes the caller's own view. A shared view of another is refused; one that the caller may not
// see is answered as one that does not exist.
func (h *Handlers) deleteView(w http.ResponseWriter, r *http.Request) error {
	id, err := viewID(r)
	if err != nil {
		return err
	}
	who := person(r)
	v, err := h.Views.Get(r.Context(), who, id)
	if err != nil {
		return viewFault(err)
	}
	if v.Owner != who {
		return errs.New("forbidden")
	}
	if err := h.Views.Delete(r.Context(), who, id); err != nil {
		return viewFault(err)
	}
	return httpx.NoContent(w)
}
