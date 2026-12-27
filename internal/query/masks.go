package query

import (
	"encoding/json"
	"errors"
	"net/http"
	"slices"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/detect"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/logx"
	"github.com/iRavenIO/saga/internal/content"
	"github.com/iRavenIO/saga/internal/store"
)

// noLimit is longer than anything a body of 1 MB can be masked to.
const noLimit = 1 << 30

var detectors = []string{detect.Email, detect.Phone, detect.Card, detect.IBAN, detect.IPAddress, detect.Words,
	detect.Regex, detect.MaxChars}

type mask struct {
	ID       string          `json:"id"`
	Position int             `json:"position"`
	Detector string          `json:"detector"`
	Config   json.RawMessage `json:"config,omitempty"`
	Enabled  bool            `json:"enabled"`
	Version  int64           `json:"version"`
}

type newMask struct {
	Detector string          `json:"detector"`
	Config   json.RawMessage `json:"config"`
	Enabled  *bool           `json:"enabled"`
	Position *int            `json:"position"`
}

type patchMask struct {
	Version  *int64          `json:"version"`
	Detector *string         `json:"detector"`
	Config   json.RawMessage `json:"config"`
	Enabled  *bool           `json:"enabled"`
	Position *int            `json:"position"`
}

type tryText struct {
	Text string `json:"text"`
}

// show is a mask as this caller sees it. Its settings can be the very words it hides, so they are given only
// to a caller who may write masks.
func show(r *http.Request, m store.Mask) mask {
	out := mask{m.ID, m.Position, m.Detector, nil, m.Enabled, m.Version}
	if (authz.Rule{Permission: write}).Decide(credential.From(r.Context())) == nil {
		out.Config = json.RawMessage(m.Config)
	}
	return out
}

// decode reads a body. Of a body that is refused nothing is repeated, not even the name of a field: it is the
// caller's text.
func decode(r *http.Request, v any) error {
	err := httpx.Decode(r, v, httpx.MaxBody)
	var e *errs.Error
	if errors.As(err, &e) {
		if _, tooLarge := e.Details["max_bytes"]; !tooLarge {
			return errs.New(e.Code)
		}
	}
	return err
}

// fault turns what the store says into the answer.
func fault(err error) error {
	var known *errs.Error
	switch {
	case errors.Is(err, store.ErrNotFound):
		return errs.New("not_found")
	case errors.Is(err, store.ErrTooMany):
		return httpx.Invalid("masks")
	case errors.Is(err, store.ErrPosition):
		return httpx.Invalid("position")
	case errors.As(err, &known):
		return err
	}
	return errors.Join(errs.New("store_unavailable", map[string]any{"store": "small"}), err)
}

// config checks a detector with its settings and gives the settings as they are stored.
func config(detector string, raw json.RawMessage) (string, error) {
	if len(raw) == 0 || string(raw) == "null" {
		raw = json.RawMessage("{}")
	}
	if !slices.Contains(detectors, detector) {
		return "", httpx.Invalid("detector")
	}
	if _, err := content.Compile([]content.Mask{{Detector: detector, Config: raw}}); err != nil {
		return "", httpx.Invalid("config")
	}
	return string(raw), nil
}

func maskID(r *http.Request) (string, error) {
	id := r.PathValue("id")
	if !ids.Valid(id, "msk") {
		return "", errs.New("not_found")
	}
	return id, nil
}

func (h *Handlers) listMasks(w http.ResponseWriter, r *http.Request) error {
	list, err := h.Masks.List(r.Context())
	if err != nil {
		return fault(err)
	}
	out := make([]mask, len(list))
	for i, m := range list {
		out[i] = show(r, m)
	}
	// There are at most 50, so they are all on one page.
	return httpx.JSON(w, http.StatusOK, map[string]any{"masks": out, "next_cursor": nil})
}

func (h *Handlers) getMask(w http.ResponseWriter, r *http.Request) error {
	id, err := maskID(r)
	if err != nil {
		return err
	}
	list, err := h.Masks.List(r.Context())
	if err != nil {
		return fault(err)
	}
	i := slices.IndexFunc(list, func(m store.Mask) bool { return m.ID == id })
	if i < 0 {
		return errs.New("not_found")
	}
	return httpx.JSON(w, http.StatusOK, show(r, list[i]))
}

func (h *Handlers) createMask(w http.ResponseWriter, r *http.Request) error {
	var in newMask
	if err := decode(r, &in); err != nil {
		return err
	}
	m := store.Mask{Detector: in.Detector, Enabled: in.Enabled == nil || *in.Enabled}
	var err error
	if m.Config, err = config(in.Detector, in.Config); err != nil {
		return err
	}
	if in.Position != nil {
		if *in.Position < 1 {
			return httpx.Invalid("position")
		}
		m.Position = *in.Position
	}
	if m, err = h.Masks.Create(r.Context(), m); err != nil {
		return fault(err)
	}
	return httpx.JSON(w, http.StatusCreated, show(r, m))
}

func (h *Handlers) changeMask(w http.ResponseWriter, r *http.Request) error {
	id, err := maskID(r)
	if err != nil {
		return err
	}
	var in patchMask
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Version == nil {
		return httpx.Invalid("version")
	}
	m, err := h.Masks.Change(r.Context(), id, *in.Version, func(m *store.Mask) error {
		if in.Detector != nil {
			m.Detector = *in.Detector
		}
		if in.Enabled != nil {
			m.Enabled = *in.Enabled
		}
		if in.Position != nil {
			m.Position = *in.Position
		}
		raw := in.Config
		if raw == nil {
			raw = json.RawMessage(m.Config)
		}
		var err error
		m.Config, err = config(m.Detector, raw)
		return err
	})
	if err != nil {
		return fault(err)
	}
	return httpx.JSON(w, http.StatusOK, show(r, m))
}

func (h *Handlers) deleteMask(w http.ResponseWriter, r *http.Request) error {
	id, err := maskID(r)
	if err != nil {
		return err
	}
	if err := h.Masks.Delete(r.Context(), id); err != nil {
		return fault(err)
	}
	return httpx.NoContent(w)
}

// tryMasks answers what the writer's masks make of a text. The text is not stored and not written to any log.
func (h *Handlers) tryMasks(w http.ResponseWriter, r *http.Request) (err error) {
	var in tryText
	if err := decode(r, &in); err != nil {
		return err
	}
	masks, _, err := h.Masks.Compiled(r.Context())
	if err != nil {
		logx.Event(r.Context(), "masks.not_loaded")
		return errs.New("store_unavailable", map[string]any{"store": "small"})
	}
	// The value of a panic can hold the text, so it goes no further than this.
	defer func() {
		if recover() != nil {
			logx.Event(r.Context(), "masks.panicked", logx.ErrorKind("panic"))
			err = errs.New("internal_error")
		}
	}()
	out, _, _ := masks.Apply(in.Text, noLimit, false, false)
	return httpx.JSON(w, http.StatusOK, tryText{out})
}
