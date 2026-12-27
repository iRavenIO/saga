package query

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

// PromptLife is how long a prompt stays in the cache without being written again. The evals service writes the labels
// every minute, so only what nobody writes any more goes: an old version, or a label that was removed.
const PromptLife = 3 * time.Minute

// readPrompt gives a program one version of a prompt: the one of a label, or the one with a number.
func (h *Handlers) readPrompt(w http.ResponseWriter, r *http.Request) error {
	name, q := r.PathValue("name"), r.URL.Query()
	label, version := "production", int64(0)
	for field, values := range q {
		if len(values) != 1 || field != "label" && field != "version" || len(q) > 1 {
			return httpx.Invalid("query")
		}
	}
	key := ""
	if q.Has("version") {
		n, err := strconv.ParseInt(q.Get("version"), 10, 32)
		if err != nil || n < 1 {
			return httpx.Invalid("version")
		}
		label, version, key = "", n, domain.VersionKey(name, n)
	} else {
		if q.Has("label") {
			label = q.Get("label")
		}
		key = domain.PromptKey(name, label)
	}
	if !domain.ValidPromptName(name) || version == 0 && !domain.ValidLabel(label) {
		return errs.New("prompt_not_found")
	}
	w.Header().Set("Cache-Control", "private, max-age=60")
	var out domain.ServedPrompt
	// The cache saves a question to the store. Without it the store answers.
	if entry, there, err := h.Published.Get(r.Context(), key); err == nil && there && json.Unmarshal([]byte(entry), &out) == nil {
		return httpx.JSON(w, http.StatusOK, out)
	}
	kind, v, err := "", store.PromptVersion{}, error(nil)
	if version > 0 {
		kind, v, err = h.Prompts.Numbered(r.Context(), name, version)
	} else {
		kind, v, err = h.Prompts.Labelled(r.Context(), name, label)
	}
	if err != nil {
		w.Header().Del("Cache-Control")
		if errors.Is(err, store.ErrNone) {
			return errs.New("prompt_not_found")
		}
		return fault(err)
	}
	out = v.Served(name, kind, label)
	if entry, err := json.Marshal(out); err == nil {
		// Only where nothing stands: a newer one that came meanwhile stays.
		_, _ = h.Published.SetNX(r.Context(), key, string(entry), PromptLife)
	}
	return httpx.JSON(w, http.StatusOK, out)
}
