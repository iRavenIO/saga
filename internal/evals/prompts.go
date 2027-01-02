package evals

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/saga/internal/chq"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	mostVersions     = 200
	mostPromptConfig = 16 << 10
	// publishedFor is how long a label stays in the cache. It is written again each minute.
	publishedFor = 3 * time.Minute
)

type prompt struct {
	Name      string           `json:"name"`
	Kind      string           `json:"kind"`
	Labels    map[string]int64 `json:"labels"`
	Versions  int64            `json:"versions"`
	CreatedAt time.Time        `json:"created_at"`
}

type promptVersion struct {
	Version   int64           `json:"version"`
	Body      json.RawMessage `json:"body"`
	Variables []string        `json:"variables"`
	Config    json.RawMessage `json:"config"`
	Note      string          `json:"note"`
	MadeBy    string          `json:"made_by"`
	MadeAt    time.Time       `json:"made_at"`
}

func showPrompt(p store.Prompt) prompt {
	return prompt{p.Name, p.Kind, p.Labels, p.Versions, time.UnixMilli(p.CreatedAt).UTC()}
}

func showVersion(v store.PromptVersion) promptVersion {
	return promptVersion{v.Version, json.RawMessage(v.Body), v.Variables, json.RawMessage(v.Config), v.Note, v.MadeBy, time.UnixMilli(v.MadeAt).UTC()}
}

func promptFault(err error) error {
	if errors.Is(err, store.ErrNone) {
		return errs.New("prompt_not_found")
	}
	return fault(err, "prompts")
}

// named gives the prompt of the path.
func (h *Handlers) named(r *http.Request) (store.Prompt, error) {
	name := r.PathValue("name")
	if !domain.ValidPromptName(name) {
		return store.Prompt{}, errs.New("prompt_not_found")
	}
	p, err := h.Prompts.Get(r.Context(), name)
	return p, promptFault(err)
}

func (h *Handlers) listPrompts(w http.ResponseWriter, r *http.Request) error {
	list, err := h.Prompts.List(r.Context())
	if err != nil {
		return promptFault(err)
	}
	out := make([]prompt, len(list))
	for i, p := range list {
		out[i] = showPrompt(p)
	}
	return onePage(w, "prompts", out)
}

func (h *Handlers) createPrompt(w http.ResponseWriter, r *http.Request) error {
	if id, ok := once.Found(r.Context()); ok {
		v, err := h.Prompts.ByID(r.Context(), id)
		if err != nil {
			return promptFault(err)
		}
		return httpx.JSON(w, http.StatusCreated, showPrompt(v))
	}
	var in struct {
		Name string `json:"name"`
		Kind string `json:"kind"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	if !domain.ValidPromptName(in.Name) {
		return httpx.Invalid("name")
	}
	if in.Kind != domain.PromptText && in.Kind != domain.PromptChat {
		return httpx.Invalid("kind")
	}
	p, err := h.Prompts.Create(r.Context(), in.Name, in.Kind)
	if err != nil {
		return promptFault(err)
	}
	return httpx.JSON(w, http.StatusCreated, showPrompt(p))
}

func (h *Handlers) getPrompt(w http.ResponseWriter, r *http.Request) error {
	p, err := h.named(r)
	if err != nil {
		return err
	}
	list, err := h.Prompts.Versions(r.Context(), p.ID, mostVersions+1)
	if err != nil {
		return promptFault(err)
	}
	out := map[string]any{"prompt": showPrompt(p)}
	if len(list) > mostVersions {
		list, out["truncated"] = list[:mostVersions], true
	}
	versions := make([]promptVersion, len(list))
	for i, v := range list {
		versions[i] = showVersion(v)
	}
	out["versions"] = versions
	return httpx.JSON(w, http.StatusOK, out)
}

func (h *Handlers) addVersion(w http.ResponseWriter, r *http.Request) error {
	p, err := h.named(r)
	if err != nil {
		return err
	}
	if with, ok := once.Found(r.Context()); ok {
		v, err := h.Prompts.VersionMadeWith(r.Context(), p.ID, with)
		if err != nil {
			return promptFault(err)
		}
		h.publishLabel(r.Context(), p, store.Latest)
		return httpx.JSON(w, http.StatusCreated, showVersion(v))
	}
	var in struct {
		Body   json.RawMessage `json:"body"`
		Config json.RawMessage `json:"config"`
		Note   string          `json:"note"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	body, variables, ok := domain.PromptBody(p.Kind, in.Body)
	if !ok {
		return httpx.Invalid("body")
	}
	config := "{}"
	if len(in.Config) > 0 && string(in.Config) != "null" {
		if config = strings.TrimSpace(string(in.Config)); len(config) > mostPromptConfig || config[0] != '{' {
			return httpx.Invalid("config")
		}
	}
	if utf8.RuneCountInString(in.Note) > mostDescription {
		return httpx.Invalid("note")
	}
	v := store.PromptVersion{Body: body, Variables: variables, Config: config, Note: in.Note, MadeBy: maker(r)}
	err = h.Ledger.PromptChanged(r.Context(), p.ID, "version", func() (version int64, err error) {
		v, err = h.Prompts.AddVersion(r.Context(), p.ID, v)
		return v.Version, promptFault(err)
	})
	if err != nil {
		return err
	}
	h.publishLabel(r.Context(), p, store.Latest)
	return httpx.JSON(w, http.StatusCreated, showVersion(v))
}

// byHand gives the label of the path, which is one that a person may move.
func byHand(r *http.Request) (string, error) {
	label := r.PathValue("label")
	if !domain.ValidLabel(label) || label == store.Latest {
		return "", httpx.Invalid("label")
	}
	return label, nil
}

func (h *Handlers) setLabel(w http.ResponseWriter, r *http.Request) error {
	label, err := byHand(r)
	if err != nil {
		return err
	}
	p, err := h.named(r)
	if err != nil {
		return err
	}
	var in struct {
		Version int64 `json:"version"`
	}
	if err := decode(r, &in); err != nil {
		return err
	}
	err = h.Ledger.PromptChanged(r.Context(), p.ID, "label_set", func() (int64, error) {
		return in.Version, promptFault(h.Prompts.SetLabel(r.Context(), p.ID, label, in.Version))
	})
	if err != nil {
		return err
	}
	h.publishLabel(r.Context(), p, label)
	if p, err = h.Prompts.Get(r.Context(), p.Name); err != nil {
		return promptFault(err)
	}
	return httpx.JSON(w, http.StatusOK, showPrompt(p))
}

func (h *Handlers) dropLabel(w http.ResponseWriter, r *http.Request) error {
	label, err := byHand(r)
	if err != nil {
		return err
	}
	p, err := h.named(r)
	if err != nil {
		return err
	}
	err = h.Ledger.PromptChanged(r.Context(), p.ID, "label_removed", func() (int64, error) {
		return 0, promptFault(h.Prompts.DropLabel(r.Context(), p.ID, label))
	})
	if err != nil {
		return err
	}
	// An entry that stays, or that a reader writes just now, ends by itself.
	_ = h.Cache.Del(r.Context(), domain.PromptKey(p.Name, label))
	return httpx.NoContent(w)
}

func (h *Handlers) comparePrompt(w http.ResponseWriter, r *http.Request) error {
	// The averages are read from traces.
	if err := also(r, readTraces); err != nil {
		return err
	}
	p, err := h.named(r)
	if err != nil {
		return err
	}
	type side struct {
		Version promptVersion `json:"version"`
		Scores  []chq.Mean    `json:"scores"`
	}
	out := map[string]side{}
	for _, name := range []string{"a", "b"} {
		n, err := strconv.ParseInt(r.URL.Query().Get(name), 10, 32)
		if err != nil || n < 1 {
			return httpx.Invalid(name)
		}
		v, err := h.Prompts.Version(r.Context(), p.ID, n)
		if err != nil {
			return promptFault(err)
		}
		scores, err := h.Traces.PromptScores(r.Context(), p.Name, n)
		if err != nil {
			return err
		}
		out[name] = side{showVersion(v), scores}
	}
	return httpx.JSON(w, http.StatusOK, out)
}

// publishLabel writes what a label points at into the cache, where programs read it. When the cache does not take it, the
// next minute does.
func (h *Handlers) publishLabel(ctx context.Context, p store.Prompt, label string) {
	// Read again: another request may have moved it since.
	now, err := h.Prompts.Get(ctx, p.Name)
	if err != nil {
		return
	}
	_ = h.publish(ctx, now, label)
}

func (h *Handlers) publish(ctx context.Context, p store.Prompt, label string) error {
	version, there := p.Labels[label]
	if !there {
		return nil
	}
	v, err := h.Prompts.Version(ctx, p.ID, version)
	if err != nil {
		return err
	}
	entry, err := json.Marshal(v.Served(p.Name, p.Kind, label))
	if err != nil {
		return err
	}
	return h.Cache.Set(ctx, domain.PromptKey(p.Name, label), string(entry), publishedFor)
}

// PublishPrompts writes every label of every prompt into the cache.
func (h *Handlers) PublishPrompts(ctx context.Context) error {
	list, err := h.Prompts.List(ctx)
	if err != nil {
		return err
	}
	for _, p := range list {
		for label := range p.Labels {
			if err := h.publish(ctx, p, label); err != nil {
				return err
			}
		}
	}
	return nil
}
