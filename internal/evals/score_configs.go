package evals

import (
	"math"
	"net/http"
	"slices"
	"unicode/utf8"

	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/once"
	"github.com/iRavenIO/saga/internal/domain"
	"github.com/iRavenIO/saga/internal/store"
)

const (
	// mostScoreName is the most characters of the name of a score, as in the route of scores.
	mostScoreName  = 60
	mostCategories = 50
)

type scoreConfig struct {
	ID          string   `json:"id"`
	Name        string   `json:"name"`
	Type        string   `json:"type"`
	Min         *float64 `json:"min"`
	Max         *float64 `json:"max"`
	Categories  []string `json:"categories"`
	Description string   `json:"description"`
	Scored      bool     `json:"scored"`
	Version     int64    `json:"version"`
}

func showConfig(c store.ScoreConfig) scoreConfig {
	return scoreConfig{c.ID, c.Name, c.Type, c.Min, c.Max, append([]string{}, c.Categories...), c.Description, c.Scored, c.Version}
}

// newConfig are the fields of a config in a body. What is not there is nil.
type newConfig struct {
	Name        *string   `json:"name"`
	Type        *string   `json:"type"`
	Min         *float64  `json:"min"`
	Max         *float64  `json:"max"`
	Categories  *[]string `json:"categories"`
	Description *string   `json:"description"`
}

type patchConfig struct {
	Version *int64 `json:"version"`
	newConfig
	// Unbounded names the bounds that are taken away.
	Unbounded []string `json:"unbounded"`
}

func (in newConfig) apply(c *store.ScoreConfig) error {
	if in.Type != nil && *in.Type != c.Type {
		c.Type, c.Min, c.Max, c.Categories = *in.Type, nil, nil, nil
	}
	set(&c.Name, in.Name)
	set(&c.Categories, in.Categories)
	set(&c.Description, in.Description)
	if in.Min != nil {
		c.Min = in.Min
	}
	if in.Max != nil {
		c.Max = in.Max
	}
	c.Categories = append([]string{}, c.Categories...)
	return checkConfig(*c)
}

func checkConfig(c store.ScoreConfig) error {
	number, category := c.Type == domain.ScoreNumber, c.Type == domain.ScoreCategory
	switch {
	// The name goes into every score, where each reader sees it.
	case !okName(c.Name, mostScoreName):
		return httpx.Invalid("name")
	case domain.HasAddress(c.Name):
		return broken("name", "address")
	case !number && !category && c.Type != domain.ScoreBoolean:
		return httpx.Invalid("type")
	case !number && c.Min != nil, c.Min != nil && math.IsInf(*c.Min, 0):
		return httpx.Invalid("min")
	case !number && c.Max != nil, c.Min != nil && c.Max != nil && *c.Min >= *c.Max:
		return httpx.Invalid("max")
	case category != (len(c.Categories) > 0), len(c.Categories) > mostCategories:
		return httpx.Invalid("categories")
	case utf8.RuneCountInString(c.Description) > mostDescription:
		return httpx.Invalid("description")
	}
	for i, v := range c.Categories {
		if !okName(v, mostScoreName) || domain.HasAddress(v) || slices.Contains(c.Categories[:i], v) {
			return httpx.Invalid("categories")
		}
	}
	return nil
}

func (h *Handlers) listConfigs(w http.ResponseWriter, r *http.Request) error {
	list, err := h.Configs.List(r.Context())
	if err != nil {
		return fault(err, "")
	}
	out := make([]scoreConfig, len(list))
	for i, c := range list {
		out[i] = showConfig(c)
	}
	return onePage(w, "score_configs", out)
}

func (h *Handlers) getConfig(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, "id", "scc")
	if err != nil {
		return err
	}
	c, err := h.Configs.Get(r.Context(), id)
	if err != nil {
		return fault(err, "")
	}
	return httpx.JSON(w, http.StatusOK, showConfig(c))
}

func (h *Handlers) createConfig(w http.ResponseWriter, r *http.Request) error {
	if id, ok := once.Found(r.Context()); ok {
		v, err := h.Configs.Get(r.Context(), id)
		if err != nil {
			return fault(err, "")
		}
		return httpx.JSON(w, http.StatusCreated, showConfig(v))
	}
	var in newConfig
	if err := decode(r, &in); err != nil {
		return err
	}
	var c store.ScoreConfig
	if err := in.apply(&c); err != nil {
		return err
	}
	c, err := h.Configs.Create(r.Context(), c)
	if err != nil {
		return fault(err, "score_configs")
	}
	return httpx.JSON(w, http.StatusCreated, showConfig(c))
}

func (h *Handlers) changeConfig(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, "id", "scc")
	if err != nil {
		return err
	}
	var in patchConfig
	if err := decode(r, &in); err != nil {
		return err
	}
	if in.Version == nil {
		return httpx.Invalid("version")
	}
	c, err := h.Configs.Change(r.Context(), id, *in.Version, func(c *store.ScoreConfig) error {
		for _, name := range in.Unbounded {
			switch name {
			case "min":
				c.Min = nil
			case "max":
				c.Max = nil
			default:
				return httpx.Invalid("unbounded")
			}
		}
		return in.apply(c)
	})
	if err != nil {
		return fault(err, "score_configs")
	}
	return httpx.JSON(w, http.StatusOK, showConfig(c))
}

func (h *Handlers) deleteConfig(w http.ResponseWriter, r *http.Request) error {
	id, err := pathID(r, "id", "scc")
	if err != nil {
		return err
	}
	if err := h.Configs.Delete(r.Context(), id); err != nil {
		return fault(err, "")
	}
	return httpx.NoContent(w)
}
