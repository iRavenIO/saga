package query

import (
	"net/http"
	"time"

	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/saga/internal/domain"
)

// mostPoints is the most points a series holds.
const mostPoints = 200

var steps = []struct {
	name string
	d    time.Duration
}{{"minute", time.Minute}, {"hour", time.Hour}, {"day", 24 * time.Hour}}

// points is the number of points of a range: one for each step of UTC that the range touches.
func points(from, to time.Time, step time.Duration) int {
	// A day of UTC begins at a whole number of days since 1970, as Truncate counts.
	return int((to.Sub(from.Truncate(step)) + step - 1) / step)
}

// stepOf gives the step of a series: the one asked for, or else the finest that gives at most 200 points. The
// second result is the field to refuse: "step" for a step that is unknown or gives more, "from" for a range
// that no step can show.
func stepOf(from, to time.Time, asked string) (time.Duration, string) {
	for _, s := range steps {
		if asked != "" && asked != s.name {
			continue
		}
		if points(from, to, s.d) <= mostPoints {
			return s.d, ""
		}
	}
	if asked != "" {
		return 0, "step"
	}
	return 0, "from"
}

func (h *Handlers) overview(w http.ResponseWriter, r *http.Request) error {
	q := r.URL.Query()
	for name, values := range q {
		if name != "from" && name != "to" && name != "step" || len(values) > 1 {
			return httpx.Invalid("query")
		}
	}
	asked := q.Get("step")
	if q.Has("step") && asked == "" {
		return httpx.Invalid("step")
	}
	q.Del("step")
	f, field := domain.ParseFilter(q)
	if field != "" {
		return httpx.Invalid(field)
	}
	if field := h.bounds(&f); field != "" {
		return httpx.Invalid(field)
	}
	step, field := stepOf(f.From, f.To, asked)
	if field != "" {
		return httpx.Invalid(field)
	}
	out, err := h.Traces.Overview(r.Context(), f.From, f.To, step)
	if err != nil {
		return err
	}
	w.Header().Set("Cache-Control", "private, no-store")
	return httpx.JSON(w, http.StatusOK, out)
}
