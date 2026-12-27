package evals

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/errs"
	"github.com/iRavenIO/odin/pkg/httpx"
	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/testkit"
	"github.com/iRavenIO/saga/internal/store"
)

// Without Huginn, or when nobody knows whether it is on, no judge and no experiment does anything. The stores are missing
// here, so whatever asks one of them ends the test.
func TestHuginnOff_JudgesAndExperimentsRest(t *testing.T) {
	authz.RegisterRole("evals-of-the-test", "saga.evals.write", "saga.config.read", "saga.content.read", "saga.traces.read")
	unknown := errs.New("cache_unavailable")
	for name, c := range map[string]struct {
		err    error
		status int
	}{"off": {nil, 404}, "not known": {unknown, 503}} {
		t.Run(name, func(t *testing.T) {
			clk := testkit.Clock(time.Now())
			kept := testkit.Cache(clk)
			i := testkit.NewIssuer(t, kept, clk)
			h := &Handlers{Clock: clk, Cache: kept, Kept: func() bool { return true }, Parallel: func() int { return 1 },
				On: func(context.Context) (bool, error) { return false, c.err }}
			rt := authz.NewRouter(authz.Deps{Limits: httpx.Limits{Product: "saga", Cache: kept, Clock: clk}, BaseURL: i.Base,
				InstallState: func(context.Context) (string, error) { return "installed", nil }, Verifier: i.Verifier()})
			h.Register(rt)
			who, asked := i.Token(t, map[string]any{"role": "evals-of-the-test"}), 0
			for _, r := range rt.Routes() {
				method, path, _ := strings.Cut(r.Pattern, " ")
				prefix := "jdg"
				if strings.Contains(path, "/experiments") {
					prefix = "exp"
				} else if !strings.Contains(path, "/judges") {
					continue
				}
				asked++
				q := httptest.NewRequest(method, strings.ReplaceAll(path, "{id}", ids.New(prefix)), strings.NewReader("{}"))
				q.Header.Set("Authorization", "Bearer "+who)
				q.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				rt.Public().ServeHTTP(w, q)
				require.Equal(t, c.status, w.Code, "%s: %s", r.Pattern, w.Body)
			}
			require.Equal(t, 13, asked)

			for work, err := range map[string]error{"look": h.Look(t.Context()), "experiment": h.RunExperiment(t.Context(), "exp_1"),
				"judge": h.JudgeRound(t.Context(), store.Judge{Enabled: true, Sample: 100})} {
				require.True(t, errors.Is(err, c.err), "%s: %v", work, err)
			}
			// One that runs begins no further call.
			x := &running{h: h, e: store.Experiment{ID: "exp_1"}}
			require.Error(t, x.goesOn(t.Context()))
		})
	}
}

func TestHuginnOn_RoutesAreThere(t *testing.T) {
	h := &Handlers{On: func(context.Context) (bool, error) { return true, nil }}
	called := false
	err := h.withHuginn(func(http.ResponseWriter, *http.Request) error { called = true; return nil })(nil, httptest.NewRequest("GET", "/", nil))
	require.NoError(t, err)
	require.True(t, called)
}
