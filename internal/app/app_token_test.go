package app

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/testkit"
)

// Another application passes only where nobody has to sign in and, with the scope its user allowed it, where it sends
// that user's records. Heimdall gives no application that scope yet.
func TestRouter_AnotherApplication(t *testing.T) {
	clk := testkit.Clock(time.Now())
	issuer := testkit.NewIssuer(t, testkit.Cache(clk), clk)
	var routes []authz.Route
	for _, service := range Services {
		p := &program{service: service}
		routes = append(routes, p.router().Routes()...)
	}
	every := []string{"openid", "huginn.call", "saga.ingest"}
	for _, r := range routes {
		every = append(every, r.Rule.Permission, r.Rule.UserScope)
	}
	every = slices.DeleteFunc(every, func(s string) bool { return s == "" })
	slices.Sort(every)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Authorization", "Bearer "+issuer.AppToken(t, map[string]any{"role": "owner"}, slices.Compact(every)...))
	var caller credential.Caller
	issuer.Verifier().Middleware(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		caller = credential.From(r.Context())
	})).ServeHTTP(httptest.NewRecorder(), req)
	require.True(t, caller.App)

	closed := 0
	sends := []string{"POST /saga/v1/spans", "POST /saga/v1/otlp/v1/traces", "POST /saga/v1/scores", "POST /saga/v1/media"}
	for _, r := range routes {
		if r.Rule.AllowAnonymous {
			continue
		}
		if slices.Contains(sends, r.Pattern) {
			require.NoError(t, r.Rule.Decide(caller), r.Pattern)
			without := caller
			without.Scopes = slices.DeleteFunc(slices.Clone(caller.Scopes), func(s string) bool { return s == "saga.ingest" })
			require.Error(t, r.Rule.Decide(without), r.Pattern)
			continue
		}
		require.Error(t, r.Rule.Decide(caller), r.Pattern)
		closed++
	}
	require.Positive(t, closed)
}
