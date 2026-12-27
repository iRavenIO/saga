package app

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/iRavenIO/odin/pkg/credential"
)

// A key that holds saga.ingest alone, of the installation or of a user, sends records and reads nothing: no trace, no
// content, no search and no prompt. The routes without a sign-in are not opened by a key: getMedia asks for
// saga.content.read or a ticket itself, and a shared link asks for its token.
func TestRouter_KeyThatSendsReadsNothing(t *testing.T) {
	var routes []authz.Route
	for _, service := range Services {
		p := &program{service: service}
		routes = append(routes, p.router().Routes()...)
	}
	sends := []string{"POST /saga/v1/spans", "POST /saga/v1/otlp/v1/traces", "POST /saga/v1/scores", "POST /saga/v1/media"}
	for _, user := range []string{"", "usr_1"} {
		key := credential.Caller{Kind: credential.Key, User: user, Scopes: []string{"saga.ingest"}}
		closed := map[string]bool{}
		for _, r := range routes {
			switch {
			case r.Rule.AllowAnonymous:
			case slices.Contains(sends, r.Pattern):
				require.NoError(t, r.Rule.Decide(key), r.Pattern)
			default:
				require.Error(t, r.Rule.Decide(key), r.Pattern)
				closed[r.Pattern] = true
			}
		}
		for _, pattern := range []string{"GET /saga/v1/traces", "GET /saga/v1/traces/{id}", "POST /saga/v1/search",
			"GET /saga/v1/prompts/{name}", "POST /saga/v1/media/{sha256}/ticket"} {
			require.True(t, closed[pattern], pattern)
		}
	}
}
