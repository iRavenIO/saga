package app

import (
	"strings"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/clock"
	"github.com/iRavenIO/odin/pkg/credential"
	"github.com/iRavenIO/odin/pkg/install"
)

// openFor gives the routes of the evals service that a key with these scopes passes.
func openFor(t *testing.T, scopes ...string) []string {
	t.Helper()
	p := &program{service: "evals", boot: boot{baseURL: "https://saga.test"}}
	p.install = install.NewReader(nil, clock.System{})
	var out []string
	for _, r := range p.router().Routes() {
		if r.Rule.Decide(credential.Caller{Kind: credential.Key, Key: "key_1", Scopes: scopes}) == nil {
			out = append(out, r.Pattern)
		}
	}
	return out
}

// What each narrow permission opens beside what every reader has: no more than these routes, and the description names it there.
func TestNarrowPermissions(t *testing.T) {
	doc, err := openapi3.NewLoader().LoadFromFile("../../openapi.yaml")
	require.NoError(t, err)
	wide := map[string][]string{"saga.evals.write": openFor(t, "saga.evals.write"), "saga.content.read": openFor(t, "saga.content.read", "saga.config.read")}
	for permission, c := range map[string]struct {
		beside string
		routes []string
	}{
		"saga.experiments.run": {"saga.evals.write", []string{
			"POST /saga/v1/datasets", "POST /saga/v1/datasets/{id}/items",
			"POST /saga/v1/experiments", "POST /saga/v1/experiments/{id}/stop", "POST /saga/v1/experiments/{id}/continue"}},
		"saga.evals.content": {"saga.content.read", []string{"GET /saga/v1/datasets/{id}/items", "GET /saga/v1/experiments/{id}"}},
	} {
		got := openFor(t, permission)
		require.ElementsMatch(t, c.routes, got, permission)
		require.Subset(t, wide[c.beside], got, "the wide permission opens what it did")
		for _, pattern := range got {
			method, path, _ := strings.Cut(pattern, " ")
			summary := doc.Paths.Find(path).GetOperation(method).Summary
			require.Contains(t, summary, permission, pattern)
			require.Contains(t, summary, c.beside, pattern)
		}
	}
}
