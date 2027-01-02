package saga

import (
	"testing"

	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/stretchr/testify/require"
)

// The settings, written out here and not read from the code.
func TestSettings_MatchSpec(t *testing.T) {
	n := func(v float64) *float64 { return &v }
	want := map[string]settings.Def{}
	add := func(name, kind string, def any, low, high *float64) {
		want[name] = settings.Def{Name: name, Type: kind, Default: def, Min: low, Max: high, WriteRole: "admin"}
	}
	add("saga.capture", "text", "", nil, nil)
	add("saga.capture.names", "list", []string{}, nil, nil)
	add("saga.content.max_kb", "number", 256, n(16), n(384))
	add("saga.media.max_mb", "number", 64, n(1), n(1024))
	add("saga.keep.content_days", "number", 90, n(1), n(3650))
	add("saga.keep.facts_days", "number", 400, n(1), nil)
	add("saga.share.hours", "number", 24, n(1), n(168))
	add("saga.evals.key", "secret", nil, nil, nil)
	add("saga.evals.parallel", "number", 4, n(1), n(64))
	add("saga.evals.outside_tag", "text", "", nil, nil)
	add("saga.ledger.waiting", "number", 100000, n(1000), n(1000000))
	add("saga.grafana.enabled", "bool", false, nil, nil)
	add("saga.grafana.clickhouse_password", "secret", nil, nil, nil)
	capture := want["saga.capture"]
	capture.Allowed = []string{"", "facts", "content"}
	want[capture.Name] = capture
	password := want["saga.grafana.clickhouse_password"]
	password.WriteRole = "owner"
	want[password.Name] = password

	for _, resource := range []string{"trace_store", "object_store"} {
		for _, d := range settings.Resource(resource) {
			want[d.Name] = d
		}
	}
	require.Equal(t, want, Settings().Defs())
}
