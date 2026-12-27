package app

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Only the routes an application sends its user's records to are open to scripts of other origins. No route of the panel is.
func TestRouter_OtherOrigins(t *testing.T) {
	all := 0
	var open []string
	for _, service := range Services {
		p := &program{service: service}
		for _, r := range p.router().Routes() {
			all++
			if r.OtherOrigins {
				open = append(open, r.Pattern)
			}
		}
	}
	require.Greater(t, all, len(open), "the panel's routes were looked at")
	require.ElementsMatch(t, []string{"POST /saga/v1/spans", "POST /saga/v1/otlp/v1/traces", "POST /saga/v1/scores", "POST /saga/v1/media"}, open)
}
