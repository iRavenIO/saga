package app

import (
	"testing"

	"github.com/iRavenIO/odin/pkg/authz"
	"github.com/stretchr/testify/require"
)

// What each role may do: owner, admin, developer, reader.
func TestRoles_MatchSpec(t *testing.T) {
	table := map[string][4]bool{
		"saga.traces.read":  {true, true, true, true},
		"saga.config.read":  {true, true, true, true},
		"saga.content.read": {true, true, true, false},
		"saga.scores.write": {true, true, true, false},
		"saga.evals.write":  {true, true, true, false},
		"saga.share":        {true, true, true, false},
		"saga.config.write": {true, true, false, false},
		"saga.export":       {true, true, false, false},
	}
	for permission, holds := range table {
		for i, role := range []string{"owner", "admin", "developer", "reader"} {
			require.Equal(t, holds[i], authz.RoleHolds(role, permission), "%s %s", role, permission)
		}
	}
}
