package app

import (
	"slices"

	"github.com/iRavenIO/odin/pkg/authz"
)

func init() {
	for role, permissions := range rolePermissions() {
		authz.RegisterRole(role, permissions...)
	}
}

// rolePermissions says what each role may do.
func rolePermissions() map[string][]string {
	reader := []string{"saga.traces.read", "saga.config.read"}
	developer := append(slices.Clone(reader), "saga.content.read", "saga.scores.write", "saga.evals.write", "saga.share")
	admin := append(slices.Clone(developer), "saga.config.write", "saga.export")
	return map[string][]string{"reader": reader, "developer": developer, "admin": admin, "owner": admin}
}
