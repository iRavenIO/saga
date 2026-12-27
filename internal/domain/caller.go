package domain

import (
	"slices"

	"github.com/iRavenIO/odin/pkg/credential"
)

// CountedAs says as whom a caller is counted where one caller has bounds.
func CountedAs(c credential.Caller) (who string, byKey bool) {
	if c.Key == "" || c.User != "" && !slices.Contains(c.Scopes, credential.ActForUser) {
		// A user's own key counts as the user, however many they make. A key that names a user counts as itself.
		return c.User, false
	}
	return c.Key, true
}
