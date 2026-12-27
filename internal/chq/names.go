package chq

import (
	"strings"

	"github.com/iRavenIO/odin/pkg/instance"
)

// Statement puts the databases of an installation into a statement, in which {saga}, {huginn} and {odin} stand for them.
// Values are never in the text of a statement, so none of them is changed. Without a name the braces stay, and the store
// refuses the statement.
func Statement(in instance.Name, text string) string {
	if in.Check() != nil {
		return text
	}
	return strings.NewReplacer("{saga}", in.Database("saga"), "{huginn}", in.Database("huginn"), "{odin}", in.Database("odin")).Replace(text)
}

// GrafanaUser is the read-only user of the trace store for Grafana, which migrations/clickhouse/0002_users.sql makes.
// Users belong to the whole server, so it has the name of the installation too.
func GrafanaUser(in instance.Name) string { return Statement(in, "{odin}_grafana") }
