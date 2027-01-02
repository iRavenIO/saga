// Package saga holds what the product declares at its root: its settings and its migrations.
package saga

import (
	"embed"

	"github.com/iRavenIO/odin/pkg/settings"
	"github.com/iRavenIO/vor/tell"
)

// Migrations is here because an embedded folder must lie below the file that embeds it.
//
//go:embed migrations/*.sql migrations/clickhouse/*.sql
var Migrations embed.FS

// GrafanaPassword is the secret setting with the password of the ClickHouse user for Grafana.
const GrafanaPassword = "saga.grafana.clickhouse_password"

// Settings declares the settings of Saga.
func Settings() *settings.Set {
	number := func(name string, def int, low, high float64) settings.Def {
		d := settings.Def{Name: name, Type: "number", Default: def, Min: &low, WriteRole: "admin"}
		if high > 0 {
			d.Max = &high
		}
		return d
	}
	return settings.Declare("saga", []settings.Def{
		// Empty until the installer has asked: there is no default level.
		{Name: "saga.capture", Type: "text", Default: "", Allowed: []string{"", "facts", "content"}, WriteRole: "admin"},
		{Name: "saga.capture.names", Type: "list", Default: []string{}, WriteRole: "admin"},
		// A record is one message of the queue, at most 1 MiB, and holds both sides and the facts. 384 KB and the
		// 4 KB margin for each side are 776 KB, which leaves a quarter of the message for the facts and for what
		// writing a JSON body as a JSON string adds.
		number("saga.content.max_kb", 256, 16, 384),
		number("saga.media.max_mb", 64, 1, 1024),
		number("saga.keep.content_days", 90, 1, 3650),
		// At least content_days, which no declaration can say: the writer of rows takes the larger one.
		number("saga.keep.facts_days", 400, 1, 0),
		number("saga.share.hours", 24, 1, 168),
		{Name: "saga.evals.key", Type: "secret", WriteRole: "admin"},
		number("saga.evals.parallel", 4, 1, 64),
		// The tag of a call in a run that a delivery from outside started. While it is empty nobody is told of an item made from a
		// trace whether it came from outside.
		{Name: "saga.evals.outside_tag", Type: "text", Default: "", WriteRole: "admin"},
		// How many records may wait for the ledger before an act that needs one is refused.
		number("saga.ledger.waiting", tell.Most, 1000, 1_000_000),
		{Name: "saga.grafana.enabled", Type: "bool", Default: false, WriteRole: "admin"},
		{Name: GrafanaPassword, Type: "secret", WriteRole: "owner"},
	}).
		// Traces live in the trace store, media in the object store.
		Needs("trace_store", "object_store")
}
