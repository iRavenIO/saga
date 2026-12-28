//go:build integration

package app

import (
	"context"
	"slices"
	"testing"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
)

// All products share the stream of events. The migration of Saga leaves it the subjects of the others, also of one
// that this version does not know.
func TestMigrate_SharedStreamKeepsSubjectsOfOthers(t *testing.T) {
	s := prepare(t)
	s.writeSettings(t, "")
	nc, err := nats.Connect(s.stack.Var("ODIN_QUEUE_URL"))
	require.NoError(t, err)
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	require.NoError(t, err)
	config := func(ctx context.Context) jetstream.StreamConfig {
		stream, err := js.Stream(ctx, deletedStream)
		require.NoError(t, err)
		return stream.CachedInfo().Config
	}
	known := []string{"odin.saga.>", "odin.vor.>", "odin.forseti.>", "odin.brokkr.>"}
	s.migrate(t)
	before := config(t.Context()).Subjects
	require.Subset(t, before, known)

	added := "odintest." + s.stack.Tenant + ".added.>"
	t.Cleanup(func() {
		c := config(context.Background())
		c.Subjects = before
		_, err := js.UpdateStream(context.Background(), c)
		require.NoError(t, err)
	})
	// The stream lacks a subject of its own too, so that the migration has something to change.
	c := config(t.Context())
	c.Subjects = append(slices.DeleteFunc(slices.Clone(before), func(subject string) bool { return subject == "odin.vor.>" }), added)
	_, err = js.UpdateStream(t.Context(), c)
	require.NoError(t, err)
	s.migrate(t)
	require.Subset(t, config(t.Context()).Subjects, append(known, added))
}
