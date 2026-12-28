package store

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/ids"
	"github.com/iRavenIO/odin/pkg/once"
	root "github.com/iRavenIO/saga"
)

// The keeper of odin reads and writes the table, so the migration has the text that it gives.
func TestRequestKey_TableIsThatOfTheKeeper(t *testing.T) {
	want, err := once.Tables(KeyPrefix)
	require.NoError(t, err)
	have, err := root.Migrations.ReadFile("migrations/0007_request_key.sql")
	require.NoError(t, err)
	require.Contains(t, string(have), want)
}

func TestItemWrite_SameIDsForEachRun(t *testing.T) {
	w := ItemWrite{ID: ids.New("dsw")}
	made, err := ids.Time(w.ID)
	require.NoError(t, err)
	seen := map[string]bool{}
	for i := range 1000 {
		id := w.Item(i)
		require.True(t, ids.Valid(id, "dsi"), id)
		require.Equal(t, id, ItemWrite{ID: w.ID, Version: 7, Again: true}.Item(i))
		at, err := ids.Time(id)
		require.NoError(t, err)
		require.WithinDuration(t, made, at, time.Millisecond)
		seen[id] = true
	}
	require.Len(t, seen, 1000)
	require.False(t, seen[ItemWrite{ID: ids.New("dsw")}.Item(0)])
}
