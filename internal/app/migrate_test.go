package app

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// Who runs the migration reads what to do when the trace store was busy for too long.
func TestMigrate_TraceStoreBusy_SaysRunAgain(t *testing.T) {
	err := notApplied(context.DeadlineExceeded)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorContains(t, err, "run again")
	require.ErrorContains(t, err, "system.mutations")
}
