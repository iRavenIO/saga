package chq

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/saga/internal/domain"
)

func TestPick_Has(t *testing.T) {
	aside := &domain.Parts{Of: 3, Take: []int{2}}
	seen := map[int]int{}
	for i := range 60 {
		group := domain.Group("dts_x", domain.GroupGiven, "", fmt.Sprint(i))
		part := domain.PartOf("dts_x", group, 3)
		seen[part]++
		require.True(t, Pick{}.Has("dts_x", group))
		require.Equal(t, part == 2, Pick{In: aside}.Has("dts_x", group))
		require.Equal(t, part != 2, Pick{Out: aside}.Has("dts_x", group))
	}
	require.Len(t, seen, 3)
	for _, p := range []Pick{{}, {In: aside}, {Out: aside}} {
		require.False(t, p.Has("dts_x", ""), "an item without a group is in no part")
	}
}
