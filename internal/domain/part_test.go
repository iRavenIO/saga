package domain

import (
	"encoding/json"
	"fmt"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// The file was made by another program than this one, and other programs read it.
func TestPartOf_Vectors(t *testing.T) {
	raw, err := os.ReadFile("../../testdata/parts.json")
	require.NoError(t, err)
	var file struct {
		Dataset string
		Of      int
		Groups  []struct {
			Given, Group string
			Part         int
		}
	}
	require.NoError(t, json.Unmarshal(raw, &file))
	require.Len(t, file.Groups, 20)
	require.Equal(t, 3, file.Of)
	for _, g := range file.Groups {
		require.Equal(t, g.Group, Group(file.Dataset, GroupGiven, "", g.Given))
		require.Equal(t, g.Part, PartOf(file.Dataset, g.Group, file.Of), g.Given)
	}
}

func TestPartOf_PartsAreEven(t *testing.T) {
	const groups = 3000
	var count [3]int
	for i := range groups {
		count[PartOf("dts_x", Group("dts_x", GroupSession, "usr_a", fmt.Sprint("s", i)), 3)]++
	}
	for part, n := range count {
		require.Greater(t, n, groups*30/100, "part %d", part)
		require.Less(t, n, groups*37/100, "part %d", part)
	}
}

func TestGroup_TwoPeopleWithOneNameOfASession(t *testing.T) {
	a, b := Group("dts_x", GroupSession, "usr_a", "main"), Group("dts_x", GroupSession, "usr_b", "main")
	require.NotEqual(t, a, b)
	require.NotEqual(t, a, Group("dts_y", GroupSession, "usr_a", "main"), "a group says nothing in another dataset")
	require.NotEqual(t, a, Group("dts_x", GroupTrace, "usr_a", "main"))
	require.Len(t, a, 32)
}

func TestFold(t *testing.T) {
	require.Equal(t, "caf\u00e9 is open", Fold("  Cafe\u0301\n\tIS   open "))
	require.Equal(t, Fold("CAF\u00c9"), Fold("cafe\u0301"))
	require.NotEqual(t, Fold("cafe"), Fold("caf\u00e9"))
}

func TestParts_Valid(t *testing.T) {
	for p, ok := range map[*Parts]bool{
		{2, []int{0}}: true, {10, []int{9, 0}}: true, {3, []int{0, 1, 2}}: true,
		{1, []int{0}}: false, {11, []int{0}}: false, {0, nil}: false, {3, nil}: false, {3, []int{3}}: false, {3, []int{-1}}: false, {3, []int{1, 1}}: false,
	} {
		require.Equal(t, ok, p.Valid(), "%+v", *p)
	}
	require.Equal(t, `{"of":3,"take":[0,2]}`, Parts{3, []int{2, 0}}.Text())
}

func TestParts_Against(t *testing.T) {
	held := Parts{3, []int{2}}
	for _, c := range []struct {
		p           Parts
		same, apart bool
	}{
		{Parts{3, []int{2}}, true, false},
		{Parts{6, []int{5, 2}}, true, false}, // the same groups in another cut
		{Parts{3, []int{0, 1}}, false, true},
		{Parts{3, []int{0}}, false, true},
		{Parts{6, []int{0, 1, 3, 4}}, false, true},
		{Parts{3, []int{1, 2}}, false, false},
		{Parts{6, []int{2}}, false, false}, // half of it
		{Parts{10, []int{0}}, false, false},
		{Parts{10, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}}, false, false},
	} {
		same, apart := c.p.Against(held)
		require.Equal(t, []bool{c.same, c.apart}, []bool{same, apart}, "%+v", c.p)
		same, apart = held.Against(c.p)
		require.Equal(t, []bool{c.same, c.apart}, []bool{same, apart}, "%+v the other way", c.p)
	}
}
