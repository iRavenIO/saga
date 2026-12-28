package main

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/saga/internal/evals/chance"
)

func TestTable_IsThatOfTheFile(t *testing.T) {
	file, err := os.ReadFile("../../internal/evals/enough.json")
	require.NoError(t, err)
	require.Equal(t, string(file), string(text()), "run go run ./tools/enough > internal/evals/enough.json")
}

// The shares that this program counts are those of the comparison.
func TestReached_AgreesWithTheComparison(t *testing.T) {
	known := table{}
	for ones := range 7 {
		for twos := range 7 {
			for up1 := range ones + 1 {
				for up2 := range twos + 1 {
					sum := 2*up1 - ones + 2*(2*up2-twos)
					if sum <= 0 {
						continue
					}
					var cases []chance.Case
					add := func(n int, d float64) {
						for range n {
							cases = append(cases, chance.Case{Sum: d, Over: 2})
						}
					}
					add(up1, 1)
					add(ones-up1, -1)
					add(up2, 2)
					add(twos-up2, -2)
					s, _ := chance.Test(cases, nil)
					require.Equal(t, s.AtMost(20), known.reached(ones, twos, sum), "%d ones, %d twos, sum %d", ones, twos, sum)
				}
			}
		}
	}
}
