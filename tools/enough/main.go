// Command enough makes internal/evals/enough.json: how often a comparison on so many cases ends as better when the second
// version is better by so much. Run it from the root of the repository: go run ./tools/enough > internal/evals/enough.json
package main

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
	"os"

	"github.com/iRavenIO/saga/internal/evals/chance"
)

// runs is how many comparisons are played for each number of the table.
const runs = 20_000

// spread is how much the cases differ in difficulty: the standard deviation of the log odds of a good answer.
const spread = 1.0

type row struct {
	Cases int `json:"cases"`
	Tries int `json:"tries"`
	// From7To9 and From6To8 are the share that ends as better when the share of good answers rises so far, in tenths.
	From7To9 float64 `json:"from_7_to_9"`
	From6To8 float64 `json:"from_6_to_8"`
}

func good(z, middle float64) float64 { return 1 / (1 + math.Exp(-middle-spread*z)) }

// middleOf finds the log odds of the middle case for which this share of all answers is good.
func middleOf(share float64) float64 {
	low, high := -10.0, 10.0
	for range 60 {
		middle, sum, all := (low+high)/2, 0.0, 0.0
		for z := -6.0; z <= 6; z += 0.01 {
			w := math.Exp(-z * z / 2)
			sum, all = sum+w*good(z, middle), all+w
		}
		if sum/all < share {
			low = middle
		} else {
			high = middle
		}
	}
	return (low + high) / 2
}

// table gives the shares by the size of the differences and their sum, each worked out once. The rule of the comparison
// draws above twenty cases; here every way is counted, which is what the draws come near to.
type table map[[3]int]bool

func (t table) reached(ones, twos, sum int) bool {
	key := [3]int{ones, twos, sum}
	if known, there := t[key]; there {
		return known
	}
	n := ones + 2*twos
	ways := make([]float64, 2*n+1)
	ways[n] = 1
	step := func(by int) {
		next := make([]float64, len(ways))
		for i, w := range ways {
			if w != 0 {
				next[i+by] += w / 2
				next[i-by] += w / 2
			}
		}
		ways = next
	}
	for range ones {
		step(1)
	}
	for range twos {
		step(2)
	}
	share := 0.0
	for i, w := range ways {
		if i-n >= sum || i-n <= -sum {
			share += w
		}
	}
	t[key] = share <= 1/float64(chance.Bar(1))*(1+1e-12)
	return t[key]
}

func share(cases, tries int, from, to float64) float64 {
	r := rand.New(rand.NewPCG(uint64(cases*10+tries), uint64(from*10)))
	before, after := middleOf(from), middleOf(to)
	known, better := table{}, 0
	for range runs {
		var size [3]int
		sum := 0
		for range cases {
			z, d := r.NormFloat64(), 0
			for range tries {
				if r.Float64() < good(z, after) {
					d++
				}
				if r.Float64() < good(z, before) {
					d--
				}
			}
			sum += d
			size[max(d, -d)]++
		}
		if sum > 0 && known.reached(size[1], size[2], sum) {
			better++
		}
	}
	return math.Round(1000*float64(better)/runs) / 1000
}

func rows() []row {
	var out []row
	for _, cases := range []int{6, 10, 20, 30, 60, 100} {
		for _, tries := range []int{1, 2} {
			out = append(out, row{cases, tries, share(cases, tries, 0.7, 0.9), share(cases, tries, 0.6, 0.8)})
		}
	}
	return out
}

func text() []byte {
	b, _ := json.MarshalIndent(rows(), "", "  ") // plain numbers always have a form
	return append(b, '\n')
}

func main() {
	if _, err := os.Stdout.Write(text()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
