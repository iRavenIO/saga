// Package chance tells whether the difference between two versions on the same cases can be chance, and says it in words.
package chance

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"slices"
	"strings"
)

const (
	// exactUpTo is up to how many differing cases every way to give them signs is counted.
	exactUpTo = 20
	// draws is how many of these ways are drawn when there are more cases.
	draws = 200_000
	// near is by which part of the larger one two sums may differ and still be equal, when they are not whole numbers.
	near = 1e-9
	// mostWhole is the most that a float64 counts in whole steps.
	mostWhole = 1 << 53
)

// Case is the difference on one case: the second version's sum of scores minus the first one's, over so many scores of
// each. It is the average over the tries and the items of the case, kept as a fraction so that equal ones stay equal.
type Case struct {
	Sum  float64
	Over int64
}

// Diff is the difference as one number.
func (c Case) Diff() float64 { return c.Sum / float64(c.Over) }

// Share is in how many of the ways that were looked at the sum is at least as far from zero as the one seen.
type Share struct{ Hits, Of int64 }

// AtMost tells whether the share is one in n or less.
func (s Share) AtMost(n int64) bool { return s.Hits*n <= s.Of }

// Zero is a sum of scores without what rounding left of it: 0.1 and 0.2 less 0.3 are nothing. size is the sum of what was
// added, each without its sign.
func Zero(sum, size float64) float64 {
	if math.Abs(sum) < near*size {
		return 0
	}
	return sum
}

// numbers gives the differences that are not zero. They are whole numbers of one common step when the scores are whole.
func numbers(cases []Case) (values []float64, whole bool) {
	common, most := int64(1), 0.0
	whole = true
	for _, c := range cases {
		if c.Sum == 0 {
			continue
		}
		if whole = whole && c.Sum == math.Trunc(c.Sum); whole {
			most = max(most, math.Abs(c.Sum))
			by := c.Over / gcd(common, c.Over)
			if whole = float64(common)*float64(by)*most*float64(len(cases)) < mostWhole; whole {
				common *= by
			}
		}
	}
	for _, c := range cases {
		v := c.Diff()
		if whole {
			v = c.Sum * float64(common/c.Over)
		}
		if v != 0 {
			values = append(values, v)
		}
	}
	return values, whole
}

func gcd(a, b int64) int64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

// sums gives the sum of the values for every way to give them signs. Bit i of the place says that value i is negative.
func sums(values []float64) []float64 {
	out := []float64{0}
	for _, v := range values {
		n := len(out)
		out = append(out, out...)
		for i := range n {
			out[i] += v
			out[n+i] -= v
		}
	}
	return out
}

// Test gives the share for these cases, and how many of them differ. seed names what is compared: the same names give the
// same draws, so that a comparison answers the same each time.
func Test(cases []Case, seed []string) (s Share, differ int) {
	values, whole := numbers(cases)
	m := len(values)
	// The seen sum is taken from the tables that the others are taken from, so that it is rounded as they are.
	tables, seen := [][]float64{}, 0.0
	size := 8
	if m <= exactUpTo {
		size = exactUpTo / 2
	}
	for part := range slices.Chunk(values, size) {
		t := sums(part)
		tables, seen = append(tables, t), seen+t[0]
	}
	seen = math.Abs(seen)
	least := seen
	if !whole {
		least = seen * (1 - near)
	}
	if m <= exactUpTo {
		for len(tables) < 2 {
			tables = append(tables, []float64{0})
		}
		for _, a := range tables[0] {
			for _, b := range tables[1] {
				if math.Abs(a+b) >= least {
					s.Hits++
				}
			}
		}
		s.Of = 1 << m
		return s, m
	}
	of := sha256.Sum256([]byte(strings.Join(seed, "\n")))
	r := rand.New(rand.NewPCG(binary.BigEndian.Uint64(of[:8]), binary.BigEndian.Uint64(of[8:16])))
	for range draws {
		sum, bits, left := 0.0, uint64(0), 0
		for _, t := range tables {
			if left == 0 {
				bits, left = r.Uint64(), 8
			}
			sum += t[bits&uint64(len(t)-1)]
			bits >>= 8
			left--
		}
		if math.Abs(sum) >= least {
			s.Hits++
		}
	}
	// The way that was seen is one of them, so the share is never zero.
	return Share{s.Hits + 1, draws + 1}, m
}

// Needed is how many differing cases it takes before all of them on one side reach a bar of one in n.
func Needed(n int64) int {
	m := 1
	for int64(1)<<m < 2*n {
		m++
	}
	return m
}

// Bar is the bar of a look at a held-out part, as one in so many. Over all looks together one in 20 is not passed by more
// than as much again.
func Bar(look int64) int64 {
	if look < 2 {
		return 20
	}
	return 20 * look * (look - 1)
}
