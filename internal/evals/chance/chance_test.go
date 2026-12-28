package chance

import (
	"fmt"
	"math"
	"math/big"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/require"
)

// of makes a case for each number.
func of(sums ...float64) []Case {
	out := make([]Case, len(sums))
	for i, s := range sums {
		out[i] = Case{s, 1}
	}
	return out
}

func times(n int, sum float64) []Case {
	out := make([]Case, n)
	for i := range out {
		out[i] = Case{sum, 1}
	}
	return out
}

// The numbers here come from tables and from counting by hand, not from this package.
func TestTest_KnownNumbers(t *testing.T) {
	for name, c := range map[string]struct {
		cases    []Case
		hits, of int64
	}{
		"six of one sign":                      {times(6, 1), 2, 64},
		"five of one sign":                     {times(5, -1), 2, 32},
		"nine to one":                          {append(times(9, 1), times(1, -1)...), 22, 1024}, // twice 1 + 10
		"equal ones say nothing":               {append(times(6, 1), times(10, 0)...), 2, 64},
		"as many up as down":                   {of(1, -1, 1, -1), 16, 16},
		"none":                                 {nil, 1, 1},
		"ranks 1 to 10, 8 on the smaller side": {of(1, 2, 3, 4, 5, 6, 7, -8, 9, 10), 50, 1024}, // the bound of Wilcoxon's table at 5%
		"ranks 1 to 10, 9 on the smaller side": {of(1, 2, 3, 4, 5, 6, 7, 8, -9, 10), 66, 1024},
		"ranks 1 to 6, 1 on the smaller side":  {of(-1, 2, 3, 4, 5, 6), 4, 64},
		"twenty of one sign":                   {times(20, 0.25), 2, 1 << 20},
	} {
		s, _ := Test(c.cases, nil)
		require.Equal(t, Share{c.hits, c.of}, s, name)
	}
}

// Thirds and tenths have no exact place among the binary numbers. Equal sums stay equal all the same.
func TestTest_FractionsAreCountedWhole(t *testing.T) {
	// 1/3 + 1/3 + 1/3 against 1: the ways with a sum of at least 2/3 are those of 1, 1, 1 and 3 with at least 2.
	cases := []Case{{1, 3}, {1, 3}, {-1, 3}, {1, 1}}
	count := int64(0)
	for w := range 16 {
		sum := 0
		for i, v := range []int{1, 1, 1, 3} {
			if w>>i&1 == 1 {
				v = -v
			}
			sum += v
		}
		if sum >= 4 || sum <= -4 {
			count++
		}
	}
	s, _ := Test(cases, nil)
	require.Equal(t, Share{count, 16}, s)

	// 0.1 + 0.2 and 0.3 differ in the last place.
	s, _ = Test(of(0.1, 0.2, -0.3, 0.6), nil)
	whole, _ := Test(of(1, 2, -3, 6), nil)
	require.Equal(t, whole, s)
}

func TestZero(t *testing.T) {
	a, b := 0.1, 0.2
	require.NotZero(t, a+b-0.3)
	require.Zero(t, Zero(a+b-0.3, 0.6))
	require.Equal(t, 1e-6, Zero(1e-6, 0.6))
}

// A common step that no whole number can count any more is not taken.
func TestTest_ManySizesOfCases(t *testing.T) {
	var cases []Case
	for _, over := range []int64{999983, 999979, 999961, 999959, 999953, 999931, 999917} {
		cases = append(cases, Case{float64(over), over})
	}
	s, _ := Test(cases, nil)
	require.Equal(t, Share{2, 128}, s)
}

// Above twenty cases the share is drawn. It is near the exact one, never zero, and the same on each call.
func TestTest_Drawn(t *testing.T) {
	exact := new(big.Rat)
	for k := int64(0); k <= 6; k++ {
		exact.Add(exact, new(big.Rat).SetFrac(new(big.Int).Binomial(24, k), new(big.Int).Lsh(big.NewInt(1), 23)))
	}
	want, _ := exact.Float64()
	cases := append(times(18, 1), times(6, -1)...)
	s, m := Test(cases, []string{"exp_a", "exp_b"})
	require.Equal(t, 24, m)
	require.EqualValues(t, 200_001, s.Of)
	got := float64(s.Hits) / float64(s.Of)
	require.InDelta(t, want, got, 5*math.Sqrt(want*(1-want)/200_000))
	again, _ := Test(cases, []string{"exp_a", "exp_b"})
	require.Equal(t, s, again)
	other, _ := Test(cases, []string{"exp_a", "exp_c"})
	require.NotEqual(t, s, other, "the names are the seed")
	s, _ = Test(times(60, 1), nil)
	require.Equal(t, Share{1, 200_001}, s)
}

func TestNeededAndBar(t *testing.T) {
	for look, want := range map[int64][2]int64{1: {20, 6}, 2: {40, 7}, 3: {120, 8}, 4: {240, 9}} {
		require.Equal(t, want, [2]int64{Bar(look), int64(Needed(Bar(look)))}, "look %d", look)
	}
}

// Two equal versions are called different at most as often as the bar allows, and one and a half in a hundred more for the
// chance in this test. The rule that the higher average wins is wrong nearly every time.
func TestJudge_EqualVersions(t *testing.T) {
	const runs = 2000
	r := rand.New(rand.NewPCG(7, 11))
	for name, score := range map[string]func(hard float64) float64{
		"yes or no": func(hard float64) float64 {
			if r.Float64() < hard {
				return 0
			}
			return 1
		},
		"numeric": func(hard float64) float64 { return math.Exp(r.NormFloat64()) - hard },
	} {
		called, higher := 0, 0
		for run := range runs {
			list, sum := make([]Case, 18), 0.0
			for i := range list {
				hard := r.Float64()
				list[i] = Case{score(hard) - score(hard), 1}
				sum += list[i].Sum
			}
			if got := Judge(Asked{Cases: list, OneIn: 20, Source: FromCheck, Seed: []string{name, fmt.Sprint(run)}}); got.Result == Better || got.Result == Worse {
				called++
			}
			if sum != 0 {
				higher++
			}
		}
		t.Logf("%s: %d of %d equal versions called better or worse; the higher average calls %d", name, called, runs, higher)
		require.LessOrEqual(t, called, runs*65/1000, name)
		require.Greater(t, called, 0, name)
	}
}

func TestJudge_Words(t *testing.T) {
	nine := append(append(times(9, 1), times(1, -1)...), times(10, 0)...)
	const equal = " If both were equally good, a result this far to one side or the other would come up about 1 time in 47."
	const noProof = "This is not a proof. Whoever compares often enough will see 'looks better' by chance."
	for name, c := range map[string]struct {
		asked     Asked
		result    string
		sentences []string
	}{
		"better": {Asked{Cases: nine, Source: FromCheck}, Better,
			[]string{"Looks better. The second version scored higher on 9 cases, lower on 1 and the same on 10." + equal, noProof}},
		"lower is better": {Asked{Cases: nine, Source: FromCheck, LowerIsBetter: true}, Worse,
			[]string{"Looks worse. The second version scored higher on 9 cases, lower on 1 and the same on 10." + equal, "For this score lower is better.", noProof}},
		"a judge": {Asked{Cases: nine, Source: FromUncheckedJudge}, Better,
			[]string{"Looks better by an unchecked judge. The second version scored higher on 9 cases, lower on 1 and the same on 10." + equal, noProof}},
		"too few differ": {Asked{Cases: append(times(4, 1), times(8, 0)...), Source: FromCheck}, TooFew,
			[]string{"Too few cases to say. The versions differed on 4 of 12 cases. At least 6 differing cases are needed before a result can be more than chance."}},
		"five of one sign": {Asked{Cases: times(5, 1), Source: FromCheck}, TooFew,
			[]string{"Too few cases to say. The versions differed on 5 of 5 cases. At least 6 differing cases are needed before a result can be more than chance."}},
		"not shown": {Asked{Cases: append(times(5, 1), times(3, -1)...), Source: FromCheck}, NotShown,
			[]string{"No difference shown. This does not mean they are equal: with 8 differing cases only a large difference can be seen."}},
		"not shown with many": {Asked{Cases: append(times(20, 1), times(20, -1)...), Source: FromCheck}, NotShown,
			[]string{"No difference shown. This does not mean they are equal: a difference that is small for 40 differing cases is not seen."}},
		"one in ten left out": {Asked{Cases: times(9, 1), Failed: 1, Source: FromCheck}, Better,
			[]string{"Looks better. The second version scored higher on 9 cases, lower on 0 and the same on 0. If both were equally good, a result this far to one side or the other would come up about 1 time in 256.",
				noProof, "1 of 10 cases was left out because a call failed or an item could not be read. Continuing the experiments tries failed calls again."}},
		"one side ran more": {Asked{Cases: times(5, 0), OneSided: 1, OldText: true, Source: FromUncheckedJudge}, TooFew,
			[]string{"Too few cases to say. The versions differed on 0 of 5 cases. At least 6 differing cases are needed before a result can be more than chance.",
				"1 item was run by one side only and left aside.",
				"The judge read the system text that stands in the items, which favours answers that follow it. Do not decide by this result."}},
		"more left out": {Asked{Cases: times(16, 1), Failed: 1, Unjudged: 1, Source: FromCheck}, TooFew,
			[]string{"Too few cases to say. 2 of 18 cases were left out, which is more than 1 in 10.", "1 of 18 cases was left out because a call failed or an item could not be read. Continuing the experiments tries failed calls again.",
				"1 of 18 cases was left out because the judge gave no score."}},
		"one case decides": {Asked{Cases: of(100, 1, 1, -1, -1, 1, 1), Source: FromCheck, Numeric: true, WorstSeen: true}, NotShown,
			[]string{"No difference shown. This does not mean they are equal: with 7 differing cases only a large difference can be seen.",
				"One case carries more than half of the difference.",
				"The score has no bound on its bad side, so a case without an answer counts as the worst score seen in these experiments."}},
	} {
		c.asked.OneIn = 20
		got := Judge(c.asked)
		require.Equal(t, c.result, got.Result, name)
		require.Equal(t, c.sentences, got.Sentences, name)
		if c.asked.Source != FromCheck {
			require.NotContains(t, fmt.Sprint(got.Sentences), "roved")
		}
	}
	// Six of one sign are enough at the first look and too few at the second.
	require.Equal(t, Better, Judge(Asked{Cases: times(6, 1), OneIn: Bar(1)}).Result)
	require.Equal(t, TooFew, Judge(Asked{Cases: times(6, 1), OneIn: Bar(2)}).Result)
	// A result that misses the bar by little is not written as if it reached it: 7 to 1 is 18 of 256, 1 in 14.2.
	got := Judge(Asked{Cases: append(times(7, 1), times(1, -1)...), OneIn: 20})
	require.Equal(t, []any{NotShown, int64(14), 7, 1, 0}, []any{got.Result, got.OneIn, got.Higher, got.Lower, got.Same})
}
