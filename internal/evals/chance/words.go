package chance

import (
	"fmt"
	"math"
)

// The results of a comparison.
const (
	Better   = "better"
	Worse    = "worse"
	NotShown = "not_shown"
	TooFew   = "too_few"
)

// What a counted score comes from.
const (
	FromCheck          = "check"
	FromUncheckedJudge = "judge_unchecked"
)

// Asked is one question to a comparison.
type Asked struct {
	Cases []Case
	// Failed is how many cases are left out because an item of them has no answer to score, and Unjudged because one has no
	// score.
	Failed, Unjudged int
	// LowerIsBetter turns the words round.
	LowerIsBetter bool
	// OneIn is the bar.
	OneIn int64
	// Source is what the score comes from.
	Source string
	// Numeric says that one case can weigh more than another.
	Numeric bool
	// WorstSeen says that a case without an answer counts as the worst score seen, for want of a bound.
	WorstSeen bool
	// OneSided is how many items only one side ran, by the rule of its target and not by chance.
	OneSided int
	// OldText says that the judge read the system text of the items though another one was tried.
	OldText bool
	Seed    []string
}

// Result is what a comparison comes to. Higher and Lower are about the score, whichever side is good.
type Result struct {
	Result    string   `json:"result"`
	Bar       int64    `json:"bar"`
	Source    string   `json:"source"`
	Cases     int      `json:"cases"`
	Higher    int      `json:"higher"`
	Lower     int      `json:"lower"`
	Same      int      `json:"same"`
	LeftOut   int      `json:"left_out"`
	OneIn     int64    `json:"one_in"`
	Sentences []string `json:"sentences"`
}

// Judge answers the question. It is on cases that are not held out, so it proves nothing, and says so.
func Judge(a Asked) Result {
	out := Result{Bar: a.OneIn, Source: a.Source, Cases: len(a.Cases), LeftOut: a.Failed + a.Unjudged}
	sum, all, most := 0.0, 0.0, 0.0
	for _, c := range a.Cases {
		switch d := c.Diff(); {
		case d > 0:
			out.Higher++
		case d < 0:
			out.Lower++
		default:
			out.Same++
		}
		sum, all, most = sum+c.Diff(), all+math.Abs(c.Diff()), max(most, math.Abs(c.Diff()))
	}
	share, differ := Test(a.Cases, a.Seed)
	reached := share.AtMost(a.OneIn)
	out.OneIn = int64(math.Round(float64(share.Of) / float64(share.Hits)))
	if !reached {
		out.OneIn = share.Of / share.Hits // never as if the bar were reached
	}
	say := func(form string, v ...any) { out.Sentences = append(out.Sentences, fmt.Sprintf(form, v...)) }
	whole := out.Cases + out.LeftOut
	switch {
	case out.LeftOut*10 > whole:
		out.Result = TooFew
		say("Too few cases to say. %s left out, which is more than 1 in 10.", was(out.LeftOut, whole))
	case differ < Needed(a.OneIn):
		out.Result = TooFew
		say("Too few cases to say. The versions differed on %d of %s. At least %d differing cases are needed before a result can be more than chance.",
			differ, cases(out.Cases), Needed(a.OneIn))
	case !reached:
		out.Result = NotShown
		if differ < 30 {
			say("No difference shown. This does not mean they are equal: with %d differing cases only a large difference can be seen.", differ)
		} else {
			say("No difference shown. This does not mean they are equal: a difference that is small for %d differing cases is not seen.", differ)
		}
	default:
		out.Result = Worse
		if sum > 0 != a.LowerIsBetter {
			out.Result = Better
		}
		by := ""
		if a.Source == FromUncheckedJudge {
			by = " by an unchecked judge"
		}
		say("Looks %s%s. The second version scored higher on %s, lower on %d and the same on %d. If both were equally good, a result this far to one side or the other would come up about 1 time in %d.",
			out.Result, by, cases(out.Higher), out.Lower, out.Same, out.OneIn)
		if a.LowerIsBetter {
			say("For this score lower is better.")
		}
		say("This is not a proof. Whoever compares often enough will see 'looks better' by chance.")
	}
	if a.Numeric && differ > 1 && most > all/2 {
		say("One case carries more than half of the difference.")
	}
	if a.WorstSeen {
		say("The score has no bound on its bad side, so a case without an answer counts as the worst score seen in these experiments.")
	}
	if a.Failed > 0 {
		say("%s left out because a call failed or an item could not be read. Continuing the experiments tries failed calls again.", was(a.Failed, whole))
	}
	if a.Unjudged > 0 {
		say("%s left out because the judge gave no score.", was(a.Unjudged, whole))
	}
	if a.OneSided > 0 {
		say("%s run by one side only and left aside.", items(a.OneSided))
	}
	if a.OldText {
		say("The judge read the system text that stands in the items, which favours answers that follow it. Do not decide by this result.")
	}
	return out
}

func items(n int) string {
	if n == 1 {
		return "1 item was"
	}
	return fmt.Sprintf("%d items were", n)
}

func cases(n int) string {
	if n == 1 {
		return "1 case"
	}
	return fmt.Sprint(n, " cases")
}

func was(n, of int) string {
	if n == 1 {
		return fmt.Sprintf("1 of %s was", cases(of))
	}
	return fmt.Sprintf("%d of %s were", n, cases(of))
}
