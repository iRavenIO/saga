package domain

import (
	"maps"
	"math"
	"slices"
	"time"
	"unicode/utf8"
)

// The measures of an alert rule. None of them reads content.
const (
	ErrorRate      = "error_rate"
	LatencyP95     = "latency_p95"
	FirstByteP95   = "first_byte_p95"
	CostPerHour    = "cost_per_hour"
	CallsPerMinute = "calls_per_minute"
	ScoreAverage   = "score_average"
)

// What the last judgement of a rule found. An empty result says that it was not judged yet.
const (
	Holds    = "holds"
	HoldsNot = "holds_not"
	NoData   = "no_data"
)

// What is told of a rule.
const (
	Raised    = "raised"
	Cleared   = "cleared"
	NotJudged = "not_judged"
)

// Why a rule cannot be judged: its statement reached a bound, or the store refused it for another reason.
const (
	TooMuchData = "too_much_data"
	Refused     = "refused"
)

const (
	// Calm is the least time for which a rule must not hold before its alert ends.
	Calm = 5 * time.Minute
	// Unseen is the longest time between two judgements over which a run goes on.
	Unseen = 10 * time.Minute
	// Remind is how often an open alert is raised again: Odin mails a repeat after odin.alerts.repeat_hours, and
	// never without one.
	Remind = time.Hour
	// ForMinutes is the time for which a rule must hold when its maker names none.
	ForMinutes = 2
	// Skew is the most by which the clocks of an installation may differ. A copy that is further from the time of the
	// trace store does no work on the rules, and the time of a gateway that is further ahead is not believed.
	Skew = 5 * time.Minute

	mostRuleValues = 20
	mostWindow     = 24 * 60
	mostFor        = 60
	mostThreshold  = 1e15
)

var severities = []string{"info", "warning", "critical"}

// AlertFilter says which calls a rule looks at, or for score_average which scores. It has no person, no session and
// no word of the content.
type AlertFilter struct {
	Name     []string `json:"name,omitempty"`
	Model    []string `json:"model,omitempty"`
	Provider []string `json:"provider,omitempty"`
	Tags     Pairs    `json:"tags,omitempty"`
	Config   string   `json:"config,omitempty"`
}

// AlertRule is what an admin set. Window and For are minutes.
type AlertRule struct {
	Title, Measure string
	Filter         AlertFilter
	Window, For    int
	Op             string
	Threshold      float64
	Severity       string
	Enabled        bool
}

// AlertState is what the judgements of a rule have come to.
type AlertState struct {
	// Firing says that the alert is open.
	Firing bool
	Result string
	Value  *float64
	// Judged is the end of the last window that was judged, and zero before the first.
	Judged time.Time
	// Since is the end of the first window of a run that speaks for a change of Firing, and zero without one.
	Since time.Time
	// Skipped counts the windows that were not judged since the rule is as it is.
	Skipped int64
	// Told is the end of the window with which the alert was last raised.
	Told time.Time
}

func (f AlertFilter) check(measure string) bool {
	list := func(l []string) bool {
		return len(l) <= mostRuleValues && !slices.ContainsFunc(l, func(v string) bool { return v == "" || utf8.RuneCountInString(v) > maxText })
	}
	for name, value := range f.Tags {
		if !pairName.MatchString(name) || utf8.RuneCountInString(value) > maxText {
			return false
		}
	}
	calls := len(f.Name) + len(f.Model) + len(f.Provider) + len(f.Tags)
	if measure == ScoreAverage {
		return f.Config != "" && calls == 0
	}
	return f.Config == "" && len(f.Tags) <= maxPairs && list(f.Name) && list(f.Model) && list(f.Provider)
}

// Check gives the name of the first field that breaks a rule, or "". The name is from a fixed list: nothing of the
// rule is in it.
func (r AlertRule) Check() string {
	least, most := 0.0, mostThreshold
	switch r.Measure {
	case ErrorRate:
		most = 1
	case ScoreAverage:
		least = -mostThreshold
	case LatencyP95, FirstByteP95, CostPerHour, CallsPerMinute:
	default:
		return "measure"
	}
	switch {
	case r.Title == "" || utf8.RuneCountInString(r.Title) > maxName || OneLine(r.Title) != r.Title:
		return "title"
	case !r.Filter.check(r.Measure):
		return "filter"
	case r.Window < 1 || r.Window > mostWindow:
		return "window_minutes"
	case r.For < 1 || r.For > mostFor:
		return "for_minutes"
	case r.Op != "above" && r.Op != "below":
		return "op"
	case math.IsNaN(r.Threshold) || r.Threshold < least || r.Threshold > most:
		return "threshold"
	case !slices.Contains(severities, r.Severity):
		return "severity"
	}
	return ""
}

// SameQuestion says whether two rules judge the same, so that the answers to one are answers to the other.
func (r AlertRule) SameQuestion(o AlertRule) bool {
	return r.Measure == o.Measure && slices.Equal(r.Filter.Name, o.Filter.Name) && slices.Equal(r.Filter.Model, o.Filter.Model) &&
		slices.Equal(r.Filter.Provider, o.Filter.Provider) && maps.Equal(r.Filter.Tags, o.Filter.Tags) &&
		r.Filter.Config == o.Filter.Config && r.Window == o.Window && r.For == o.For && r.Op == o.Op &&
		r.Threshold == o.Threshold && r.Enabled == o.Enabled
}

func (r AlertRule) holds(value float64) bool {
	if r.Op == "below" {
		return value < r.Threshold
	}
	return value > r.Threshold
}

// Judge gives the state after the window that ends at to had this value, nil for none, and what is to be told of it:
// Raised, Cleared or nothing.
func (r AlertRule) Judge(s AlertState, to time.Time, value *float64) (AlertState, string) {
	if !s.Judged.IsZero() {
		gap := to.Sub(s.Judged)
		s.Skipped += int64(gap/time.Minute) - 1
		if gap > Unseen {
			// Nobody saw what was in between, so it is not known that the rule held, or did not, all the time.
			s.Since = time.Time{}
		}
	}
	s.Judged, s.Value, s.Result = to, value, NoData
	if value != nil {
		s.Result = HoldsNot
		if r.holds(*value) {
			s.Result = Holds
		}
	}
	if (s.Result == Holds) == s.Firing {
		s.Since = time.Time{}
		if s.Firing && to.Sub(s.Told) >= Remind {
			s.Told = to
			return s, Raised
		}
		return s, ""
	}
	if s.Since.IsZero() {
		s.Since = to
	}
	wait := time.Duration(r.For) * time.Minute
	if s.Firing {
		wait = max(wait, Calm)
	}
	if to.Sub(s.Since) < wait {
		return s, ""
	}
	s.Firing, s.Since = !s.Firing, time.Time{}
	if s.Firing {
		s.Told = to
		return s, Raised
	}
	return s, Cleared
}
