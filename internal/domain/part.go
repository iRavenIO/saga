package domain

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strings"

	"golang.org/x/text/unicode/norm"
)

// The kinds of a group: what the items of one group have in common.
const (
	GroupSession = "session"
	GroupTrace   = "trace"
	GroupGiven   = "given"
	GroupText    = "text"
)

// Group is the name of a group of items in a dataset. It is a hash, so it says nothing of the session, the trace or the
// person it was made from. The user is part of it, so that two people who both name a session "main" have two groups.
func Group(dataset, kind, user, value string) string {
	sum := sha256.Sum256([]byte(dataset + "\n" + kind + "\n" + user + "\n" + value + "\n"))
	return hex.EncodeToString(sum[:16])
}

// Fold makes texts equal that differ only in the form of their signs, in upper and lower case and in white space.
func Fold(text string) string {
	return strings.Join(strings.Fields(strings.ToLower(norm.NFC.String(text))), " ")
}

// The most parts that a dataset is cut into.
const mostParts = 10

// Parts names some of the parts that a dataset is cut into: a cut into Of, and the numbers of those that are taken.
type Parts struct {
	Of   int   `json:"of"`
	Take []int `json:"take"`
}

// Valid tells whether the parts can be: a cut into 2 to 10, and different numbers below that.
func (p Parts) Valid() bool {
	if p.Of < 2 || p.Of > mostParts || len(p.Take) == 0 || len(p.Take) > p.Of {
		return false
	}
	for i, n := range p.Take {
		if n < 0 || n >= p.Of || slices.Contains(p.Take[:i], n) {
			return false
		}
	}
	return true
}

// Text is the one form in which these parts are stored, so that equal ones have equal texts.
func (p Parts) Text() string {
	take := slices.Sorted(slices.Values(p.Take))
	b, _ := json.Marshal(Parts{p.Of, take}) // numbers always have a form
	return string(b)
}

// ReadParts reads what Text wrote. An empty text is none.
func ReadParts(text string) (*Parts, error) {
	if text == "" {
		return nil, nil
	}
	var p Parts
	if err := json.Unmarshal([]byte(text), &p); err != nil {
		return nil, err
	}
	return &p, nil
}

// Against compares two cuts of one dataset. same says that both take the same groups whatever the dataset holds, and
// apart that no group can be in both. A number modulo a and one modulo b are both known from the number modulo a times b.
func (p Parts) Against(other Parts) (same, apart bool) {
	same, apart = true, true
	for n := range p.Of * other.Of {
		in, there := slices.Contains(p.Take, n%p.Of), slices.Contains(other.Take, n%other.Of)
		same = same && in == there
		apart = apart && !(in && there)
	}
	return same, apart
}

// Has tells whether a group of a dataset is in one of the parts.
func (p Parts) Has(dataset, group string) bool {
	return slices.Contains(p.Take, PartOf(dataset, group, p.Of))
}

// PartOf is the part of a group when its dataset is cut into some parts. It does not change when the dataset grows.
func PartOf(dataset, group string, of int) int {
	sum := sha256.Sum256([]byte(dataset + "\n" + group))
	return int(binary.BigEndian.Uint64(sum[:8]) % uint64(of))
}
