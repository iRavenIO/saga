package domain

import (
	"encoding/json"
	"slices"
)

// The types of a score config.
const (
	ScoreNumber   = "number"
	ScoreCategory = "category"
	ScoreBoolean  = "boolean"
)

// ScoreRule says what a score's value may be. Least and Most are nil where there is no bound.
type ScoreRule struct {
	Type        string
	Least, Most *float64
	Categories  []string
}

// Read gives a value as it is stored: a number, a category's text, or 1 and 0 for yes and no, so that an average
// is the share of yes. When the value does not fit, rule is the name of the rule it breaks.
func (r ScoreRule) Read(value json.RawMessage) (number float64, text, rule string) {
	var v any
	if json.Unmarshal(value, &v) != nil {
		return 0, "", "type"
	}
	switch v := v.(type) {
	case float64:
		if r.Type != ScoreNumber {
			break
		}
		if r.Least != nil && v < *r.Least || r.Most != nil && v > *r.Most {
			return 0, "", "range"
		}
		return v, "", ""
	case string:
		if r.Type != ScoreCategory {
			break
		}
		if v == "" || !slices.Contains(r.Categories, v) {
			return 0, "", "category"
		}
		return 0, v, ""
	case bool:
		if r.Type != ScoreBoolean {
			break
		}
		if v {
			return 1, "", ""
		}
		return 0, "", ""
	}
	return 0, "", "type"
}
