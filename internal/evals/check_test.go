package evals

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHoldsExpected(t *testing.T) {
	for name, c := range map[string]struct {
		answer, expected string
		holds, there     bool
	}{
		"the same":               {"Paris", "Paris", true, true},
		"other case and space":   {"It is\n  NEW   york, of course.", "new\tYork", true, true},
		"other form of a letter": {"Zu\u0308rich", "Z\u00fcrich", true, true},
		"another answer":         {"London", "Paris", false, true},
		"part of what is asked":  {"York", "New York", false, true},
		"no answer":              {"", "Paris", false, true},
		"nothing expected":       {"Paris", "", false, false},
		"only space expected":    {"Paris", " \n", false, false},
	} {
		holds, there := holdsExpected(c.answer, c.expected)
		require.Equal(t, [2]bool{c.holds, c.there}, [2]bool{holds, there}, name)
	}
}
