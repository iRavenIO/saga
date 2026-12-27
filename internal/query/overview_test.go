package query

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestOverview_Series_StepChosen(t *testing.T) {
	from := time.Date(2026, 3, 4, 0, 0, 0, 0, time.UTC)
	day := 24 * time.Hour
	for _, c := range []struct {
		over  time.Duration
		asked string
		step  time.Duration
		field string
	}{
		{200 * time.Minute, "", time.Minute, ""},
		{200*time.Minute + time.Millisecond, "", time.Hour, ""},
		{day, "", time.Hour, ""},
		{200 * time.Hour, "", time.Hour, ""},
		{31 * day, "", day, ""},
		{200 * day, "", day, ""},
		{201 * day, "", 0, "from"},
		{day, "minute", 0, "step"},
		{day, "day", day, ""},
		{time.Hour, "week", 0, "step"},
		{201 * day, "day", 0, "step"},
	} {
		step, field := stepOf(from, from.Add(c.over), c.asked)
		assert.Equal(t, c.step, step, "%s %q", c.over, c.asked)
		assert.Equal(t, c.field, field, "%s %q", c.over, c.asked)
	}
	// A range that begins within a step touches one step more.
	assert.Equal(t, 201, points(from.Add(30*time.Second), from.Add(200*time.Minute+30*time.Second), time.Minute))
	step, _ := stepOf(from.Add(30*time.Second), from.Add(200*time.Minute+30*time.Second), "")
	assert.Equal(t, time.Hour, step)
}
