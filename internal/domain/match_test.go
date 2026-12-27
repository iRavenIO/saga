package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

// A span cannot answer a score or a word of the content, and a filter that asks for one passes nothing.
func TestFilter_Match_WhatOneSpanCannotAnswer(t *testing.T) {
	s := Facts{At: time.Now(), Name: "chat", Status: "ok"}
	assert.True(t, Filter{}.Match(s))
	assert.False(t, Filter{Q: "word"}.Match(s))
	// Only what Huginn measured is a cost, as in the total of a trace.
	one := uint64(1)
	for kind, counts := range map[string]bool{KindCall: true, "custom": false, "agent": false} {
		s := Facts{Kind: kind, Credits: 5}
		assert.Equal(t, counts, Filter{MinCredits: &one}.Match(s), kind)
		assert.Equal(t, !counts, Filter{MaxCredits: &one}.Match(s), kind)
	}
	assert.False(t, Filter{Score: &ScoreFilter{Name: "q", Op: "above"}}.Match(s))
}
