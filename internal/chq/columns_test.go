package chq

import (
	"testing"

	"github.com/iRavenIO/saga/internal/domain"
	"github.com/stretchr/testify/require"
)

func TestColumns_AsManyAsTheValuesOfARow(t *testing.T) {
	for table, values := range map[string][]any{"span": Row{Span: &domain.Span{}}.values(), "media": File{}.values(),
		"score": NewScore{}.values("t")} {
		require.Len(t, values, len(Columns()[table]), table)
	}
}
