package domain

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestValidate_AddressInTag(t *testing.T) {
	s := &Span{Facts: Facts{Trace: "t", Span: "s", Name: "n", At: time.Now(), Status: "ok",
		Tags: Pairs{"customer": "jane@corp.example", "enc": "jane%40corp.example", "env": "prod", "a@b.example": "x"},
		Meta: Pairs{"note": "write to Jane <jane@corp.example> today", "v": "1.2"}}}
	require.NoError(t, s.Validate("t", time.Now(), 30))
	require.Equal(t, Pairs{"env": "prod"}, s.Tags)
	require.Equal(t, Pairs{"v": "1.2"}, s.Meta)
}
