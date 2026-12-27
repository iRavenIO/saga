package chq

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

type kept struct{ statements []string }

func (k *kept) Exec(_ context.Context, query string, _ ...any) error {
	k.statements = append(k.statements, query)
	return nil
}

func TestGrafanaPassword_NeverInTheStatement(t *testing.T) {
	north := called(t, "north")
	const password = `pw'; GRANT ALL ON *.* TO odin_grafana; --`
	k := &kept{}
	require.NoError(t, SetGrafanaPassword(t.Context(), k, north, []byte(password)))
	require.Len(t, k.statements, 1)
	require.Regexp(t, `^ALTER USER north_odin_grafana IDENTIFIED WITH sha256_hash BY '[0-9a-f]{64}' SALT '[0-9a-f]{32}'$`,
		k.statements[0])
}

func TestGrafanaPassword_EmptyIsRefused(t *testing.T) {
	north := called(t, "north")
	k := &kept{}
	require.Error(t, SetGrafanaPassword(t.Context(), k, north, nil))
	require.Empty(t, k.statements)
}
