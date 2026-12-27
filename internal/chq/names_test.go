package chq

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/iRavenIO/odin/pkg/instance"
)

func called(t *testing.T, name string) instance.Name {
	t.Helper()
	n, err := instance.Parse(name)
	require.NoError(t, err)
	return n
}

func TestStatement_TheDatabasesOfTheInstallation(t *testing.T) {
	const text = "INSERT INTO {saga}.span SELECT {p1:String} FROM {huginn}.usage, {odin}.event"
	require.Equal(t, "INSERT INTO north_saga.span SELECT {p1:String} FROM north_huginn.usage, north_odin.event", Statement(called(t, "north"), text))
	require.Equal(t, "INSERT INTO saga.span SELECT {p1:String} FROM huginn.usage, odin.event", Statement(called(t, "dev"), text))
	require.Equal(t, text, Statement(instance.Name{}, text), "without a name the store refuses the statement")
	require.Equal(t, "odin_grafana", GrafanaUser(called(t, "dev")))
	require.Equal(t, "north_odin_grafana", GrafanaUser(called(t, "north")))
}
