package saga

import (
	"testing"

	"github.com/iRavenIO/odin/pkg/version/formstest"
)

func TestFormsFile_MatchesCode(t *testing.T) {
	formstest.Check(t, ".", map[string]formstest.Form{})
}
