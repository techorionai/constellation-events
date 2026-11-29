package openapi_test

import (
	"os"
	"strings"
	"testing"

	"github.com/techorionai/constellation-platform-go/eventtypes"

	"github.com/techorionai/constellation-events/api/openapi"
)

// U1: the version file names the contracts tag, and the embedded own event
// type registration is valid.
func TestU1_Files(t *testing.T) {
	v, err := os.ReadFile("CONTRACTS_VERSION")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.TrimSpace(string(v)); got != "v0.14.0" {
		t.Fatalf("CONTRACTS_VERSION = %q", got)
	}
	reg, err := eventtypes.Load(openapi.Files, openapi.EventsEventTypesPath)
	if err != nil {
		t.Fatal(err)
	}
	if reg.App != "events" || len(reg.EventTypes) != 6 {
		t.Fatalf("app = %q, types = %d", reg.App, len(reg.EventTypes))
	}
}
