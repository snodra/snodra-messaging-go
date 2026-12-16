package observability_test

import (
	snodra "github.com/snodra/snodra-messaging-go"
	"github.com/snodra/snodra-messaging-go/observability"
)

// The documentation's snippet (the repository README's, the module README's and the site's Go
// pages'): compiled here so it cannot rot (see example_test.go and readme_test.go in the root module).
func Example() {
	// snippet:begin observability
	app, err := snodra.New(
		snodra.ServiceName("orders-service"),
		snodra.HubAddress("snodra-server:7000"),
		snodra.Telemetry(observability.New()), // uses the global OpenTelemetry providers
	)
	// snippet:end
	_, _ = app, err
}
