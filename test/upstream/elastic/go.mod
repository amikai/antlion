// A module of its own: elastic-transport-go v8.11.0 pulls in dependencies
// that the other upstream tests do not need.
module github.com/amikai/antlion/test/upstream/elastic

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/elastic/elastic-transport-go/v8 v8.11.0
)

require (
	github.com/go-logr/logr v1.4.3 // indirect
	github.com/go-logr/stdr v1.2.2 // indirect
	go.opentelemetry.io/otel v1.29.0 // indirect
	go.opentelemetry.io/otel/metric v1.29.0 // indirect
	go.opentelemetry.io/otel/trace v1.29.0 // indirect
)
