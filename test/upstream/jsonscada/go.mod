// A module of its own: json-scada's go-common module pulls in MongoDB and
// config dependencies that the other tests do not need.
module github.com/amikai/testkit/test/upstream/jsonscada

go 1.27.5

replace github.com/amikai/testkit => ../../../

require (
	github.com/amikai/testkit v0.0.0-00010101000000-000000000000
	github.com/riclolsen/json-scada/src/go-common v0.0.0-20261229171848-6fb00827ccfe
)
