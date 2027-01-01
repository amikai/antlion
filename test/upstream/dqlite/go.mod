// A module of its own: go-dqlite pulls in retry and sqlite3 modules that the
// other tests do not need. Build without CGO libdqlite using -tags nosqlite3.
module github.com/amikai/antlion/test/upstream/dqlite

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/canonical/go-dqlite/v3 v3.0.5-0.20261216113438-f88c3ad04d98
)

require (
	github.com/Rican7/retry v0.3.1 // indirect
	github.com/google/renameio v1.0.1 // indirect
	github.com/mattn/go-sqlite3 v1.14.53 // indirect
	github.com/pkg/errors v0.9.1 // indirect
	go.yaml.in/yaml/v3 v3.0.6 // indirect
	golang.org/x/sync v0.25.0 // indirect
)
