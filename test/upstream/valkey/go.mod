// A module of its own: valkey-go pulls in dependencies that the other upstream
// tests do not need.
module github.com/amikai/antlion/test/upstream/valkey

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/valkey-io/valkey-go v1.0.81
)

require golang.org/x/sys v0.51.0 // indirect
