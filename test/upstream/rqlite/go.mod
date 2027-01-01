// A module of its own: rqlite pulls in Raft, bbolt, and sqlite3 modules that
// the other tests do not need.
module github.com/amikai/antlion/test/upstream/rqlite

go 1.27.5

replace github.com/amikai/antlion => ../../../

replace github.com/armon/go-metrics => github.com/hashicorp/go-metrics v0.5.1

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/rqlite/rqlite/v10 v10.11.3-0.20270101023023-6e76148874b2
	google.golang.org/protobuf v1.36.12
)

require (
	github.com/armon/go-metrics v0.7.0 // indirect
	github.com/fatih/color v1.19.0 // indirect
	github.com/hashicorp/go-hclog v1.6.3 // indirect
	github.com/hashicorp/go-immutable-radix v1.3.1 // indirect
	github.com/hashicorp/go-metrics v0.7.0 // indirect
	github.com/hashicorp/go-msgpack v1.1.5 // indirect
	github.com/hashicorp/go-msgpack/v2 v2.1.5 // indirect
	github.com/hashicorp/golang-lru v1.0.2 // indirect
	github.com/hashicorp/raft v1.8.0 // indirect
	github.com/klauspost/compress v1.21.0 // indirect
	github.com/mattn/go-colorable v0.1.16 // indirect
	github.com/mattn/go-isatty v0.0.24 // indirect
	github.com/rqlite/go-sqlite3 v1.67.0 // indirect
	github.com/rqlite/raft-boltdb/v2 v2.0.0-20230523104317-c08e70f4de48 // indirect
	go.etcd.io/bbolt v1.5.1 // indirect
	golang.org/x/sys v0.51.0 // indirect
)
