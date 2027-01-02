// A module of its own: cassandra-gocql-driver/v2 is isolated from the other
// upstream regression modules.
module github.com/amikai/antlion/test/upstream/gocql

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/apache/cassandra-gocql-driver/v2 v2.2.0
)

require gopkg.in/inf.v0 v0.9.1 // indirect
