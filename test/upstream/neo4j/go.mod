// A module of its own: neo4j-go-driver pulls in dependencies that the other
// upstream tests do not need.
module github.com/amikai/antlion/test/upstream/neo4j

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/neo4j/neo4j-go-driver/v6 v6.4.0
)
