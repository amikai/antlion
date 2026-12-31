// A module of its own: Ergo is a framework that the other tests do not need.
module github.com/amikai/antlion/test/upstream/ergo

go 1.27.5

require (
	ergo.services/actor/leader v0.3.0
	ergo.services/ergo v1.999.330
	github.com/stretchr/testify v1.12.1
)

require go.yaml.in/yaml/v3 v3.0.5 // indirect
