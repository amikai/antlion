// A module of its own: go-spiffe pulls in gRPC and protobuf modules that the
// other tests do not need.
module github.com/amikai/antlion/test/upstream/spiffe

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/spiffe/go-spiffe/v2 v2.11.0
	google.golang.org/grpc v1.85.1
)

require (
	github.com/Microsoft/go-winio v0.6.4 // indirect
	github.com/go-jose/go-jose/v4 v4.1.9 // indirect
	golang.org/x/net v0.60.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/text v0.42.0 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20260817212433-ac3dfec99bb1 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
)
