module github.com/amikai/antlion/test/upstream/ice

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/pion/ice/v5 v5.0.0-rc.12
	github.com/pion/stun/v5 v5.0.0-rc.4
	github.com/pion/transport/v5 v5.1.7
)

require (
	github.com/google/uuid v1.6.0 // indirect
	github.com/pion/dtls/v3 v3.1.16 // indirect
	github.com/pion/dtls/v4 v4.0.3 // indirect
	github.com/pion/logging v0.2.4 // indirect
	github.com/pion/mdns/v2 v2.2.2 // indirect
	github.com/pion/randutil v0.1.0 // indirect
	github.com/pion/turn/v6 v6.0.0-rc.2 // indirect
	github.com/wlynxg/anet v0.0.5 // indirect
	golang.org/x/crypto v0.62.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/time v0.14.0 // indirect
)
