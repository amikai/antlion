// A module of its own: keeps eclipse-paho/paho.mqtt.golang and its dependencies
// isolated from the rest of the test suite.
module github.com/amikai/antlion/test/upstream/pahomqtt

go 1.27.5

replace github.com/amikai/antlion => ../../../

require (
	github.com/amikai/antlion v0.0.0-00010101000000-000000000000
	github.com/eclipse/paho.mqtt.golang v1.5.2
)

require (
	github.com/gorilla/websocket v1.5.3 // indirect
	golang.org/x/net v0.55.0 // indirect
	golang.org/x/sync v0.19.0 // indirect
)
