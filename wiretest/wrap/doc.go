// Package wrap provides standalone [net.Conn], [net.PacketConn], and
// [net.Listener] fault-injection wrappers for both real OS sockets and
// in-memory [github.com/amikai/antlion/wiretest] endpoints.
//
// Unlike [wiretest.Net] policies, wrap types operate synchronously on the
// caller's goroutine using bubble-local timers and wiretest/internal/streamctl
// gates so they work identically inside [testing/synctest] bubbles and against
// live TCP/UDP connections.
//
// Dependency boundary: wrap imports only [github.com/amikai/antlion/wiretest], internal/lock,
// wiretest/internal/streamctl, and the standard library.
package wrap
