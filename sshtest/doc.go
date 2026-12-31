// Package sshtest provides an in-process fake CLI device reached over SSH for
// testing clients that automate router and switch command lines.
//
// Use [NewServer] and [Server.SetModes] in loopback tests, or
// [NewUnstartedServer] to inject a [github.com/amikai/antlion/wiretest]
// listener for [testing/synctest] or configure [Server.Banner] and
// [Server.UnknownOutput] before [Server.Start].
//
//   - [Server] accepts SSH password logins, serves interactive shell and
//     one-shot exec channels, maps exact command lines to canned responses
//     ([Server.SetOutput]), and builds client configs ([Server.ClientConfig]).
//     See [Server] for shell line handling, exec behavior, and
//     [testing/synctest] setup.
//   - [Mode] defines a CLI prompt, optional enable [Mode.Password], and command
//     transitions ([Mode.Next]) registered via [Server.SetModes].
//   - [Exchange] and [Chunk] are passed to [Server.SetOnCommand] to compute
//     dynamic output, stream delayed chunks, change modes, set
//     [Exchange.ExitStatus], or drop the session.
//   - [Command] records received shell and exec commands for assertions via
//     [Server.Commands], [Server.WaitForCommand], and [Server.ResetCommands].
package sshtest
