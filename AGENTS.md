# AGENTS.md

## Modules and dependencies

- Root `go.mod` and `.agents/skills/wiretest-fizzbee-mbt/mbt/go.mod` target Go 1.26, and the `min-go` CI job compiles both on Go 1.26.x with `GOTOOLCHAIN=local`. Keep `wiretest` free of external dependencies.
- `test/` and the nineteen `test/upstream/{centrifugo,chisel,ergo,evcc,frp,hollywood,http,iotmaster,jsonscada,litestream,netconn,olric,registry,rpcx,seaweedfs,shifu,ssm,syncthing,watermill}/` directories are separate Go 1.27 modules. Running `go test ./...` at the root skips `test/`, `.agents/skills/wiretest-fizzbee-mbt/mbt`, and `./.agents/verification`. Running `go -C test test ./...` also skips the nineteen nested `test/upstream/*` modules. `test/upstream/syncthing/` builds only with `-tags noassets`.

## Verification commands

- Check `.github/workflows/main.yml`, `.github/workflows/verification.yml`, and `.agents/verification/README.md` for the full CI matrix.
- When `java` is not on `PATH`, prefix `check.go`, `-tags=tlareplay`, and `./.agents/verification` mutation runs with `mise exec java@temurin-21 --`.
- Run the hidden suites and cross-module checks that `go test ./...` skips:
  - `go test -count=1 -vet=all -run '^TestVerificationMatrix$' ./.agents/verification`
  - `go test -tags=tlareplay -race -vet=all -count=1 -run '^TestTLAReplay$' ./netconftest`
  - `go -C test run ./cmd/deadlocktest -- -count=1 -vet=all ./...` and `go -C test run ./cmd/deadlocktest -module=test -- -count=1 -vet=all ./...`
  - `gofmt -l .` and `go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 -checks "SA*,U1000,-SA1019,-SA4000,-SA6005"` across `./... ./.agents/verification`, `test/`, and `.agents/skills/wiretest-fizzbee-mbt/mbt`

## Editing formally verified code

- Before editing covered files, load every matching skill under `.agents/skills/`:
  - For `wiretest/host.go`, `wiretest/packet.go`, `wiretest/pipe.go`, `wiretest/net*.go`, `wiretest/fault.go`, `wiretest/fault_conn.go`, `wiretest/fault_packet.go`, `wiretest/internal/core/`, or `wiretest/internal/streamctl/gate.go`, load `wiretest-synchronization`. For `wiretest/net.go`, `wiretest/net_dial.go`, `wiretest/net_listener.go`, or `wiretest/net_topology.go`, also load `wiretest-fizzbee-mbt`.
  - For `netconftest/server.go`, `netconftest/session.go`, or `netconftest/ops.go`, load `netconftest-session-protocol`.
  - For any of the 11 `*test` protocol server packages, including `netconftest/server.go` and `netconftest/session.go`, load `waitfor-notification`.
- Pinned SHA-256 digests live solely in each skill's `scripts/check.go` `coveredFiles` slice. After editing or resolving rebase conflicts in covered files, run `--thorough` first, update `coveredFiles` in `scripts/check.go`, and then rerun with `--thorough --strict-drift`. Add `--check-scaffold` to both commands for `wiretest-fizzbee-mbt`.
- When changing an AST fact, model transition, or mutant, update `.agents/verification/README.md` so `TestVerificationMatrix` passes, and run the matching test in `./.agents/verification`. Confirm the output logs the expected detection tag, because `go test -run` exits 0 when no test matches:
  - For TLA+ mutants, fairness controls, and AST rejections, run `go test -count=1 -v ./.agents/verification -run '^TestMutations/<suite>/<name>$'` where `<suite>` is `wiretest`, `netconftest`, or `waitfor`. Confirm each mutant flips only its target fact and fails its target property across both registration or write paths and teardown or `Close` paths.
  - For FizzBee and replay mutants, run `go test -count=1 -v ./.agents/verification` with `-run '^TestFizzBeeMBTDetectsMutations/<name>$'`, `-run '^TestFizzBeeModelDetectsInvariantViolation$'`, or `-run '^TestReplayDetectsMissingRollback$'`.

## Code and test conventions

- In root non-test files, `TestNoDirectSyncMutexInRootModule` requires `internal/lock` in place of `sync.Mutex` and `sync.RWMutex`. Use `lock.ChanMutex` when a lock is held across blocking stream operations or virtual delays so `testing/synctest` waiters stay durably blocked.
- Keep open upstream bug tests under `test/upstream/` skipped unless `ANTLION_UPSTREAM_BUGS` is set, and record each entry in `BUGS_FOUND.txt`.
