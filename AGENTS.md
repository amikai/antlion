# AGENTS.md

## Modules and dependencies

- Root `go.mod` and `.agents/skills/wiretest-fizzbee-mbt/mbt/go.mod` target Go 1.26, checked by `min-go` CI with `GOTOOLCHAIN=local`. Gate Go 1.27 APIs in root packages behind `//go:build go1.27`. `wiretest/...` allows zero external dependencies, enforced by `go test ./wiretest/...`.
- `test/go.mod` and nested `test/upstream/*/go.mod` modules target Go 1.27. Root `go test ./...` skips `./.agents/verification`, `test/`, and `.agents/skills/wiretest-fizzbee-mbt/mbt`. `go -C test test ./...` skips nested `test/upstream/*/go.mod` modules. Run `go -C test run ./cmd/upstreamcheck` to discover, auto-tag, and test them.

## Verification commands

- Check `.github/workflows/` for the full PR, mutation, and fuzzing matrix.
- When `java` is not on `PATH`, prefix formal checker, `-tags=tlareplay`, and `-tags=mutation` runs with `mise exec java@temurin-21 --`.
- Run the suites and cross-module checks that root `go test ./...` skips:
  - `go test -race -vet=all -count=1 ./...` and `go test -count=1 -vet=all ./.agents/verification`
  - `go test -tags=tlareplay -race -vet=all -count=1 ./netconftest`
  - `go -C test test -race -vet=all -count=1 ./...` and `go -C test run ./cmd/upstreamcheck -compile-only -staticcheck`
  - `go -C test run ./cmd/deadlocktest -- -count=1 -vet=all ./...` and `go -C test run ./cmd/deadlocktest -module=test -- -count=1 -vet=all ./...`
  - `gofmt -l .` and `go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 -checks "SA*,U1000,-SA1019,-SA4000,-SA6005"` with `-tags "mutation,tlareplay"` on `./... ./.agents/verification`, plus `go -C test` and `go -C .agents/skills/wiretest-fizzbee-mbt/mbt` on `./...`

## Editing formally verified code

- Before editing concurrency, scheduler, TCP dial, session-locking, or `WaitFor*` notification code, load every matching skill under `.agents/skills/`. Running `go test ./.agents/verification` checks every skill's comment-stripped package AST digests without Java and names any skill that drifted.
- After editing covered code, follow each affected skill's `SKILL.md` to run its `--thorough` check, update `coveredScopes` digests in `scripts/check.go`, and rerun with `--strict-drift`.
- When changing an AST fact, model transition, or mutant, update `.agents/verification/README.md` so `go test ./.agents/verification` passes. Run the matching `-tags=mutation -v -run` check documented in `.agents/verification/README.md` and confirm the log prints the expected detection tag, because `go test -run` exits 0 when no test matches.

## Code and test conventions

- In root non-test files, use `internal/lock` instead of `sync.Mutex` and `sync.RWMutex`. When a lock spans blocking stream operations or virtual delays, use `lock.ChanMutex` so `testing/synctest` waiters stay durably blocked.
- In `test/upstream/`, skip open upstream bug tests unless `ANTLION_UPSTREAM_BUGS` is set, and record each entry in `BUGS_FOUND.txt`. Load `track-upstream-status` when reconciling upstream fixes.
