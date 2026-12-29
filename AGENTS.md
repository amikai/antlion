# AGENTS.md

Repo-specific constraints and recurring pitfalls for `testkit`.

## Modules and dependencies

- The root module (`go.mod`) targets Go 1.26 (`min-go` CI runs Go 1.26.x). Keep `wiretest` free of external dependencies.
- `test/` is a separate Go 1.27 module (`replace` to `../`), and `.agents/skills/wiretest-fizzbee-mbt/mbt` is its own module. Running `go test ./...` skips both modules and `./.agents/verification`.

## Verification commands

- Full CI matrix and commands live in `.github/workflows/main.yml` and `.agents/verification/README.md`.
- Prefix TLC commands with `mise exec java@temurin-21 --` when `java` is not activated on `PATH`.
- Hidden suites and cross-module checks:
  - `go test -count=1 -vet=all -run '^TestVerificationMatrix$' ./.agents/verification`
  - `go test -tags=tlareplay -race -vet=all -count=1 -run '^TestTLAReplay$' ./netconftest`
  - `go -C test run ./cmd/deadlocktest -- -count=1 -vet=all ./...` and `go -C test run ./cmd/deadlocktest -module=test -- -count=1 -vet=all ./...`
  - `staticcheck` with `-checks "SA*,U1000,-SA1019,-SA4000,-SA6005"` on `./... ./.agents/verification`, `test/`, and `.agents/skills/wiretest-fizzbee-mbt/mbt`

## Editing formally verified code

- Load the matching project skill whenever editing covered files: `wiretest-synchronization`, `wiretest-fizzbee-mbt`, `netconftest-session-protocol`, or `waitfor-notification`.
- Pinned SHA-256 digests live solely in each skill's `scripts/check.go` (`coveredFiles`). Advance them only after models and AST checks match the updated code and pass `--thorough --strict-drift` (`--check-scaffold` for FizzBee).
- On rebase conflicts touching covered files, inspect the merged critical sections, rerun `--thorough --strict-drift`, and re-pin digests in `scripts/check.go` rather than picking one side blindly.
- When adding or editing an AST fact, model transition, or mutant, run the targeted `go test -count=1 -v ./.agents/verification -run 'TestMutations/<pkg>/<name>'` and confirm the mutant flips only its intended fact and fails its target invariant (avoid vacuous transitions or shared coarse facts). Check both registration/write paths and teardown/`Close` paths.

## Code and test conventions

- Use `internal/lock` (`go-deadlock` and `ChanMutex`) where existing servers do; `ChanMutex` preserves `testing/synctest` durable blocking where `sync.Mutex` would break it.
- Keep open upstream bug tests under `test/upstream/` skipped unless `TESTKIT_UPSTREAM_BUGS` is set, and record entries in `BUGS_FOUND.txt`.
