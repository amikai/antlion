---
name: track-upstream-status
description: Tracks unresolved GitHub issues and PRs listed in BUGS_FOUND.txt, reports every issue and fixing-PR thread awaiting your reply, bumps fixed dependencies to their minimal fix version, unskips passing tests under test/ (including nested test/upstream/* modules), and updates BUGS_FOUND.txt. Use for track upstream status runs.
---

# Track Upstream Status

Single-run workflow for reconciling [BUGS_FOUND.txt](../../../BUGS_FOUND.txt) with upstream GitHub repositories, surfacing threads that need your response, and unskipping tests whose upstream fixes are verified to pass.

Follow commit `c16daf5` (`git show --stat c16daf5`) for the repository's edit shape.

## 1. Snapshot scope

1. Read the authenticated GitHub login via `gh api user --jq .login` (hereafter `<me>`).
2. Check open PRs in this repo (`gh pr list --state open --limit 50`) so already-in-flight unskip PRs are noted instead of duplicated.
3. Read `BUGS_FOUND.txt` and partition every non-header row:
   - Already fixed: status contains `/fixed@`.
   - Unreported: issue column is `to be reported` (record the count only).
   - **Tracked candidates**: status lacks `/fixed@` and issue column is a GitHub URL (`https://github.com/<owner>/<repo>/(issues|pull)/<number>`).
4. Discover every owning Go module dynamically: `test/go.mod` plus every `test/upstream/*/go.mod`. Remember `go -C test test ./...` skips the nested modules.

**Done when**: `<me>`, any overlapping open PRs, the full tracked-candidate list, the unreported count, and the owning Go module paths are recorded.

## 2. Inspect every candidate issue and every linked PR

For **each** tracked candidate (account for every row; report any API/rate-limit failure explicitly rather than dropping the row):

1. Fetch the issue or PR metadata (`state`, `stateReason`, `author`, `title`, `updatedAt`, `labels`, and merged/closing status) via `gh` (`gh issue view`, `gh pr view`, or `gh api`).
2. Discover **all** PRs connected to an issue — not just the issue itself:
   - `closedByPullRequestsReferences` (via `gh api graphql`)
   - Timeline `cross-referenced` and `connected` events (`gh api repos/<owner>/<repo>/issues/<n>/timeline`) that point to PRs
   - Explicit PR links mentioned in comments
3. Determine upstream **fix status**:
   - **Fixed candidate**: a merged PR or upstream commit on the default branch that actually addresses the bug. Record its minimal 7-char commit SHA and the minimal tagged release or Go pseudo-version containing that commit.
   - **In progress**: an open PR fixing the issue.
   - **Closed without fix**: closed as `NOT_PLANNED`, `DUPLICATE`, stale, wontfix, or without a merged fix commit/PR.
   - **Open / unfixed**: no merged fix yet.
4. Collect **all** discussion threads on the candidate URL **and** on every connected fixing PR (open, merged, or closed):
   - Issue/PR conversation comments (`repos/<owner>/<repo>/issues/<n>/comments`)
   - PR review summaries (`repos/<owner>/<repo>/pulls/<n>/reviews`)
   - PR inline review comments (`repos/<owner>/<repo>/pulls/<n>/comments`)
5. Flag a thread as **needs reply** when another human (not `<me>`, ignoring pure automation/stale bots unless requesting action from `<me>`) left a comment/review after `<me>`'s last response (or `<me>` has not replied yet on a thread involving `<me>`'s report or a fix for it) and any of the following hold:
   - A question, clarification, repro request, or version/environment/log request
   - A request to verify a patch, branch, commit, or PR
   - Pushback, "cannot reproduce", scope disagreement, or an alternative fix proposal
   - Review feedback or requested changes on a PR solving the issue
   - A PR author or maintainer waiting on sign-off, test results, or follow-up information

Use parallel/batched `gh api` calls where practical so large `BUGS_FOUND.txt` lists stay fast without hammering rate limits.

**Done when**: every tracked candidate has an explicit upstream status, every connected PR has been discovered and scanned across issue comments + PR reviews + inline review comments, and every needs-reply item records URL, location (`issue` or `PR #<n>`), author, timestamp, and a concise quote/summary of what is asked.

## 3. Bump, unskip, verify, and open a PR

When at least one **Fixed candidate** is not already covered by an open PR in this repo, prepare a fresh branch based on `origin/main` (e.g. `fix/unskip-upstream-bugs-YYYY-MM-DD`; add a short suffix if the name exists) before editing. Fetch `origin/main` first; use a temporary `git worktree` if the current checkout is dirty or on another branch, and remove that worktree when finished.

For each such **Fixed candidate**:

1. Locate the corresponding test(s) under `test/upstream/` and its `ANTLION_UPSTREAM_BUGS` skip (inline `if os.Getenv("ANTLION_UPSTREAM_BUGS") == ""` or a file-local `skip*Bug(...)` helper).
2. Identify the owning module (`test/go.mod` or the specific `test/upstream/<pkg>/go.mod`).
3. Bump only that dependency to the minimal tagged release or pseudo-version containing the fix commit (`go -C <mod> get <pkg>@<version>` and tidy only if required; avoid unrelated dependency upgrades). Note: if multiple bugs share one dependency in the same module, bump to the lowest version covering the verified fixes.
4. Remove the skip guard from the fixed test(s) (and remove unused helper/import declarations if no tests in that file still use them).
5. Run the unskipped test(s) directly in the owning module (`go -C <mod> test -count=1 -race -run '<pattern>' ./<pkg>` — retry without `-race` only if the test itself is incompatible and note why):
   - **Pass**: keep the bump and unskip, and update the row in `BUGS_FOUND.txt` from `found@<old>` to `found@<old>/fixed@<7-char-sha>`, preserving exact column alignment.
   - **Fail**: revert that bug's skip removal, `BUGS_FOUND.txt` edit, and (if no other passing fix needs it) dependency bump. Record it under **Claimed fixes still failing**.
6. If at least one bug passed verification:
   - Run `gofmt -l` on all modified `.go` files and confirm clean formatting.
   - Run `git diff --stat` to confirm only `BUGS_FOUND.txt`, owning `go.mod`/`go.sum` files, and the unskipped test files changed.
   - Commit on the prepared branch with a repo-style message such as `test(upstream): unskip <N> test(s) fixed upstream`, push to `origin`, and open a PR against `main` via `gh pr create` listing each unskipped bug, its issue/PR URL, the minimal fix commit/version, and the test command output.
7. If no new bug passed verification, leave `main` untouched with no new PR (and remove any temporary worktree/branch created in this step).

**Done when**: every Fixed candidate has been tested against its minimal fix version, passing fixes are updated in `BUGS_FOUND.txt` and unskipped cleanly, failing claimed fixes are reverted, `gofmt -l` outputs nothing for modified files, and any verified batch has an open PR against `main` (with no empty PR otherwise).

## 4. Report

Output one structured summary covering:

1. **Needs your reply** (put this first): grouped by `Issue` vs `Fixing PR`, each entry showing repo/bug, direct URL, author, date, and what they are asking. Include a separate subsection if none need a reply so the user sees the check ran.
2. **PR opened & verified fixes unskipped**: PR link (or note that none was opened), plus each bug, issue/PR URL, `found@<old>/fixed@<sha>`, bumped module + version, and test command result.
3. **Claimed fixes still failing** (reverted, left skipped): bug, URL, claimed commit/version, and concise failure output.
4. **Other notable status changes**: newly opened fixing PRs (in progress), closed-without-fix / wontfix / duplicate / stale issues.
5. **Coverage line**: total tracked candidates scanned, unreported count (`to be reported`), overlapping open PRs in this repo, and any query/rate-limit errors.
