#!/usr/bin/env python3
"""Verify README.md bug, repository, and upstream-issue counts match BUGS_FOUND.txt."""

from __future__ import annotations

import re
import sys
from pathlib import Path

HEADLINE_RE = re.compile(r"\[(\d+) bugs across (\d+) Go repositories\]")
SECTION_RE = re.compile(
    r"\*\*(\d+) bugs across (\d+) Go repositories\*\* \((\d+) reported upstream\)"
)


def parse_bugs_file(path: Path) -> tuple[int, int, int]:
    bugs = 0
    repos: set[str] = set()
    reported = 0

    for lineno, raw in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        cols = line.split()
        if len(cols) < 5:
            raise ValueError(f"{path}:{lineno}: expected at least 5 columns, got {len(cols)}")
        repo = cols[2]
        if "/" not in repo:
            raise ValueError(f"{path}:{lineno}: unexpected repo value {repo!r}")
        issue = cols[3]
        if issue.startswith("https://github.com/"):
            reported += 1
        elif cols[3:6] != ["to", "be", "reported"]:
            raise ValueError(f"{path}:{lineno}: unexpected issue value {' '.join(cols[3:6])!r}")
        bugs += 1
        repos.add(repo)

    return bugs, len(repos), reported


def main(argv: list[str]) -> int:
    root = Path(__file__).resolve().parents[2]
    bugs_path = Path(argv[1]) if len(argv) > 1 else root / "BUGS_FOUND.txt"
    readme_path = Path(argv[2]) if len(argv) > 2 else root / "README.md"

    bugs, repo_count, reported = parse_bugs_file(bugs_path)
    readme = readme_path.read_text(encoding="utf-8")

    errors: list[str] = []

    headline_matches = HEADLINE_RE.findall(readme)
    if len(headline_matches) != 1:
        errors.append(
            f"{readme_path}: expected 1 headline count line matching {HEADLINE_RE.pattern!r}, found {len(headline_matches)}"
        )
    else:
        got_bugs, got_repos = map(int, headline_matches[0])
        if (got_bugs, got_repos) != (bugs, repo_count):
            errors.append(
                f"{readme_path}: headline says {got_bugs} bugs across {got_repos} Go repositories; "
                f"{bugs_path} has {bugs} bugs across {repo_count} Go repositories"
            )

    section_matches = SECTION_RE.findall(readme)
    if len(section_matches) != 1:
        errors.append(
            f"{readme_path}: expected 1 section count line matching {SECTION_RE.pattern!r}, found {len(section_matches)}"
        )
    else:
        got_bugs, got_repos, got_reported = map(int, section_matches[0])
        if (got_bugs, got_repos, got_reported) != (bugs, repo_count, reported):
            errors.append(
                f"{readme_path}: section says {got_bugs} bugs across {got_repos} Go repositories "
                f"({got_reported} reported upstream); {bugs_path} has {bugs} bugs across "
                f"{repo_count} Go repositories ({reported} reported upstream)"
            )

    if errors:
        for err in errors:
            print(err, file=sys.stderr)
        return 1

    print(f"OK: {bugs} bugs across {repo_count} Go repositories ({reported} reported upstream)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
