---
name: release
description: Release a new version of the startup module. Use when the user asks to release, tag or publish a version.
---

# Release

A release has two pushes: the session's commits go to `main` through the push review, then
`release.py` tags `main` from the main checkout. The tag is cut from the checkout that tracks
`main`, never from the session branch, so it names exactly what `main` holds.

Each step ends when its check holds; a check that fails stops the release and is reported.

## 1. Committed and green

The work is committed in the session worktree and its checks pass (`dev/check`, or the tests the
change names).

Done: `git status --porcelain` prints nothing and the checks are green after the last commit.

## 2. Up to date with origin

```bash
git fetch origin && git rebase origin/main
```

When the rebase moved the branch onto new commits, run the checks of step 1 again.

Done: `git merge-base --is-ancestor origin/main HEAD` exits 0.

## 3. Push to main through the review

From the session worktree:

```bash
git push origin HEAD:main
```

The push opens the push review; the user's approval is the go-ahead. A push the review blocks is
final: report it and stop. `land` does not apply here: it serves the GitHub owners matlockx and
lifepace only, and this repository belongs to flachnetz.

Done: `git ls-remote origin refs/heads/main` prints the sha of `git rev-parse HEAD`.

## 4. Main checkout on the pushed main

The main checkout is the first entry of `git worktree list`. It may belong to the user or another
session, so it is only fast-forwarded, never changed otherwise:

```bash
git -C <main checkout> status -sb
git -C <main checkout> pull --ff-only
```

`status -sb` must show branch `main` and no changed files; anything else stops the release with
what it showed.

Done: `git -C <main checkout> rev-parse HEAD` equals the sha pushed in step 3.

## 5. Tag with release.py

```bash
cd <main checkout> && python3 release.py
```

It tags the next patch version (`-v v2.11.0` for any other version; `-m <dir>/go.mod` for a
submodule, tagged `<dir>/vX.Y.Z`) and pushes `main` and the tag together. `main` is already there,
so only the tag is new.

Done: `git ls-remote origin refs/tags/<tag>` prints the sha from step 3. Report the tag; a service
picks the change up only after it updates its startup version.
