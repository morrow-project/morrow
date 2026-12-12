---
name: plumbing-upgrade
description: Check the Rust toolchain pin and every direct crates.io dependency in this Cargo workspace for newer versions, show a full report of every outdated entry, then ask before bumping anything. Never commits, pushes or opens a PR.
---

# Plumbing upgrade (Rust)

Two phases. Phase 1 is read-only: check, report, and ask. Phase 2 runs only
after the user says yes: bump on a new branch, validate, and report.

## Hard rules

- **Phase 1 changes nothing.** Do not edit files, create branches, or run
  `cargo update` while checking.
- **No bumps without an explicit yes.** The question in Phase 1 is the only
  gate. A yes can cover all crates, the toolchain, or a named subset.
- **No commits, pushes, or PRs,** in either phase.
- **`Cargo.lock` is never edited by hand or by a script.** Only cargo changes it,
  through `cargo update`. The checks in `checks/` are read-only, and
  `checks/run_all.py` hashes `Cargo.lock` before and after the run and fails if it
  changed.
- Follow the repo's `AGENTS.md`: keep edits minimal, keep Rust source files under
  600 lines, and run the verification it lists.
- Stop if `git status` shows someone else's uncommitted changes to a file a bump
  would touch. Ask before overwriting them.

## Phase 1: Check, report, ask

1. Run the checks and the report generator from the repo root:

   ```sh
   python3 .claude/skills/plumbing-upgrade/checks/run_all.py | python3 .claude/skills/plumbing-upgrade/checks/report.py
   ```

   The crates check makes one crates.io request per crate, so the first run takes
   a few seconds.

2. Show the full report to the user. It covers:
   - the toolchain channel in `rust-toolchain.toml` against the latest stable
     release (`rust-toolchain` section);
   - each direct crates.io dependency declared in the root or any member
     `Cargo.toml`, against the version in `Cargo.lock` and the latest stable on
     crates.io (`rust-crates` section).

   A crate is outdated when the version locked in `Cargo.lock` is behind the latest
   stable release. A requirement that is still satisfied by the lock file is not
   reported on its own. Path dependencies and crates patched in `[patch.crates-io]`
   are skipped or reported as unknown. Transitive dependencies are not checked.

   Do not summarise or truncate the outdated list: every outdated entry must appear,
   with its current version, latest version, major flag, and note. Also show the
   unknown and error section.

3. End with exactly one question, on its own line:

   `Do you want me to bump these versions? You can say yes to all, pick crates or the toolchain, or exclude major bumps.`

   Then stop. Do nothing else until the user answers.

## Phase 2: Bump (only after a yes)

1. **Preconditions.** Run `git status --short` and `git branch --show-current`.
   Create the work branch from `main` unless the user named a base:
   `git switch -c plumbing/upgrade-$(date +%Y%m%d) main`.
   If `main` is missing the work the user has on another branch, say so and ask.

2. **Apply only what was approved.** Work one item at a time, and validate
   before moving on.

   | Item | How to bump |
   |---|---|
   | Toolchain | Change `channel` in `rust-toolchain.toml`. Bump only when asked or a newer patch exists. |
   | A crate | Edit the version requirement in the `Cargo.toml` that declares it (or in `[workspace.dependencies]`), then `cargo update -p <crate>`. |

   **Major bumps:** apply them only if the user approved them. They usually need
   source changes. If one breaks the build or tests, revert that crate, keep the
   rest, and report it.

3. **Validate,** stopping at the first failure:
   1. `cargo fmt --all -- --check`
   2. `cargo check --workspace --all-targets --locked`
   3. `cargo test --workspace --locked`
   4. `git diff --check`

   Fix mechanical failures. Otherwise revert that item and record why.

4. **Report.** Show a table with item, old, new, status (`applied`,
   `reverted (reason)`, `skipped by user`), and validation result. List the changed
   files. Say the changes are uncommitted on the work branch. Do not commit.

## Notes

- The toolchain is pinned in `rust-toolchain.toml`.
- Run the checks with `python3` 3.11 or newer, since they use the standard
  `tomllib` module.
