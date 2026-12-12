---
name: plumbing-upgrade
description: Check every toolchain and dependency pin in this repo (Bazel, Bazel modules, Rust, Go, Node, npm/pnpm, Maven, OCI and Wolfi images, RPM/Debian, hermetic C toolchain, NIST/font/cert assets) for newer versions, show a full report of every outdated entry, then ask before bumping anything. Never commits, pushes or opens a PR.
---

# Plumbing upgrade

Two phases. Phase 1 is read-only: check, report, and ask. Phase 2 runs only
after the user says yes: bump on a new branch, validate, and report.

## Hard rules

- **Phase 1 changes nothing.** Do not edit files, create branches, or install
  anything while checking.
- **No bumps without an explicit yes.** The question in Phase 1 is the only
  gate. A yes can cover all ecosystems or a named subset.
- **No commits, pushes, or PRs,** in either phase.
- **Lock files are never edited by hand, by an editor, or by a script.** They
  are regenerated only by their own tools: `MODULE.bazel.lock` by Bazel,
  `go.sum` by `go get` and `go mod tidy`, `maven_install.json` by
  `bazelisk run @maven//:pin`, Wolfi locks by `bazelisk run @rules_apko//apko
  lock <yaml>`, and `package-lock.json` and `pnpm-lock.yaml` by npm and pnpm.
- The scripts in `checks/` are read-only. `checks/run_all.py` hashes every lock
  file before and after the run and fails if any changed.
- Follow the root `AGENTS.md`: use `bazelisk` (never `--config=ci` locally), keep
  edits minimal, do not rename targets.
- Stop if `git status` shows someone else's uncommitted changes to a file a bump
  would touch. Ask before overwriting them.

## Phase 1: Check, report, ask

1. Run the checks and the report generator from the repo root:

   ```sh
   python3 .claude/skills/plumbing-upgrade/checks/run_all.py | python3 .claude/skills/plumbing-upgrade/checks/report.py
   ```

   The first run can take a few minutes. npm and pnpm need those tools on
   `PATH`. If a tool is missing, its section reports `unknown`.

2. Show the full report to the user. It covers direct dependencies only:
   Go `require` lines without `// indirect`, packages in `package.json`, Wolfi
   packages listed in each `wolfi-*.yaml`, and all Bazel modules and Maven artifacts.
   Transitive entries are excluded and are not shown. Do not summarise or truncate the
   outdated list: every outdated direct entry must appear, with its current version,
   latest version, major flag, and note. Also show the unknown and error section.

3. End with exactly one question, on its own line:

   `Do you want me to bump these versions? You can say yes to all, pick ecosystems, or exclude major bumps.`

   Then stop. Do nothing else until the user answers.

## Phase 2: Bump (only after a yes)

1. **Preconditions.** Run `git status --short` and `git branch --show-current`.
   Create the work branch from `main` unless the user named a base:
   `git switch -c plumbing/upgrade-$(date +%Y%m%d) main`.
   If `main` is missing the work the user has on another branch, say so and ask.

2. **Apply only what was approved.** Work one ecosystem at a time, and validate
   before moving on.

   | Ecosystem | How to bump |
   |---|---|
   | Bazel | Write the new version to `.bazelversion`, then `bazelisk version` to confirm. |
   | Bazel modules | Edit `bazel_dep` versions in `MODULE.bazel` and `bzlmods/*.MODULE.bazel`, then `bazelisk mod tidy`. |
   | Rust toolchain | Change `versions` in `bzlmods/rust.MODULE.bazel`. Bump only when asked or a newer patch exists. |
   | Go toolchain | Change `go_sdk.download(version = ...)` in `bzlmods/go.MODULE.bazel`. |
   | Go modules | `go get -u <module>` for the approved modules, then `go mod tidy`, then `bazelisk mod tidy` if `use_repo` changes. |
   | Node | Change `node.toolchain(node_version = ...)` in `bzlmods/node.MODULE.bazel`. |
   | npm and pnpm | From `products/web`: `npm install --package-lock-only`, then `pnpm import`. |
   | Maven | Update constants in `bzlmods/maven.MODULE.bazel`, then `bazelisk run @maven//:pin`. |
   | OCI base images | Update `tag` and `digest` in `bzlmods/oci.MODULE.bazel`. Get the new digest from the registry for the new tag. |
   | Wolfi/apko | Regenerate each lock with `bazelisk run @rules_apko//apko lock <yaml>`. |
   | RPM, Debian, hermetic C, NIST, fonts, certs | Bump the version and checksum in the matching `.MODULE.bazel` file. |

   **Major bumps:** apply them only if the user approved them. If one breaks
   the build or tests, revert that ecosystem, keep the rest, and report it.

3. **Validate,** stopping at the first failure:
   1. `bazelisk build //...`
   2. `bazelisk test //...`
   3. `bazelisk build //products/web:build` if web dependencies changed.
   4. `bazelisk build //products/dns:image //products/proxy/relay:image` if
      images or base digests changed.

   Fix mechanical failures. Otherwise revert that ecosystem and record why.

4. **Report.** Show a table with ecosystem, old, new, status
   (`applied`, `reverted (reason)`, `skipped by user`), and validation result.
   List the changed files. Say the changes are uncommitted on the work branch.
   Do not commit.

## Notes

- The Rust toolchain is pinned to 1.100.1 in `bzlmods/rust.MODULE.bazel`.
- Go modules and web lock files are tied to their build rules, so always finish
  with the full validation in Phase 2.
