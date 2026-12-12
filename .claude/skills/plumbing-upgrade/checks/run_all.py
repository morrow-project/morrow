"""Run every ecosystem check and print one JSON line per item."""
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor

from _common import lock_snapshot

CHECKS = ["bazel", "bazel_modules", "rust", "go_toolchain", "go_modules", "node",
          "npm_pnpm", "maven", "oci", "apko", "assets", "certs", "rpm_deb"]


def run_check(name, here):
    return subprocess.run([sys.executable, os.path.join(here, name + ".py")], capture_output=True, text=True)


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    before = lock_snapshot()
    # Checks are independent and mostly network-bound, so run them all at once.
    with ThreadPoolExecutor(max_workers=len(CHECKS)) as pool:
        procs = list(pool.map(lambda name: run_check(name, here), CHECKS))
    # Print in CHECKS order so the output is stable from run to run.
    for name, proc in zip(CHECKS, procs):
        sys.stdout.write(proc.stdout)
        if proc.returncode:
            sys.stderr.write(f"{name}.py exited {proc.returncode}: {proc.stderr.strip()}\n")
    after = lock_snapshot()
    changed = sorted(k for k in set(before) | set(after) if before.get(k) != after.get(k))
    if changed:
        print(json.dumps({"ecosystem": "guard", "item": "lock files", "current": None, "latest": None,
                          "status": "error", "major": False,
                          "note": "checks must not modify lock files; changed: " + ", ".join(changed)}))
        sys.exit(1)


if __name__ == "__main__":
    main()
