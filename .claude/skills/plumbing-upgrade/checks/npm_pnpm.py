"""npm and pnpm dependencies in products/web: outdated packages from each tool's own report."""
import json
import os
import shutil
import subprocess

from _common import ROOT, emit, run

WEB = os.path.join(ROOT, "products", "web")


def direct_packages():
    with open(os.path.join(WEB, "package.json")) as f:
        pkg = json.load(f)
    return set(pkg.get("dependencies", {})) | set(pkg.get("devDependencies", {}))


def main():
    for tool, cmd in [("npm", ["npm", "outdated", "--json"]), ("pnpm", ["pnpm", "outdated", "--format", "json"])]:
        if not shutil.which(cmd[0]):
            emit(tool, "*", None, None, "tool not installed")
            continue
        # npm and pnpm exit non-zero when anything is outdated, so the exit code is ignored.
        out = subprocess.run(cmd, cwd=WEB, capture_output=True, text=True).stdout or "{}"
        data = json.loads(out)
        if not isinstance(data, dict):
            data = {}
        if not data:
            emit(tool, "*", "-", "-", "all up to date")
        direct = direct_packages()
        for name, info in sorted(data.items()):
            if name.split(":")[0] not in direct:  # drop transitive packages
                continue
            emit(tool, name, info.get("current"), info.get("latest"))


if __name__ == "__main__":
    run("npm/pnpm", main)
