"""Bazel modules: bazel_dep versions vs the Bazel Central Registry."""
import glob
import os
import re

from _common import ROOT, check_item, getjson, newest, read, run


def main():
    files = ["MODULE.bazel"] + [os.path.relpath(p, ROOT) for p in glob.glob(os.path.join(ROOT, "bzlmods", "*.MODULE.bazel"))]
    deps = {}
    for f in files:
        for name, version in re.findall(r'bazel_dep\(\s*name\s*=\s*"([^"]+)",\s*version\s*=\s*"([^"]+)"', read(f)):
            deps.setdefault(name, version)
    for name in sorted(deps):
        check_item("bazel-module", name, deps[name],
                   lambda n=name: newest(getjson(f"https://bcr.bazel.build/modules/{n}/metadata.json")["versions"]))


if __name__ == "__main__":
    run("bazel-module", main)
