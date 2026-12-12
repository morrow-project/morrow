"""Node toolchain: node_version in bzlmods/node.MODULE.bazel vs the newest LTS on nodejs.org."""
import re

from _common import check_item, getjson, newest, read, run


def main():
    current = re.search(r'node_version\s*=\s*"([^"]+)"', read("bzlmods/node.MODULE.bazel")).group(1)
    check_item("node", "node toolchain", current,
               lambda: newest([e["version"].lstrip("v") for e in getjson("https://nodejs.org/dist/index.json") if e.get("lts")]),
               "newest LTS")


if __name__ == "__main__":
    run("node", main)
