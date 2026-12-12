"""Go toolchain: go_sdk.download version vs the newest stable release on go.dev."""
import re

from _common import check_item, getjson, newest, read, run


def main():
    current = re.search(r'go_sdk\.download\(\s*version\s*=\s*"([^"]+)"', read("bzlmods/go.MODULE.bazel")).group(1)
    check_item("go", "go toolchain", current,
               lambda: newest([r["version"].removeprefix("go") for r in getjson("https://go.dev/dl/?mode=json") if r.get("stable")]))


if __name__ == "__main__":
    run("go", main)
