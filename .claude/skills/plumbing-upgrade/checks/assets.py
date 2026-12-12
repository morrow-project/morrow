"""NIST vectors and fonts: no upstream "latest" exists, so report each URL and whether it still resolves.

CA certs are checked by certs.py.
"""
import re
import urllib.error
import urllib.request

from _common import emit, read, run


def reachable(url):
    try:
        with urllib.request.urlopen(urllib.request.Request(url, method="HEAD", headers={"User-Agent": "plumbing-upgrade-check"}), timeout=20):
            return "reachable"
    except urllib.error.HTTPError as e:
        return f"HTTP {e.code}"
    except Exception as e:
        return f"unreachable: {e}"


def main():
    for rel in ["bzlmods/nist.MODULE.bazel", "bzlmods/fonts.MODULE.bazel"]:
        for url in sorted(set(re.findall(r'"(https://[^"]+)"', read(rel)))):
            emit(rel.split("/")[-1].split(".")[0], url, url, None, f"{reachable(url)}; compare with the upstream release page by hand")


if __name__ == "__main__":
    run("assets", main)
