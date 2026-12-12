"""Bazel itself: .bazelversion vs latest bazelbuild/bazel release."""
import os

from _common import emit, getjson, read, run


def main():
    current = read(".bazelversion").strip()
    headers = {"Accept": "application/vnd.github+json"}
    if os.environ.get("GITHUB_TOKEN"):
        headers["Authorization"] = "Bearer " + os.environ["GITHUB_TOKEN"]
    latest = getjson("https://api.github.com/repos/bazelbuild/bazel/releases/latest", headers)["tag_name"].lstrip("v")
    emit("bazel", "bazel", current, latest)


if __name__ == "__main__":
    run("bazel", main)
