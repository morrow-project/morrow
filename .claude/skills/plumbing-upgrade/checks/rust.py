"""Rust toolchain: pinned version in bzlmods/rust.MODULE.bazel vs the stable channel manifest."""
import re

from _common import check_item, get, read, run


def main():
    current = re.search(r'rust\.toolchain\((?:.|\n)*?versions\s*=\s*\[\s*"([^"]+)"', read("bzlmods/rust.MODULE.bazel")).group(1)

    def latest():
        toml = get("https://static.rust-lang.org/dist/channel-rust-stable.toml").decode()
        return re.search(r'\[pkg\.rustc\]\s*version\s*=\s*"([0-9.]+)', toml).group(1)

    check_item("rust", "rustc", current, latest, "stable channel")


if __name__ == "__main__":
    run("rust", main)
