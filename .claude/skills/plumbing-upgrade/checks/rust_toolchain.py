"""Rust toolchain: channel pinned in rust-toolchain.toml vs the stable channel manifest."""
import re
import tomllib

from _common import check_item, get, read, run


def main():
    current = tomllib.loads(read("rust-toolchain.toml"))["toolchain"]["channel"]

    def latest():
        toml = get("https://static.rust-lang.org/dist/channel-rust-stable.toml").decode()
        return re.search(r'\[pkg\.rustc\]\s*version\s*=\s*"([0-9.]+)', toml).group(1)

    check_item("rust-toolchain", "rustc", current, latest, "stable channel")


if __name__ == "__main__":
    run("rust-toolchain", main)
