"""RPM and Debian: no upstream pin to compare. Reported so the skill does not silently skip them."""
from _common import emit, run


def main():
    emit("rpm", "rpmbuild", "system", None, "uses the system rpmbuild; nothing pinned in the repo")
    emit("debian", "appliance package version", "0.1.0", None,
         "product version in products/hsm/appliance/debian/BUILD.bazel; bumped by hand")


if __name__ == "__main__":
    run("rpm/debian", main)
