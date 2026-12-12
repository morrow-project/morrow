"""Wolfi packages pinned in products/containerlinux/wolfi-*.lock.json vs the Wolfi APKINDEX per architecture."""
import glob
import io
import json
import os
import tarfile

import re

from _common import ROOT, check_item, get, run


def direct_packages(yaml_path):
    """Packages listed under contents.packages in the apko config (transitive packages excluded)."""
    with open(yaml_path) as f:
        text = f.read()
    block = re.search(r"^\s*packages:\s*\n((?:\s*-\s+\S+\s*\n?)+)", text, re.M)
    return set(re.findall(r"-\s+(\S+)", block.group(1))) if block else set()


def wolfi_index(arch):
    data = get(f"https://packages.wolfi.dev/os/{arch}/APKINDEX.tar.gz", timeout=120)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tf:
        text = tf.extractfile("APKINDEX").read().decode()
    latest = {}
    for block in text.split("\n\n"):
        fields = dict(line.split(":", 1) for line in block.splitlines() if ":" in line)
        if "P" in fields and "V" in fields:
            latest[fields["P"]] = fields["V"]
    return latest


def main():
    indexes, seen = {}, set()
    for path in sorted(glob.glob(os.path.join(ROOT, "products", "containerlinux", "wolfi-*.lock.json"))):
        with open(path) as f:
            packages = json.load(f)["contents"]["packages"]
        direct = direct_packages(path.replace(".lock.json", ".yaml"))
        for pkg in packages:
            if pkg["name"] not in direct:
                continue
            key = (pkg["name"], pkg["version"], pkg["architecture"])
            if key in seen:
                continue
            seen.add(key)
            arch = pkg["architecture"]
            if arch not in indexes:
                indexes[arch] = wolfi_index(arch)
            check_item("apko", f"{os.path.basename(path)}:{pkg['name']} ({arch})", pkg["version"],
                       lambda n=pkg["name"], a=arch: indexes[a].get(n))


if __name__ == "__main__":
    run("apko", main)
