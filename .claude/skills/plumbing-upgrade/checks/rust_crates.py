"""Rust crates: direct crates.io dependencies, the version Cargo.lock actually locks, and the latest stable on crates.io.

Outdated means the locked version is behind the latest stable release. A requirement
such as "1.0.229" is not reported as outdated on its own, because the lock file is
what gets built. Path dependencies and crates patched in [patch.crates-io] are skipped.
"""
import collections
import os
import tomllib

from _common import check_item, emit, getjson, read, run, semver

DEP_TABLES = ("dependencies", "dev-dependencies", "build-dependencies")


def manifests():
    """The root manifest and every workspace member's manifest."""
    root = tomllib.loads(read("Cargo.toml"))
    yield root
    for member in root.get("workspace", {}).get("members", []):
        yield tomllib.loads(read(os.path.join(member, "Cargo.toml")))


def direct_requirements():
    """(name -> requirement) for every crates.io dependency, plus the set of patched names."""
    root = tomllib.loads(read("Cargo.toml"))
    patched = set(root.get("patch", {}).get("crates-io", {}))
    reqs = {}
    for manifest in manifests():
        tables = [manifest.get(t, {}) for t in DEP_TABLES]
        tables += [target.get(t, {}) for target in manifest.get("target", {}).values() for t in DEP_TABLES]
        tables.append(manifest.get("workspace", {}).get("dependencies", {}))
        for table in tables:
            for key, spec in table.items():
                if isinstance(spec, str):
                    version, name = spec, key
                elif isinstance(spec, dict) and "version" in spec and "path" not in spec:
                    version, name = spec["version"], spec.get("package", key)
                else:
                    continue  # path or workspace-inherited entries
                reqs.setdefault(name, version)
    return reqs, patched


def locked_versions():
    lock = tomllib.loads(read("Cargo.lock"))
    versions = collections.defaultdict(list)
    for pkg in lock.get("package", []):
        versions[pkg["name"]].append(pkg["version"])
    return versions


def latest_stable(name):
    return getjson(f"https://crates.io/api/v1/crates/{name}")["crate"]["max_stable_version"]


def main():
    reqs, patched = direct_requirements()
    locked = locked_versions()
    for name in sorted(reqs):
        requirement = reqs[name]
        if name in patched:
            emit("rust-crates", name, None, None, "patched locally in [patch.crates-io]")
            continue
        if name not in locked:
            emit("rust-crates", name, None, None, f"requirement {requirement}; not in Cargo.lock")
            continue
        versions = sorted(locked[name], key=lambda v: semver(v) or (0, 0, 0))
        note = f"requirement {requirement}"
        if len(versions) > 1:
            note += f"; {len(versions)} locked versions, newest compared"
        check_item("rust-crates", name, versions[-1], lambda n=name: latest_stable(n), note)


if __name__ == "__main__":
    run("rust-crates", main)
