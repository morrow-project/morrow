"""Shared helpers for the plumbing-upgrade checks. Read-only: nothing here writes to the repo."""
import glob
import hashlib
import json
import os
import urllib.request

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))

# Lock files are regenerated only by cargo (see SKILL.md), never by these checks.
LOCK_GLOBS = ["Cargo.lock"]


def lock_snapshot(root=ROOT):
    """sha256 of every lock file, so run_all can prove the checks changed none of them."""
    snap = {}
    for pattern in LOCK_GLOBS:
        for path in sorted(glob.glob(os.path.join(root, pattern))):
            with open(path, "rb") as f:
                snap[os.path.relpath(path, root)] = hashlib.sha256(f.read()).hexdigest()
    return snap


def read(rel):
    with open(os.path.join(ROOT, rel)) as f:
        return f.read()


def get(url, headers=None, timeout=30):
    req = urllib.request.Request(url, headers={"User-Agent": "plumbing-upgrade-check", **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read()


def getjson(url, headers=None):
    return json.loads(get(url, headers))


def semver(v):
    """(major, minor, patch) for a plain x.y[.z] version, or None for anything else."""
    parts = (v or "").split(".")
    if len(parts) not in (2, 3) or not all(p.isdigit() for p in parts):
        return None
    return tuple(int(p) for p in parts + ["0"] * (3 - len(parts)))


def emit(ecosystem, item, current, latest, note=""):
    if latest is None:
        status = "unknown"
    elif current == latest:
        status = "up-to-date"
    else:
        status = "outdated"
    cur, lat = semver(current), semver(latest)
    major = bool(cur and lat and cur[0] != lat[0])
    print(json.dumps({"ecosystem": ecosystem, "item": item, "current": current,
                      "latest": latest, "status": status, "major": major, "note": note}))


def check_item(ecosystem, item, current, fetch_latest, note=""):
    """Emit one line; a failing lookup is reported as unknown instead of stopping the run."""
    try:
        emit(ecosystem, item, current, fetch_latest(), note)
    except Exception as e:  # network or parse failure for one item
        emit(ecosystem, item, current, None, f"lookup failed: {e}")


def run(ecosystem, fn):
    """Run one check; a failure becomes an error line so the other checks still run."""
    try:
        fn()
    except Exception as e:
        print(json.dumps({"ecosystem": ecosystem, "item": "*", "current": None, "latest": None,
                          "status": "error", "major": False, "note": str(e)}))
