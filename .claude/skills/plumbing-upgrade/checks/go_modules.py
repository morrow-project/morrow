"""Go modules: go.mod versions vs the latest available, via `go list -m -u`."""
import json
import os
import re
import subprocess

from _common import ROOT, emit, read, run


def direct_go_modules():
    """Paths required directly in go.mod (require lines without `// indirect`)."""
    direct, in_block = set(), False
    for line in read("go.mod").splitlines():
        s = line.strip()
        if s == "require (":
            in_block = True
            continue
        if in_block and s == ")":
            in_block = False
            continue
        if in_block:
            body = s
        elif s.startswith("require "):
            body = s[len("require "):]
        else:
            continue
        m = re.match(r"(\S+)\s+v\S+", body)
        if m and "indirect" not in body:
            direct.add(m.group(1))
    return direct


def main():
    # hashicorp/vault pulls in tencentcloud-sdk-go only through the module graph, and
    # sum.golang.org has no go.mod hash for v1.3.227, so `go list -u` fails on retraction
    # checks. Skip checksum-DB lookups for that path only; go.sum still covers the build.
    # -mod=readonly makes Go fail instead of rewriting go.mod or go.sum.
    env = {**os.environ, "GOFLAGS": "-mod=readonly",
           "GONOSUMDB": os.environ.get("GONOSUMDB", "github.com/tencentcloud/*")}
    proc = subprocess.run(["go", "list", "-m", "-u", "-json", "all"], cwd=ROOT, capture_output=True, text=True, env=env)
    if proc.returncode:
        raise RuntimeError(proc.stderr.strip()[:300])
    out = proc.stdout
    decoder, idx, modules = json.JSONDecoder(), 0, []
    while idx < len(out):
        while idx < len(out) and out[idx].isspace():
            idx += 1
        if idx >= len(out):
            break
        obj, idx = decoder.raw_decode(out, idx)
        modules.append(obj)
    direct = direct_go_modules()
    for m in modules:
        if m.get("Main") or not m.get("Version") or m["Path"] not in direct:
            continue
        emit("go-module", m["Path"], m["Version"], m.get("Update", {}).get("Version", m["Version"]))


if __name__ == "__main__":
    run("go-module", main)
