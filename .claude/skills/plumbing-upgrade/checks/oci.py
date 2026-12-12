"""OCI base images (oci.pull): pinned digest vs the digest the tag resolves to today on Docker Hub.

Two checks per image:
- digest moved: the same tag now resolves to a different digest.
- newer tag: a newer tag with the same shape and suffix (same major; Ubuntu is
  limited to even-year LTS releases).
"""
import re
import urllib.error
import urllib.request

from _common import check_item, getjson, read, run

ACCEPT = ", ".join([
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
])


def live_digest(image, tag):
    if "." in image.split("/")[0]:
        raise ValueError("only Docker Hub images are checked automatically")
    repo = image if "/" in image else f"library/{image}"
    token = getjson(f"https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:pull")["token"]
    req = urllib.request.Request(f"https://registry-1.docker.io/v2/{repo}/manifests/{tag}", method="HEAD",
                                 headers={"Authorization": f"Bearer {token}", "Accept": ACCEPT})
    with urllib.request.urlopen(req, timeout=30) as r:
        return r.headers.get("Docker-Content-Digest")


TAG_SHAPE = re.compile(r"(\d+(?:\.\d+)*)(?:-(\S+))?")


def hub_api_tags(repo):
    names, url = [], f"https://hub.docker.com/v2/repositories/{repo}/tags?page_size=100"
    while url:
        page = getjson(url)
        names += [t["name"] for t in page["results"]]
        url = page.get("next")
    return names


def registry_tags(repo):
    """Same data via the registry API, using the token flow that live_digest already relies on."""
    token = getjson(f"https://auth.docker.io/token?service=registry.docker.io&scope=repository:{repo}:pull")["token"]
    return getjson(f"https://registry-1.docker.io/v2/{repo}/tags/list",
                   {"Authorization": f"Bearer {token}"}).get("tags") or []


def docker_hub_tags(repo):
    try:
        return hub_api_tags(repo)
    except urllib.error.HTTPError:  # the Hub listing API returns 403 for some repos
        return registry_tags(repo)


def newer_tag(image, tag):
    """Highest newer tag with the same shape and suffix; returns `tag` if none is newer.

    Same major is required for most images (a major upgrade is reviewed separately).
    Ubuntu is exempt because its major is the year: every later YY.MM tag counts,
    including interim releases.
    """
    if "." in image.split("/")[0]:
        raise ValueError("only Docker Hub images are checked automatically")
    repo = image if "/" in image else f"library/{image}"
    ubuntu = repo == "library/ubuntu"
    m = TAG_SHAPE.fullmatch(tag)
    current = tuple(int(x) for x in m.group(1).split("."))
    suffix = m.group(2)
    candidates = []
    for name in docker_hub_tags(repo):
        cm = TAG_SHAPE.fullmatch(name)
        if not cm or cm.group(2) != suffix:
            continue
        nums = tuple(int(x) for x in cm.group(1).split("."))
        if len(nums) != len(current) or nums <= current:
            continue
        if not ubuntu and nums[0] != current[0]:
            continue
        candidates.append((nums, name))
    return max(candidates)[1] if candidates else tag


def main():
    for block in read("bzlmods/oci.MODULE.bazel").split("oci.pull(")[1:]:
        name = re.search(r'name\s*=\s*"([^"]+)"', block).group(1)
        image = re.search(r'image\s*=\s*"([^"]+)"', block).group(1)
        tag = re.search(r'tag\s*=\s*"([^"]+)"', block).group(1)
        digest = re.search(r'digest\s*=\s*"(sha256:[0-9a-f]+)"', block).group(1)
        check_item("oci", f"{name} ({image}:{tag}) digest", digest, lambda i=image, t=tag: live_digest(i, t),
                   "digest moved for the same tag")
        check_item("oci", f"{name} ({image}) tag", tag, lambda i=image, t=tag: newer_tag(i, t),
                   "newer tag with the same suffix and major")


if __name__ == "__main__":
    run("oci", main)
