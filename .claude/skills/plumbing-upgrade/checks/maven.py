"""Maven artifacts in bzlmods/maven.MODULE.bazel vs the release version in Maven Central metadata."""
import re
import xml.etree.ElementTree as ET

from _common import check_item, get, newest, read, run, semver


def artifact_versions(text):
    consts = dict(re.findall(r'^(\w+)\s*=\s*"([^"]+)"', text, re.M))
    found = [(g, a, consts[c]) for g, a, c in re.findall(r'"([\w.\-]+):([\w.\-]+):\{\}"\.format\((\w+)\)', text)]
    found += re.findall(r'"([\w.\-]+):([\w.\-]+):([\w.\-]+)"', text)
    return sorted(set(found))


def release_of(group, artifact):
    root = ET.fromstring(get(f"https://repo1.maven.org/maven2/{group.replace('.', '/')}/{artifact}/maven-metadata.xml"))
    versions = [v.text for v in root.findall("versioning/versions/version")]
    return newest(versions) or root.findtext("versioning/release")


def main():
    for group, artifact, version in artifact_versions(read("bzlmods/maven.MODULE.bazel")):
        if semver(version) is None:
            # A pinned milestone is never "updated" to an older stable release.
            check_item("maven", f"{group}:{artifact}", version, lambda v=version: v,
                       "pinned milestone; check for a newer milestone by hand")
            continue
        check_item("maven", f"{group}:{artifact}", version, lambda g=group, a=artifact: release_of(g, a),
                   "newest stable release; milestones excluded")


if __name__ == "__main__":
    run("maven", main)
