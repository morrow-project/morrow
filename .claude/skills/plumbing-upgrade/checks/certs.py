"""Mozilla CA bundle (curl.se/ca): pinned date vs the newest bundle curl publishes.

Also checks that the pinned integrity matches curl's published sha256 for the pinned file.
"""
import base64
import re

from _common import check_item, get, read, run

INDEX = "https://curl.se/docs/caextract.html"
PIN_FILE = "bzlmods/certs.MODULE.bazel"


def pinned():
    text = read(PIN_FILE)
    date = re.search(r'url = "https://curl\.se/ca/cacert-(\d{4}-\d{2}-\d{2})\.pem"', text).group(1)
    integrity = re.search(r'integrity = "sha256-([^"]+)"', text).group(1)
    return date, base64.b64decode(integrity).hex()


def newest_date():
    """Dates are ISO, so the lexical maximum is the newest bundle listed on curl's page."""
    return max(set(re.findall(r"cacert-(\d{4}-\d{2}-\d{2})\.pem", get(INDEX).decode())))


def pin_note(date, want_sha256):
    try:
        got = get(f"https://curl.se/ca/cacert-{date}.pem.sha256").decode().split()[0]
    except Exception as e:
        return f"could not fetch upstream checksum: {e}"
    if got == want_sha256:
        return "pinned checksum matches curl's published sha256"
    return f"PINNED CHECKSUM MISMATCH: curl publishes {got}"


def main():
    current, want_sha256 = pinned()
    check_item("certs", "mozilla CA bundle (curl.se/ca/cacert)", current, newest_date,
               pin_note(current, want_sha256))


if __name__ == "__main__":
    run("certs", main)
