"""Turn run_all.py JSON lines (stdin) into a markdown report listing every outdated entry in full."""
import collections
import json
import sys


def main():
    rows = [json.loads(line) for line in sys.stdin if line.startswith("{")]
    by_eco = collections.OrderedDict()
    for r in rows:
        by_eco.setdefault(r["ecosystem"], []).append(r)
    counts = collections.Counter(r["status"] for r in rows)
    print(f"# Plumbing upgrade report\n\nOutdated: {counts['outdated']} · up to date: {counts['up-to-date']} · "
          f"unknown: {counts['unknown']} · errors: {counts['error']}\n")
    print("## Outdated (every entry)\n")
    for eco, items in by_eco.items():
        outdated = [r for r in items if r["status"] == "outdated"]
        if not outdated:
            continue
        print(f"### {eco} ({len(outdated)})\n")
        print("| Item | Current | Latest | Major | Note |\n|---|---|---|---|---|")
        for r in outdated:
            print(f"| {r['item']} | {r['current']} | {r['latest']} | {'yes' if r['major'] else ''} | {r['note']} |")
        print()
    problems = [r for r in rows if r["status"] in ("unknown", "error")]
    if problems:
        print("## Unknown or errors\n")
        print("| Ecosystem | Item | Note |\n|---|---|---|")
        for r in problems:
            print(f"| {r['ecosystem']} | {r['item']} | {r['note']} |")


if __name__ == "__main__":
    main()
