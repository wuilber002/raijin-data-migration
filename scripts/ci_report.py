"""Summarize pytest timings and failure identities without publishing raw errors."""
from pathlib import Path
import xml.etree.ElementTree as ET


def read(root):
    failed, times = set(), {}
    for index in range(6):
        path = root / f"full-{index}" / "results.xml"
        if not path.exists():
            return None
        for case in ET.parse(path).iter("testcase"):
            name = case.get("classname", "") + "::" + case.get("name", "")
            times[name] = float(case.get("time", "0"))
            if case.find("failure") is not None or case.find("error") is not None:
                failed.add(name)
    return failed, times


def report():
    current = read(Path("reports"))
    if current is None:
        raise SystemExit("Incomplete regression: expected all six reports")
    failed, times = current
    previous = read(Path("previous"))
    print(f"## Regression: {len(times)} cases, {len(failed)} failures/errors")
    if previous is None:
        print("No complete baseline available. Failures are unclassified.")
    else:
        old = previous[0]
        print(f"New: {len(failed-old)} | Repeated: {len(old & failed)} | "
              f"Previously failing, now absent from failure list: {len(old-failed)}")
    print("### Failures")
    for name in sorted(failed):
        tag = "unclassified" if previous is None else "repeated" if name in previous[0] else "new"
        print(f"- {tag}: `{name.replace(chr(96), '')[:200]}`")
    print("### Slowest cases")
    for name in sorted(times, key=times.get, reverse=True)[:25]:
        print(f"- {times[name]:.2f}s: `{name.replace(chr(96), '')[:200]}`")


if __name__ == "__main__":
    report()
