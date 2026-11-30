"""Check first-party JavaScript files and inline console scripts with Node.js."""

from html.parser import HTMLParser
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "app" / "static"


class InlineScripts(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=False)
        self.scripts = []
        self._parts = None

    def handle_starttag(self, tag, attrs):
        if tag == "script" and not dict(attrs).get("src"):
            self._parts = []

    def handle_data(self, data):
        if self._parts is not None:
            self._parts.append(data)

    def handle_endtag(self, tag):
        if tag == "script" and self._parts is not None:
            self.scripts.append("".join(self._parts))
            self._parts = None


def check(label: str, source: str) -> bool:
    result = subprocess.run(
        ["node", "--check", "--input-type=commonjs", "-"],
        input=source,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.returncode:
        print(f"{label}:\n{result.stderr}", file=sys.stderr)
        return False
    return True


def main() -> int:
    parser = InlineScripts()
    parser.feed((STATIC / "index.html").read_text(encoding="utf-8"))
    ok = True
    for index, script in enumerate(parser.scripts, 1):
        if not check(f"index.html inline script #{index}", script):
            ok = False
    for path in sorted(STATIC.rglob("*.js")):
        if "vendor" in path.relative_to(STATIC).parts:
            continue
        if not check(str(path.relative_to(ROOT)), path.read_text(encoding="utf-8")):
            ok = False
    if ok:
        print(f"JavaScript syntax OK: {len(parser.scripts)} inline scripts and first-party assets")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
