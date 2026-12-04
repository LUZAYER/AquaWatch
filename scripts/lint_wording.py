"""Safe-wording linter."""
import re, sys
from pathlib import Path

BANNED = re.compile(r"\b(theft|stealing|fraud|illegal use|culprit|proven|confirmed leak|definitely|certainly|auto-dispatched)\b", re.I)
SCAN = ["backend", "frontend", "app"]


def main():
    root = Path(__file__).resolve().parent.parent
    hits = []
    for rel in SCAN:
        p = root / rel
        if not p.exists():
            continue
        for f in p.rglob("*"):
            if f.is_file() and "vendor" not in f.parts and f.suffix in (".py", ".html", ".md", ".ts", ".tsx", ".js"):
                for i, line in enumerate(f.read_text(encoding="utf-8", errors="ignore").splitlines(), 1):
                    m = BANNED.search(line.replace("illegal_connection_review", ""))
                    if m:
                        hits.append(f"{f.relative_to(root)}:{i}: {m.group(0)}")
    if hits:
        print("VIOLATIONS"); [print(" -", h) for h in hits]; sys.exit(1)
    print("Safe-wording lint PASSED")


if __name__ == "__main__":
    main()
