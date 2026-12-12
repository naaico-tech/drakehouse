"""Checks the admin panel's templates against rules of docs/design-system.md that a page can break silently:

    python3 control/check_templates.py

- no `colspan` rows: an empty list is a sentence in place of the table, and filterable tables can't take them;
- a `<table data-table>` has a `<thead>` and a `<tbody>`;
- an error paragraph or block (`p.error`, `div.error`) has `role="alert"`, so screen readers announce it.

Prints each problem as file:line and exits non-zero if there are any. Standard library only.
"""
import re
import sys
from pathlib import Path

TEMPLATES = Path(__file__).parent / "templates"


def problems(text: str):
    def line(pos):
        return text.count("\n", 0, pos) + 1
    for m in re.finditer(r"colspan", text):
        yield line(m.start()), "colspan row: show an empty list as a sentence instead of the table"
    for m in re.finditer(r"<table\b[^>]*\bdata-table\b[^>]*>(.*?)</table>", text, re.S):
        if "<thead" not in m.group(1) or "<tbody" not in m.group(1):
            yield line(m.start()), "filterable table without <thead> and <tbody>"
    for m in re.finditer(r"<(p|div)\b[^>]*\bclass=\"error\"[^>]*>", text):
        if 'role="alert"' not in m.group(0):
            yield line(m.start()), f'<{m.group(1)} class="error"> without role="alert"'


def main() -> int:
    found = 0
    for path in sorted(TEMPLATES.glob("*.html")):
        for n, msg in problems(path.read_text()):
            print(f"control/templates/{path.name}:{n}: {msg}")
            found += 1
    return 1 if found else 0


if __name__ == "__main__":
    sys.exit(main())
