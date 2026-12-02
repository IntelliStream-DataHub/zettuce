#!/usr/bin/env python3
"""Validate Zettuce GitHub Pages HTML integrity: links, anchors, language tabs, and charts."""

from __future__ import annotations

from html.parser import HTMLParser
from pathlib import Path
import sys

SITE_DIR = Path(__file__).resolve().parent.parent / "site"
EXPECTED_LANGS = ["java", "rust", "python", "c"]


class PageInspector(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.ids: set[str] = set()
        self.links: list[tuple[str, str]] = []
        self.in_tabs = False
        self.tabs_depth = 0
        self.tab_groups: list[tuple[list[str], list[str]]] = []
        self._cur_tabs: list[str] = []
        self._cur_panels: list[str] = []
        self.chart_lens: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        amap = dict(attrs)
        if amap.get("id"):
            self.ids.add(amap["id"])  # type: ignore[arg-type]
        if tag in ("a", "link") and amap.get("href"):
            self.links.append((tag, amap["href"]))  # type: ignore[arg-type]
        if tag in ("img", "script") and amap.get("src"):
            self.links.append((tag, amap["src"]))  # type: ignore[arg-type]

        cls = (amap.get("class") or "").split()
        if tag == "div" and "tabs" in cls:
            self.in_tabs = True
            self.tabs_depth = 1
            self._cur_tabs = []
            self._cur_panels = []
        elif self.in_tabs and tag == "div":
            self.tabs_depth += 1

        if self.in_tabs:
            role = amap.get("role")
            key = amap.get("data-key")
            if role == "tab" and key:
                self._cur_tabs.append(key)
            elif role == "tabpanel" and key:
                self._cur_panels.append(key)

        if tag == "tr" and amap.get("data-len") is not None:
            self.chart_lens.append(amap["data-len"])  # type: ignore[arg-type]

    def handle_endtag(self, tag: str) -> None:
        if self.in_tabs and tag == "div":
            self.tabs_depth -= 1
            if self.tabs_depth == 0:
                self.in_tabs = False
                self.tab_groups.append((self._cur_tabs, self._cur_panels))


def main() -> int:
    html_files = sorted(SITE_DIR.rglob("*.html"))
    if not html_files:
        print("ERROR: no HTML files found in site/", file=sys.stderr)
        return 1

    parsed: dict[Path, PageInspector] = {}
    errors: list[str] = []

    for f in html_files:
        p = PageInspector()
        p.feed(f.read_text(encoding="utf-8"))
        parsed[f.resolve()] = p

        for idx, (tabs, panels) in enumerate(p.tab_groups, start=1):
            if tabs != EXPECTED_LANGS:
                errors.append(f"{f.relative_to(SITE_DIR)} tab group #{idx}: tabs={tabs}, expected {EXPECTED_LANGS}")
            if panels != EXPECTED_LANGS:
                errors.append(f"{f.relative_to(SITE_DIR)} tab group #{idx}: panels={panels}, expected {EXPECTED_LANGS}")

        for raw_len in p.chart_lens:
            try:
                val = float(raw_len)
                if not (0.0 < val <= 1.0):
                    errors.append(f"{f.relative_to(SITE_DIR)}: chart data-len={raw_len} out of (0, 1]")
            except ValueError:
                errors.append(f"{f.relative_to(SITE_DIR)}: invalid chart data-len={raw_len}")

    for f, p in parsed.items():
        for tag, target in p.links:
            if target.startswith(("http://", "https://", "mailto:", "data:")):
                continue
            path_part, _, frag = target.partition("#")
            dest = (f.parent / path_part).resolve() if path_part else f
            if not dest.exists():
                errors.append(f"{f.relative_to(SITE_DIR)}: broken {tag} target '{target}'")
                continue
            if frag and dest in parsed and frag not in parsed[dest].ids:
                errors.append(f"{f.relative_to(SITE_DIR)}: broken anchor '#{frag}' in '{target}'")

    if errors:
        for err in errors:
            print("FAIL:", err, file=sys.stderr)
        return 1

    total_tabs = sum(len(p.tab_groups) for p in parsed.values())
    total_bars = sum(len(p.chart_lens) for p in parsed.values())
    print(f"OK: {len(html_files)} pages, {total_tabs} synced language tab groups, {total_bars} chart bars verified.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
