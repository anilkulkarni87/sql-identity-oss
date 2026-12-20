#!/usr/bin/env python3
"""Validate GitHub Pages docs integrity, reader navigation, and relative links."""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path
from typing import List

_DOC_PAGES_ENTRY_RE = re.compile(r"\{\s*file:\s*'([^']+)'")
_HASH_DOC_RE = re.compile(r"#docs/([A-Za-z0-9._/-]+\.(?:md|txt))")
_MD_LINK_RE = re.compile(r"\[[^\]]+\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")


def _strip_fenced_code(text: str) -> str:
    out: List[str] = []
    in_fence = False
    for line in text.splitlines():
        if re.match(r"^\s*```", line):
            in_fence = not in_fence
            continue
        if not in_fence:
            out.append(line)
    return "\n".join(out)


def verify_pages_site(site_dir: Path) -> List[str]:
    """Return a list of validation errors for the GitHub Pages site directory."""
    errors: List[str] = []
    if not site_dir.is_dir():
        return [f"Site directory not found: {site_dir}"]

    index_path = site_dir / "index.html"
    if not index_path.is_file():
        return [f"Missing {index_path}"]

    index_html = index_path.read_text(encoding="utf-8")
    doc_pages_match = re.search(r"const\s+docPages\s*=\s*\[(.*?)\];", index_html, re.DOTALL)
    if not doc_pages_match:
        return ["Could not locate `const docPages = [...]` in index.html"]

    doc_pages = _DOC_PAGES_ENTRY_RE.findall(doc_pages_match.group(1))
    doc_page_set = set(doc_pages)
    if not doc_pages:
        errors.append("`docPages` array in index.html is empty")

    # 1. Every entry in docPages exists on disk.
    for rel in doc_pages:
        if not (site_dir / rel).is_file():
            errors.append(f"docPages entry missing on disk: {rel}")

    # 2. Every #docs/<file> link in index.html, llms.txt, and *.md exists in docPages and on disk.
    scan_files = [index_path]
    llms_path = site_dir / "llms.txt"
    if llms_path.is_file():
        scan_files.append(llms_path)
    scan_files.extend(sorted(site_dir.glob("*.md")))

    for path in scan_files:
        text = path.read_text(encoding="utf-8")
        check_text = _strip_fenced_code(text) if path.suffix == ".md" else text
        for target in _HASH_DOC_RE.findall(check_text):
            if target not in doc_page_set:
                errors.append(f"{path.name}: `#docs/{target}` is not listed in docPages")
            if not (site_dir / target).is_file():
                errors.append(f"{path.name}: `#docs/{target}` file missing on disk")

    # 3. Relative Markdown links in docs/*.md must not escape site_dir and must resolve.
    for md_path in sorted(site_dir.glob("*.md")):
        clean_md = _strip_fenced_code(md_path.read_text(encoding="utf-8"))
        for raw_target in _MD_LINK_RE.findall(clean_md):
            target = raw_target.strip()
            if target.startswith(("http://", "https://", "mailto:", "#")):
                continue
            path_part = target.split("#", 1)[0]
            if not path_part:
                continue
            if path_part.startswith("../") or "/../" in path_part:
                errors.append(f"{md_path.name}: relative link escapes docs/: {raw_target}")
                continue
            resolved = (md_path.parent / path_part).resolve()
            try:
                resolved.relative_to(site_dir.resolve())
            except ValueError:
                errors.append(f"{md_path.name}: link escapes site root: {raw_target}")
                continue
            if not resolved.exists():
                errors.append(f"{md_path.name}: broken local link: {raw_target}")

    # 4. Internal specs and OS metadata files must not be published.
    if (site_dir / "superpowers").exists():
        errors.append("Internal `superpowers/` directory must not be present in Pages site")
    for ds_store in sorted(site_dir.rglob(".DS_Store")):
        errors.append(f"Unexpected .DS_Store file in Pages site: {ds_store.relative_to(site_dir)}")

    # 5. Auto-generated llms-full.txt must exist and match docPages Markdown sources.
    import importlib.util

    builder_path = Path(__file__).resolve().parent / "build_llms_full.py"
    if builder_path.is_file():
        spec = importlib.util.spec_from_file_location("build_llms_full", builder_path)
        if spec is not None and spec.loader is not None:
            builder = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(builder)
            llms_full_path = site_dir / "llms-full.txt"
            try:
                expected_full = builder.generate_llms_full(site_dir)
                if not llms_full_path.is_file():
                    errors.append("Missing llms-full.txt; run `python3 tools/ci/build_llms_full.py`")
                elif llms_full_path.read_text(encoding="utf-8") != expected_full:
                    errors.append(
                        "llms-full.txt is out of date; run `python3 tools/ci/build_llms_full.py`"
                    )
            except Exception as exc:
                errors.append(f"llms-full.txt validation error: {exc}")

    return errors


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify GitHub Pages docs integrity.")
    parser.add_argument(
        "--site-dir",
        type=Path,
        default=Path("docs"),
        help="Path to the Pages source or staged site directory (default: docs)",
    )
    args = parser.parse_args()

    errors = verify_pages_site(args.site_dir)
    if errors:
        print(f"Pages docs verification failed ({len(errors)} error(s)):", file=sys.stderr)
        for err in errors:
            print(f"  - {err}", file=sys.stderr)
        return 1

    print(f"✓ Pages docs verification passed for {args.site_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
