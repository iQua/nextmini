"""Checks the links of the documentation. Run with python3 utils/docs_links.py.

It covers links and anchors between the pages, their images, the menu, the old addresses in docs/src/lib/moved.ts, and
links to the pages from files elsewhere in the repository.
"""

import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs/content/docs"
MOVED = ROOT / "docs/src/lib/moved.ts"
FENCE = re.compile(r"^ *(```+|~~~+).*?^ *\1 *$", re.M | re.S)


def heading_ids(text):
    """The ids that Fumadocs gives the headings. `## Title [#id]` sets one by hand."""
    ids, seen = set(), {}
    for title in re.findall(r"^#{1,6} +(.+?) *$", FENCE.sub("", text), re.M):
        if own := re.search(r"\[#([\w-]+)\]$", title):
            ids.add(own[1])
            continue
        title = re.sub(r"\[([^]]*)\]\([^)]*\)", r"\1", title)
        slug = re.sub(r"[^\w\- ]", "", title.lower()).replace(" ", "-")
        count = seen.get(slug, -1) + 1
        seen[slug] = count
        ids.add(f"{slug}-{count}" if count else slug)
    return ids


def address(path):
    """docs/content/docs/run/index.md is /docs/run."""
    parts = path.relative_to(DOCS).with_suffix("").parts
    return "/".join(("/docs", *(parts[:-1] if parts[-1] == "index" else parts)))


def moved():
    pages, headings = MOVED.read_text().split("movedHeadings")
    pair = re.compile(r"\['([^']+)', '([^']+)'\]")
    return (
        {f"/docs/{old}": f"/docs/{new}" for old, new in pair.findall(pages)},
        dict(pair.findall(headings)),
    )


def problems():
    files = {address(path): path for path in sorted(DOCS.rglob("*.md*"))}
    ids = {url: heading_ids(path.read_text()) for url, path in files.items()}
    old_pages, old_headings = moved()
    found = []

    def check(where, link):
        page, _, anchor = link.partition("#")
        page = page.rstrip("/")
        if page in old_pages:
            found.append(f"{where}: {link} is an old address, now {old_pages[page]}")
        elif page not in files:
            found.append(f"{where}: no page {link}")
        elif anchor and anchor not in ids[page]:
            found.append(f"{where}: no heading {link}")

    for url, path in files.items():
        where, text = path.relative_to(ROOT), FENCE.sub("", path.read_text())
        for link in re.findall(r"\]\(([^)\s]+)|\bhref=\"([^\"]+)\"", text):
            link = link[0] or link[1]
            if link.startswith("#"):
                link = url + link
            if link.startswith("/docs"):
                check(where, link)
            elif not re.match(r"https?://|/images/", link):
                found.append(f"{where}: {link} should start with /docs or https://")
        images = re.findall(r"/images/[\w.-]+", text)
        for name in re.findall(r"<Figure\s+name=\"([^\"]+)\"", text):
            images += [f"/images/{name}-light.svg", f"/images/{name}-dark.svg"]
        for image in images:
            if not (ROOT / "docs/public" / image[1:]).exists():
                found.append(f"{where}: no image {image}")

    # Every page is in the menu, and the menu has no other names.
    for folder in {path.parent for path in files.values()}:
        menu = json.loads((folder / "meta.json").read_text())["pages"]
        names = {name for name in menu if not name.startswith("---")}
        there = {path.stem for path in folder.glob("*.md*")} | {
            path.name for path in folder.iterdir() if path.is_dir()
        }
        # The first page of a chapter belongs to the title of the chapter.
        if folder != DOCS:
            there.discard("index")
        for name in names ^ there:
            found.append(f"{folder.relative_to(ROOT)}/meta.json and the pages differ: {name}")

    for old, new in old_pages.items():
        check(MOVED.name, new)
        if old in files:
            found.append(f"{MOVED.name}: {old} is a page again")
    for old, new in old_headings.items():
        check(MOVED.name, new)
        page, anchor = old.split("#")
        if page not in files or anchor in ids[page]:
            found.append(f"{MOVED.name}: {old} needs no line, or its page is gone")

    # Files outside docs/ name a page by its file or by its address. plans/ keeps old working notes.
    tracked = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT, text=True)
    for name in tracked.split("\0"):
        path = ROOT / name
        if not name or name.startswith(("docs/", "plans/")) or path == Path(__file__):
            continue
        try:
            text = path.read_text()
        except (UnicodeDecodeError, FileNotFoundError, IsADirectoryError):
            continue
        for file, anchor in re.findall(r"(docs/content/docs/[\w./-]+\.mdx?)(?:#([\w-]+))?", text):
            if not (ROOT / file).exists():
                found.append(f"{name}: no file {file}")
            else:
                check(name, address(ROOT / file) + (f"#{anchor}" if anchor else ""))
        for link in re.findall(r"(?<![\w./$-])/docs/[\w/-]+(?:#[\w-]+)?", text):
            check(name, link)
    return found


if __name__ == "__main__":
    found = problems()
    print("\n".join(found) or "All links of the documentation lead somewhere.")
    raise SystemExit(bool(found))
