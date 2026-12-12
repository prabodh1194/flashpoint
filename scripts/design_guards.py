"""Consolidation guards for check_design.py (shell parity / asset integrity).

Split out of check_design.py to keep both files within code-guard limits.
Each function returns violation strings; check_design.py aggregates them.
"""
import hashlib
import json
import re
from pathlib import Path

CANONICAL_FOOTER_HREFS = [
    "/", "/worksheet.html", "/query-profile.html", "/cost-center.html",
    "/case-study.html", "/snowflake-alternative.html", "/serverless-spark-connect.html",
    "/quickstart.html", "/deploy.html", "/for/platform-engineers.html",
    "/for/cost.html", "/for/security.html", "https://github.com/prabodh1194/flashpoint",
]
INLINE_STYLE_BUDGET = 1024
NOSCRIPT_LOOKBACK = 12  # chars before <style> scanned for a wrapping <noscript>
WEB_FORBIDDEN = [
    "ibm plex", "#ff6b00", "#ff8533", "#30d158", "#ff453a", "#000000",
    "239,68,68", "239, 68, 68", "34,197,94", "34, 197, 94",
    "#22c55e", "#8b93a8", "255, 107, 0", "255,107,0",
]


def footer_violations(rel: Path, text: str) -> list[str]:
    foot = re.search(r"<footer.*?</footer>", text, re.DOTALL)
    hrefs = re.findall(r'href="([^"]+)"', foot.group(0)) if foot else []
    if hrefs != CANONICAL_FOOTER_HREFS:
        return [f"{rel}:1 footer link set diverges from canonical"]
    return []


def inline_style_violations(rel: Path, text: str) -> list[str]:
    out = []
    for m in re.finditer(r"<style[^>]*>(.*?)</style>", text, re.DOTALL):
        if "<noscript>" in text[max(0, m.start() - NOSCRIPT_LOOKBACK):m.start()]:
            continue
        if len(m.group(1)) > INLINE_STYLE_BUDGET:
            out.append(f"{rel}:1 inline <style> over {INLINE_STYLE_BUDGET}B (extract to site.css/book.css)")
    return out


def check_stylesheets_resolve(docs: Path, root: Path, exempt: set[str]) -> list[str]:
    out = []
    if (docs / "persona.css").exists():
        out.append("docs/persona.css: deleted by consolidation (rules live in site.css)")
    for p in sorted(docs.rglob("*.html")):
        if p.name in exempt:
            continue
        text = p.read_text(errors="ignore")
        for ref in re.findall(r'href="([^"]+\.css)"', text):
            if ref.startswith("http"):
                continue
            if not (p.parent / ref).resolve().exists():
                out.append(f"{p.relative_to(root)}:1 local stylesheet missing: {ref}")
    return out


def check_svg_fonts(docs: Path, root: Path) -> list[str]:
    out = []
    for art_dir in ("v3", "v4"):
        for svg in sorted((docs / "art" / art_dir).glob("*.svg")):
            text = svg.read_text(errors="ignore")
            if re.search(r"font-family[^>]{0,80}(Anton|Inter)", text) and "@font-face" not in text:
                out.append(f"{svg.relative_to(root)}:1 poster names Anton/Inter without embedded @font-face")
    return out


def check_comment_balance(docs: Path, root: Path) -> list[str]:
    out = []
    for p in sorted(docs.rglob("*.html")):
        text = p.read_text(errors="ignore")
        if text.count("<!--") != text.count("-->"):
            out.append(f"{p.relative_to(root)}:1 unbalanced HTML comments (stray --> renders as text)")
    return out


def check_web_palette(root: Path) -> list[str]:
    web_src = root / "web" / "src"
    if not web_src.exists():
        return []
    out = []
    for p in sorted(web_src.rglob("*")):
        if p.suffix not in (".jsx", ".js", ".css"):
            continue
        low = p.read_text(errors="ignore").lower()
        for bad in WEB_FORBIDDEN:
            if bad in low:
                out.append(f"{p.relative_to(root)}:1 legacy web palette literal {bad!r}")
    return out


def _file_sha256(path: Path) -> str:
    if not path.exists():
        return "missing"
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check_gist_sync(root: Path) -> list[str]:
    manifest_path = root / ".opencode" / "poster-gist-manifest.json"
    if not manifest_path.exists():
        return [".opencode/poster-gist-manifest.json:1 missing public Gist sync manifest"]
    data = json.loads(manifest_path.read_text())
    hashes: dict[str, str] = data["repo_hashes"]
    drifted = [rel for rel, exp in hashes.items() if _file_sha256(root / rel) != exp]
    if drifted:
        joined = ", ".join(drifted)
        return [f"poster-gist-manifest.json:1 design drifted from public Gist ({joined}) — run: python3 scripts/sync_poster_gist.py --push"]
    return []
