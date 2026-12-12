#!/usr/bin/env python3
"""Design constitution mechanical check.

Enforces the machine-checkable clauses of design-constitution.md:
  1. No shadows/glow/blur in chrome (box-shadow/text-shadow/backdrop-filter
     other than `none`).
  2. No gradients outside the allowlist (ember wave fields, fire-ring SVG,
     budget barcode). Checked by file+context allowlist below.
  3. Palette: every hex colour in docs CSS/HTML must come from tokens.css
     values or the documented mosaic/field extras in EXTRA_HEX.
  4. Fonts: font-family declarations outside tokens.css may only use the
     design tokens (var(--display/--serif/--ui/--mono)) — no raw font names.
  5. Navbar spec: every public page has the paper nav (logo, 4 links,
     Join the waitlist) and loads tokens.css.
  6. Comparative stats: multiplier badges ("× cheaper/faster") must sit in
     tiles that also show both raw numbers — checked heuristically by
     requiring a struck competitor number (<s>) in the same tile block.
  7. Shell parity: every public page carries the Cloudflare beacon, the
     funnel tracker, an on-page #waitlist target, a same-page nav CTA, the
     canonical footer link set, and aria-current on its own nav link.
  8. No persona.css: one stylesheet system (tokens + site + book). Local
     stylesheet links must resolve to real files.
  9. Poster SVGs that name Anton/Inter must embed @font-face subsets
     (<img> SVGs cannot read page fonts).
  10. Web app (web/src) carries the token palette — no legacy IBM Plex /
      neon-orange / iOS-green literals. Inline <style> blocks over 1KB are
      banned (extract to site.css/book.css).

Exempt: docs/swatch.html (internal palette proof, URL-only).
Exit 1 on any violation. Run: python3 scripts/check_design.py
"""
import re
import sys
from pathlib import Path

from design_guards import (
    check_comment_balance,
    check_gist_sync,
    check_stylesheets_resolve,
    check_svg_fonts,
    check_web_palette,
    footer_violations,
    inline_style_violations,
)

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
EXEMPT = {"mockups.html", "swatch.html"}
NAV_CURRENT = {
    "worksheet.html": "/worksheet.html",
    "query-profile.html": "/query-profile.html",
    "cost-center.html": "/cost-center.html",
    "case-study.html": "/case-study.html",
}
EXTRA_HEX = {
    # mosaic steps, budget plate, security palette blocks, sunburst aqua
    "#87A878", "#B4BAA4", "#B9B4C8", "#E8C86A", "#FF9E6B",
    "#351E1C", "#733635", "#F5F4ED", "#ECECDC", "#A0C9CB", "#AFC5C4",
    "#FFFDF8", "#FFF3E6", "#FFE3D1", "#F7E8D5", "#2A5FA3", "#A9C6E8",
    "#DCE6F5", "#9DB8C9", "#E4570B", "#D3540F", "#A83E0E", "#8F2A0C",
    "#FBEADD", "#E2EFE6", "#F9E8E2", "#F7C59F", "#3E4636", "#2A211C",
    "#45403A", "#5C554B", "#8A8175", "#6E6455", "#3E7A5C", "#5E9C7F",
    "#2E6B4C", "#B3261E", "#1B1E27", "#05060B", "#3A3F4E", "#2A1D16", "#E8DDD0", "#6FA8DC",
    "#A8CDB2", "#8A3A14", "#646E7A", "#0B369A", "#FF8A3D", "#FFB25E",
}
# gradient contexts that are allowed: (substring of the declaration line)
GRADIENT_ALLOW = [
    "150deg",  # terracotta wave fields
    "repeating-linear-gradient(90deg, rgba(22,24,29,.78)",  # budget barcode
    "conic-gradient(var(--terracotta)",  # donut
    "conic-gradient(var(--brand)",  # donut (dark heroes)
    "radial-gradient(120% 90% at 85% 0%",  # ember wave highlight
    "radial-gradient(95% 130% at 8% 115%",  # ember wave depth
    "linear-gradient(90deg, #000 82%, transparent)",  # table-scroll mask affordance (not a colour gradient)
]

FONT_PREFIX_LOOKBACK = 12  # chars before `font-family` scanned for `font:` shorthand
BADGE_WINDOW_CHARS = 600  # HTML slice around multiplier badges for paired competitor number
SNIPPET_LIMIT = 90

violations = []


def _check_css_font(rel: Path, idx: int, line: str, low: str) -> None:
    if "font-family" not in low:
        return
    if re.search(r"font-family:\s*(var\(--|inherit|initial)", line):
        return
    if "font:" in low.split("font-family")[0][-FONT_PREFIX_LOOKBACK:]:
        return
    if re.search(r"font-family:\s*['\"]?[A-Za-z]", line):
        violations.append(f"{rel}:{idx} raw font-family (use token): {line.strip()[:SNIPPET_LIMIT]}")


def _check_chrome_rules(rel: Path, idx: int, line: str, low: str) -> None:
    if "box-shadow" in low and "none" not in low:
        violations.append(f"{rel}:{idx} shadow: {line.strip()[:SNIPPET_LIMIT]}")
    if "text-shadow" in low and "none" not in low:
        violations.append(f"{rel}:{idx} text-shadow: {line.strip()[:SNIPPET_LIMIT]}")
    if "backdrop-filter" in low:
        violations.append(f"{rel}:{idx} backdrop-filter: {line.strip()[:SNIPPET_LIMIT]}")
    if "gradient(" in low and not any(a in line for a in GRADIENT_ALLOW):
        violations.append(f"{rel}:{idx} unlisted gradient: {line.strip()[:SNIPPET_LIMIT]}")


def _check_hex_palette(rel: Path, idx: int, line: str, palette: set[str]) -> None:
    for hx in re.findall(r"#[0-9A-Fa-f]{6}\b", line):
        if hx.upper() not in palette and hx.lower() not in ("#ffffff", "#000000"):
            violations.append(f"{rel}:{idx} off-palette hex {hx}")


def _check_line(p: Path, rel: Path, idx: int, line: str, palette: set[str]) -> None:
    low = line.lower()
    _check_chrome_rules(rel, idx, line, low)
    _check_hex_palette(rel, idx, line, palette)
    if p.suffix == ".css" and p.name != "tokens.css":
        _check_css_font(rel, idx, line, low)


def _check_html_chrome(p: Path, rel: Path, text: str) -> None:
    css_refs = ('href="tokens.css"', 'href="../tokens.css"', 'href="site.css"', 'href="../site.css"')
    if not any(ref in text for ref in css_refs):
        violations.append(f"{rel}:1 missing tokens.css/site.css load")
    if p.name == "swatch.html":
        return
    if 'class="logo"' not in text or "Join the waitlist" not in text:
        violations.append(f"{rel}:1 navbar spec missing (logo/waitlist)")
    if "Worksheet" not in text or "Case Study" not in text:
        violations.append(f"{rel}:1 navbar links incomplete")
    _check_shell_parity(p, rel, text)


def _check_shell_parity(p: Path, rel: Path, text: str) -> None:
    current = NAV_CURRENT.get(p.name)
    checks = [
        ("persona.css" in text, f"{rel}:1 persona.css reference (folded into site.css)"),
        ("cloudflareinsights.com/beacon.min.js" not in text, f"{rel}:1 missing Cloudflare beacon"),
        ("funnel.js" not in text, f"{rel}:1 missing funnel tracker"),
        ("umami" in text.lower(), f"{rel}:1 stray umami snippet (funnel.js is canonical)"),
        ('id="waitlist"' not in text, f"{rel}:1 missing on-page #waitlist target"),
        ('href="#waitlist"' not in text, f"{rel}:1 nav CTA must target same-page #waitlist"),
        (bool(current) and f'href="{current}" aria-current="page"' not in text,
         f"{rel}:1 missing aria-current on own nav link"),
    ]
    violations.extend(msg for bad, msg in checks if bad)
    violations.extend(footer_violations(rel, text))
    violations.extend(inline_style_violations(rel, text))


def _check_file(p: Path, palette: set[str]) -> None:
    rel = p.relative_to(ROOT)
    text = p.read_text(errors="ignore")
    for idx, line in enumerate(text.splitlines(), 1):
        _check_line(p, rel, idx, line, palette)
    if p.suffix == ".html":
        _check_html_chrome(p, rel, text)


def check_tree():
    tokens = (DOCS / "tokens.css").read_text()
    palette = {h.upper() for h in re.findall(r"#[0-9A-Fa-f]{6}", tokens)} | EXTRA_HEX
    files = [p for p in DOCS.rglob("*.html") if p.name not in EXEMPT] + list(DOCS.glob("*.css"))
    for p in sorted(files):
        _check_file(p, palette)


def check_stat_cards():
    css = (DOCS / "site.css").read_text(errors="ignore")
    m = re.search(r"\.outcome \.card > span \{([^}]*)\}", css)
    if not m or "text-transform: uppercase" not in m.group(1):
        violations.append("site.css: outcome stat labels must be uppercase tile labels (label-on-top pattern)")
    m = re.search(r"\.outcome \.card > b \{([^}]*)\}", css)
    if not m or "margin-top: auto" not in m.group(1):
        violations.append("site.css: outcome stat numbers must anchor bottom (margin-top:auto)")


def check_badges():
    # any tile/chip claiming a multiplier must be in a block that also
    # contains a struck competitor number (<s>) or a second number.
    for p in DOCS.glob("*.html"):
        if p.name in EXEMPT:
            continue
        text = p.read_text(errors="ignore")
        for m in re.finditer(r"× (?:cheaper|faster)", text):
            start = text.rfind('class="tile', 0, m.start())
            win_start = max(0, m.start() - BADGE_WINDOW_CHARS) if start == -1 else start
            window = text[win_start : m.start() + BADGE_WINDOW_CHARS]
            if "<s>" not in window and "Snowflake" not in window and "sfLbl" not in window:
                line = text[: m.start()].count("\n") + 1
                violations.append(f"{p.relative_to(ROOT)}:{line} multiplier without paired competitor number")


if __name__ == "__main__":
    check_tree()
    check_stat_cards()
    check_badges()
    violations.extend(check_stylesheets_resolve(DOCS, ROOT, EXEMPT))
    violations.extend(check_svg_fonts(DOCS, ROOT))
    violations.extend(check_web_palette(ROOT))
    violations.extend(check_comment_balance(DOCS, ROOT))
    violations.extend(check_gist_sync(ROOT))
    if violations:
        print(f"DESIGN CHECK: {len(violations)} violation(s)")
        for v in violations:
            print(" -", v)
        sys.exit(1)
    print("DESIGN CHECK: clean")
