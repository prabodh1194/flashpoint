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

Exempt: docs/mockups.html (internal gallery).
Exit 1 on any violation. Run: python3 scripts/check_design.py
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
EXEMPT = {"mockups.html"}
EXTRA_HEX = {
    # mosaic steps, budget plate, security palette blocks, sunburst aqua
    "#87A878", "#B4BAA4", "#B9B4C8", "#E8C86A", "#FF9E6B", "#FF6037",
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

violations = []


def check_tree():
    tokens = (DOCS / "tokens.css").read_text()
    palette = {h.upper() for h in re.findall(r"#[0-9A-Fa-f]{6}", tokens)}
    palette |= EXTRA_HEX
    files = [p for p in DOCS.rglob("*.html") if p.name not in EXEMPT]
    files += [p for p in DOCS.glob("*.css")]
    for p in sorted(files):
        rel = p.relative_to(ROOT)
        text = p.read_text(errors="ignore")
        for i, line in enumerate(text.splitlines(), 1):
            low = line.lower()
            if "box-shadow" in low and "none" not in low:
                violations.append(f"{rel}:{i} shadow: {line.strip()[:90]}")
            if "text-shadow" in low and "none" not in low:
                violations.append(f"{rel}:{i} text-shadow: {line.strip()[:90]}")
            if "backdrop-filter" in low:
                violations.append(f"{rel}:{i} backdrop-filter: {line.strip()[:90]}")
            if "gradient(" in low and not any(a in line for a in GRADIENT_ALLOW):
                violations.append(f"{rel}:{i} unlisted gradient: {line.strip()[:90]}")
            for hx in re.findall(r"#[0-9A-Fa-f]{6}\b", line):
                if hx.upper() not in palette and hx.lower() not in ("#ffffff", "#000000"):
                    violations.append(f"{rel}:{i} off-palette hex {hx}")
            if p.suffix == ".css" and "font-family" in low and p.name != "tokens.css":
                if not re.search(r"font-family:\s*(var\(--|inherit|initial)", line) and "font:" not in low.split("font-family")[0][-12:]:
                    if re.search(r"font-family:\s*['\"]?[A-Za-z]", line):
                        violations.append(f"{rel}:{i} raw font-family (use token): {line.strip()[:90]}")
        if p.suffix == ".html":
            if 'href="tokens.css"' not in text and 'href="../tokens.css"' not in text and "persona.css" not in text and 'href="site.css"' not in text and 'href="../site.css"' not in text:
                violations.append(f"{rel}:1 missing tokens.css/persona.css load")
            if p.name not in ("swatch.html",) and ('class="logo"' not in text or "Join the waitlist" not in text):
                violations.append(f"{rel}:1 navbar spec missing (logo/waitlist)")
            if p.name not in ("swatch.html",) and ("Worksheet" not in text or "Case Study" not in text):
                violations.append(f"{rel}:1 navbar links incomplete")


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
            window = text[max(0, m.start() - 600): m.start() + 600] if start == -1 else text[start: m.start() + 600]
            if "<s>" not in window and "Snowflake" not in window and "sfLbl" not in window:
                line = text[: m.start()].count("\n") + 1
                violations.append(f"{p.relative_to(ROOT)}:{line} multiplier without paired competitor number")


if __name__ == "__main__":
    check_tree()
    check_stat_cards()
    check_badges()
    if violations:
        print(f"DESIGN CHECK: {len(violations)} violation(s)")
        for v in violations:
            print(" -", v)
        sys.exit(1)
    print("DESIGN CHECK: clean")
