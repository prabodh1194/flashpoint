# Flashpoint Design Constitution

_One design language for every page. If a component disagrees with this
document, the component loses. Source of truth: `docs/tokens.css`,
`docs/site.css`, `docs/book.css` (case-study book)._

## 1. Palette — one blended family, four fields

| Role | Hex | Token | Use |
|------|-----|-------|-----|
| Blue-black | `#0A0C12` | `--bg` | Dark base (homepage hero, footers, dark bands) |
| Deep petrol | `#023661` | `--blue-dark` | Mid-page blue bands, blue mosaic steps 5–6 |
| Gallery blue | `#0B369A` | `--blue-deep` | Vivid blue band (security) |
| Plum / slate | `#3F3A42` / `#76828E` | `--plum` / `--graphite-hi` | Competitor series, borders, muted fills |
| Slate-blue | `#4B607F` | `--slate` | "Before" bars, comparison data |
| Cream paper | `#F2E9DC` | `--paper` | Light bands, case-study book, nav bar (was `#E8D8C9`, lightened) |
| Sage | `#87A878` | mosaic step 3/5 | Mosaic tiles, budget plate field `#B4BAA4` |
| Lilac-grey / Gold | `#B9B4C8` / `#E8C86A` | mosaic steps 4/7 | Mosaic tiles on warm fields |
| Stone linen | `#D9D1CA` | `--paper-2` | Paper panels, tracks |
| Terracotta | `#C34811` | `--terracotta` | Ember fields, accents on paper |
| Burnt orange | `#DB5227` | `--ember-deep` | Mid-ramp fills |
| Fire orange | `#F3701E` | `--brand` | Buttons/fills on dark, fire-ring strokes |
| Ember text | `#FF9E6B` | `--brand-text` | Orange text on dark only (never on cream) |
| On-paper ember | `#8A3A14` | `--brand-on-paper` | Orange text on cream |
| Security set | `#F5F4ED` / `#A0C9CB` / `#E4570B` / `#733635` | `--snow`/`--aqua`/`--toxic`/`--garnet` | Security section tiles (Morning Snow / Aqua Mist / Toxic Orange / Garnet) |
| Cover deep | `#A83E0E` | `--cover-deep` | End stop of cover/ember gradient fields |

Rules: orange is a *ramp* (terracotta → burnt → fire), never neon-on-black.
Text on cream (`--paper` `#F2E9DC`) is always `#16181D` / `#45403A`; small
orange labels (`<18px`) on cream MUST use `--brand-on-paper` `#8A3A14`
(`5.6:1`), never raw `--terracotta` `#C34811` (`4.1:1`) or `--brand-text`
`#FF9E6B` (`1.69:1`, dark fields only). Bright fire-orange `--brand`
`#F3701E` (`.slide-ember`) ALWAYS takes dark ink `#16181D` (`6.7:1`),
never cream `#FFF3E6` (`2.69:1`). Text on dark is `#EDEFF2` / `#C3CAD3` /
`#9AA6B2`. Green `#8FC1A0` means verified/win only. No gradients in chrome
(flat fields); gradients allowed only in ember wave fields (cover + cost
band), fire-ring/sunburst and `docs/art/v3/` energy-orb artwork, donut
rings, and the budget barcode.

## 2. Type

- Display: **Anton** (local `@font-face`), tight leading (0.9–1.08).
  Uppercase on poster/cover titles; subpage H1/H2 are sentence-case.
  Used for H1/H2, poster titles, giant numbers, TOC numbers.
- Serif accent: **Fraunces** italic for emphasised headline words (`em`)
  — the sans/serif contrast from the poster references. Never for body.
- Body/UI: **Inter** (local), 14–17px, 1.55–1.6 line-height
  (14px allowed for card/table/accordion text).
- Mono: system mono for eyebrows, meta labels, data, code.
- Eyebrows/meta: **mono only** (one voice site-wide), 11px, weight 700,
  letter-spacing .14em, uppercase. Colour: tile ink on coloured tiles,
  terracotta on open paper, ember-amber on dark fields. Never a second
  sans eyebrow style (the old Inter-700 label variant is retired).
  Book exception: case-study eyebrows run .18em (TOC .2em) by design.
- Giant numbers: Anton, tabular-nums, the hero of any proof moment.

## 3. Grid & alignment (the non-negotiables)

- Content grid: **1080px** site-wide (persona pages share it; legacy
  `1040` clauses are retired). **Book exemption:** the case-study stage
  is wider by design — 1560px stage, 300px TOC column on the right,
  1160px content wrap — so flowcharts render larger.
- One left edge: nav logo, hero eyebrow, H1, body copy, and section
  headings all start at the grid edge. Nothing hugs the viewport edge,
  nothing centers unless the whole block is centered by design.
- Full-bleed bands break out to `100vw` but keep content padding:
  `padding-inline: max(24px, calc((100vw - 1080px) / 2 + 24px))` (the
  `+24px` matches `.wrap`'s inner padding so band text shares the nav edge).
- Heroes are left-aligned posters. Centered heroes are retired.
- Eyebrows never wrap alone: full-width measure, short text.

## 4. Page structure

- Every page: **paper navbar** → **terracotta gradient cover** (token stops) → alternating
  full-bleed bands (paper / blue / dark / gallery / ember) → footer.
  Covers are always the terracotta wave field (homepage split cover,
  subpage petrol covers retired to mid-page bands only).
- Homepage is the deck: **split cover** (product photo flush-left,
  terracotta type panel right, DJ-poster layout), paper proof, ember cost,
  petrol mechanism, paper product, dark pricing, security [07] on the
  plum field with the security-vault poster (Morning Snow/Aqua/Toxic/Garnet
  accents live inside the artwork), [08] FAQ + waitlist band.
- Case study is the book: cream paper fixed theme throughout
  (Paper ⇄ Ink switcher in the TOC, persisted in localStorage;
  Ink = dark variant of the same components). One topic per view;
  TOC adapts active chapter + progress only — theme is fixed,
  not per-chapter. Bibliography is Ch. 09 (28 entries, no patents);
  internal patent/FTO material never ships here.
- One topic per view (book chapters); one number per hero.

## 5. Navbar (single spec, all pages)

Paper bar, 58px, 2px ink bottom border. Left: sunburst-ring mark +
Anton `FLASHPOINT`. Links: Worksheet / Query Profile / Cost Center /
Case Study (Inter 600, uppercase, `.09em`). Right: GitHub + terracotta
`Join the waitlist` terracotta button. Mobile (≤820px): burger (44px,
checkbox toggle, no JS) opens the link panel incl. GitHub;
at ≤640px the header CTA moves into the panel (bar = mark + burger).
Case-study navbar is the same bar (paper), above the book.

## 6. Components

- **Buttons:** flat rectangles (radius 8–10px), 2px border. Primary =
  fire fill, ink text (terracotta/white in the nav bar and on paper;
  ink-on-fire on the terracotta cover). Split-cover exception: ink fill,
  paper text (homepage reference implementation). Ghost = transparent, ink border.
- **Cards/tiles:** flat solid surface, 1px hairline border, radius
  14–16px, **no shadows, no glow, no blur**. **Mosaic palette:** every
  card grid cycles 7 steps — fire `#F3701E` → cream `#E8D8C9` → sage
  `#87A878` → lilac-grey `#B9B4C8` → white `#FFFDF8` → ember `#FF9E6B`
  → gold `#E8C86A`, ink text on every tile. **Field-aware:** inside
  petrol/gallery-blue sections the same cycle becomes tonal blues
  (gallery → mid-blue → pale → deep petrol → slate → silver) with
  light text on the deep steps.
  Accent top-rule (3px) on principle cards. Label on top, giant Anton
  number anchored bottom. **Card type (canonical, no variants):** label =
  mono 11px/.14em tile-ink (`#8A3A14` on open paper); title = Inter 700
  18px/1.2/-.02em; body = Inter 15px/1.55 `#2A211C` on light tiles; stat =
  Anton 400 anchored bottom; card links = Inter 700 tile-ink, offset
  underline. Book cards keep Anton titles (chapter system) under the same
  mono labels.
- **Editorial rhythm ("Gardens, not prose walls"):** never stack identical
  3-up card grids or multi-paragraph text walls back-to-back. Break up
  sections across `.surf-rows` (oversized Anton `01`/`02` numeral + bold
  title + 58ch body under a 2px ink top rule), `.ledger-rows` (mono 11px
  label + Anton value + note), sage `.budget-plate` (`#B4BAA4` + barcode
  ticks), and planted SVG garden posters (`docs/art/v3/` and `v4/`).
- **Waitlist & TOC parity:** every public page ends with the unified dark
  `slide slide-dark` `#waitlist` band above the canonical 13-link dark
  footer. Navbar active links carry `aria-current="page"`; book TOC active
  chapters carry `aria-current="location"`.
- **Energy discipline** (AI-era principle, poster translation): energy =
  compute, and it is the site's single metaphor. Neutrals (paper/ink/
  slate) carry ~90% of every surface; fire→ember→gold appears only at
  activation moments — running warehouse, landing number, primary CTA,
  verified saving. **State ramp:** suspended/idle/competitor = receded
  petrol-slate → warming terracotta `#C34811` → running fire `#F3701E` →
  surging ember `#FF9E6B` → gold `#E8C86A` → verified sage. Cool ramp
  (petrol→gallery→pale blue) hue-shifts the same way for data/trust
  fields. Ramp intersections (strata overlaps, sunburst) sit at seams
  and hero moments only — never behind text. Motion signals state only:
  pulse while running, recede when done, removed under
  `prefers-reduced-motion`.
- **Colour distribution (reuse is semantic):** every hue has a named
  job and keeps it on every page — petrol `#023661` = foundation/
  mechanism, gallery `#0B369A` = query engine, aqua `#A0C9CB` =
  transport/your-data/suspended, gold `#E8C86A` = cost, garnet
  `#733635` = security-deep, toxic `#E4570B` = security-signal, plum
  `#3F3A42` = vault field, dusty plum `#C4A3B8` = metadata series,
  lilac `#B9B4C8` = warm repeat, sage = verified, ember = surge.
  Adjacent grids **offset** the 7-step cycle (never restart
  fire→cream→sage back-to-back) so the ramp's back half —
  ember/gold/lilac/aqua — actually appears. Product surfaces carry
  one dominant hue (Worksheet fire, Query Profile gallery, Cost
  Center gold) in their card and on their subpage's first stat tile;
  stat grids keep the mosaic cycle. Budget plates (cost page) use the sage
  ledger treatment: hairline rows, barcode ticks, muted trailing digits.
  Cover KPI strips (case-study cover) are number-first by design —
  Anton number, description below — the one documented exception to
  label-on-top.
- **Comparative stats (mandatory):** never show one number alone.
  Every benchmark/stat tile pairs Flashpoint (huge) with the
  competitor number beside it — struck through, labelled
  "Snowflake Small" — or both numbers on one shared-scale bar.
  Multipliers ("50× cheaper") are welcome ONLY as a badge
  alongside both raw numbers — never as the sole claim.
- **Ghost numerals:** outlined oversized chapter numbers (Track-Number
  reference) behind case-study chapter heads, terracotta stroke.
- **Code:** flat — paper pages: white card, 1px border, ink mono,
  terracotta highlights; dark pages: raised panel, hairline border.
  No dark glass slabs, no thick spines. Poster code treatment: ink frame,
  6px fire top-strip, 16px radius (site + book agree).
- **Charts:** flat bars (slate = before/them, terracotta/fire = us,
  sage = verified). One common scale per chart, axis labelled, values
  at bar ends, caveat footnote in-chart. Donuts/bentos allowed; the shuffle visualizer is a static v4 poster (WebGL retired 2026-12).
- **Tables:** accent header row, hairline row rules, mono numerals.
- **Fire rings:** SVG ember-ramp strokes; the only glow in the system.
- **Images:** product screenshots in-palette, flat 1px frame, no shadow.
- **Art assets (`docs/art/`):** agent-produced SVG library, reconciled
  2026-12: sunburst-ring mark, ring-fire, strata-wide (the one strata
  band), `v3/` energy tiles + bar posters + component posters,
  `v4/` case flowcharts + garden posters. Poster SVGs embed subset
  WOFF2 `@font-face` (`scripts/embed_svg_fonts.py`) so `<img>` renders
  carry Anton/Inter on every OS. Retired batch-1 motifs were deleted; legacy
  case originals live in `docs/art/legacy/`. Integrate by placement,
  never as wallpaper behind text blocks.
  Diagrams keep dark insets on light pages (framed cards).
  Case-study flowcharts live in `docs/art/v4/` (1200×800 poster redraws in the v3 grammar:
  Anton heads, fire-vs-slate; v2 batch deleted after the 2026-12
  reconciliation, legacy originals archived in `docs/art/legacy/`).
  `docs/art/v3/` energy artwork may use hue-shift gradients inside
  the artwork only; retired batch-1 motifs were deleted in the
  2026-12 reconciliation (one strata band, one sunburst mark).

## 7. Motion

Scroll-reveal once (fade/translate 16px), bar races animate width once,
counters/timelines static under `prefers-reduced-motion`. No carousels
that fight reading, no parallax. Motion is narrative, not decoration.

## 8. Page inventory & status

| Page | System | Notes |
|------|--------|-------|
| `index.html` | Deck (dark/paper/ember/blue fields) | Reference implementation |
| `case-study.html` | Book (cream, TOC + chapters) | Paper ⇄ Ink switcher; Bibliography Ch. 09 (28 refs, no patents) |
| `worksheet/query-profile/cost-center.html` | Terracotta cover + bands | Cost-center adds sage budget plate |
| `serverless-spark-connect.html`, `snowflake-alternative.html` | Terracotta cover + bands | Left-aligned heroes |
| `quickstart.html`, `deploy.html` | Terracotta cover + bands, flat code | |
| `for/*.html` (persona) | Terracotta cover + bands | Same nav spec |
| `swatch.html` | Palette proof | Internal (URL-only, no nav) |

## 9. Enforcement

- `python3 scripts/check_design.py` must pass before any visual change
  lands (palette, shadows, gradients, fonts, navbar spec, paired stats,
  shell parity, SVG WOFF2 `@font-face` embedding, web app palette, and
  public Gist sync state).
- Standing agents in `.opencode/agents/`:
  - `art-director.md` (flat poster & garden SVG production + WOFF2 embed)
  - `design-reviewer.md` (independent constitution + rendered contrast audit)
  - `content-reviewer.md` (fact/baseline parity against `docs/facts.json`)
  - `design-gist-keeper.md` (generalizes new design decisions into
    `~/.pi/agent/skills/retro-poster-design/` and pushes updates to the
    canonical public GitHub Gist `https://gist.github.com/prabodh1194/3ba2c3f782ff9a48301f6cef7d9a7ee8` via `python3 scripts/sync_poster_gist.py --push`).
- Whenever any design decision, token, component rule, or checker changes,
  run `design-gist-keeper` / `python3 scripts/sync_poster_gist.py --push`
  in the same turn so the public Gist never drifts.
- This document is the spec only where it matches shipped code; when
  they disagree, fix one of them in the same commit.

## 10. Change rule

New components must be expressible as: flat field + Anton/Inter/mono +
one accent + hairline border. If it needs a shadow, a blur, or a second
accent to make sense, redesign the component, not the system.
