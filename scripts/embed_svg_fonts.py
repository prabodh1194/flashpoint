"""Embed subset @font-face (data-URI WOFF2) into poster SVGs.

Posters load via <img src>, where browsers block access to page fonts,
so Anton/Inter must be embedded per file to render identically everywhere.
Inter sources are variable fonts: instantiate to a static weight, then
subset to the glyphs the file actually uses. Re-run after adding art
under docs/art/v3 or docs/art/v4:
  uv run --with fonttools --with brotli python scripts/embed_svg_fonts.py
"""
import base64
import io
import pathlib
import re
import sys
import xml.etree.ElementTree as ET

from fontTools import subset
from fontTools.ttLib import TTFont
from fontTools.varLib.instancer import instantiateVariableFont

ROOT = pathlib.Path(__file__).resolve().parent.parent / 'docs'
FONT_DIR = ROOT / 'fonts'
INTER_WEIGHTS = {'500', '600', '700', '800'}
_cache = {}


def load_font(family, weight):
    if family == 'Inter':
        font = TTFont(str(FONT_DIR / f'inter-{weight}.woff2'))
        instantiateVariableFont(font, {'wght': int(weight)}, inplace=True)
        return font
    if family == 'Anton':
        return TTFont(str(FONT_DIR / 'anton-400.woff2'))
    return TTFont(str(FONT_DIR / 'fraunces-italic-600.woff2'))


def face_css(family, weight, chars):
    key = (family, weight, chars)
    if key not in _cache:
        font = load_font(family, weight)
        opts = subset.Options(flavor='woff2', layout_features=['kern', 'tnum'], hinting=False)
        sub = subset.Subsetter(options=opts)
        sub.populate(text=chars)
        sub.subset(font)
        buf = io.BytesIO()
        font.save(buf)
        style = 'italic' if family == 'Fraunces' else 'normal'
        b64 = base64.b64encode(buf.getvalue()).decode()
        _cache[key] = (
            f"@font-face{{font-family:'{family}';font-style:{style};font-weight:{weight};"
            f"src:url(data:font/woff2;base64,{b64}) format('woff2');}}"
        )
    return _cache[key]


def names_family(text, family):
    return bool(re.search(r'font-family[^>]{0,80}' + family, text))


def all_weights(text):
    return set(re.findall(r'font-weight\s*=\s*"(\d+)"', text))


def tag_weights(text, family):
    found = set()
    for tag in re.findall(r'<[^>]+>', text):
        if family in tag:
            m = re.search(r'font-weight\s*=\s*"(\d+)"', tag)
            if m:
                found.add(m.group(1))
    return found


def faces_needed(text):
    needed = []
    if names_family(text, 'Anton'):
        needed += [('Anton', w) for w in sorted({'400'} | tag_weights(text, 'Anton'))]
    if names_family(text, 'Inter'):
        needed += [('Inter', w) for w in sorted({'400'} | (all_weights(text) & INTER_WEIGHTS))]
    if names_family(text, 'Fraunces'):
        needed.append(('Fraunces', '600'))
    return needed


def used_chars(text):
    chars = {' '}
    for m in re.finditer(r'<(?:text|tspan|textPath)[^>]*>(.*?)</(?:text|tspan|textPath)>', text, re.DOTALL):
        chars |= set(re.sub(r'<[^>]+>', '', m.group(1)))
    return ''.join(sorted(chars))


def with_faces(text, css):
    m = re.search(r'<svg\b[^>]*>', text)
    assert m, 'no <svg> tag found'
    updated = text[:m.end()] + f'<style><![CDATA[{css}]]></style>' + text[m.end():]
    ET.fromstring(updated)
    return updated


def embed_into(path, dry):
    text = path.read_text()
    if '@font-face' in text:
        print(f'{path.name}: already embedded, skip')
        return
    needed = faces_needed(text)
    if not needed:
        print(f'{path.name}: no display fonts, skip')
        return
    chars = used_chars(text)
    css = ''.join(face_css(fam, w, chars) for fam, w in needed)
    print(f'{path.name}: faces={needed} chars={len(chars)} cssBytes={len(css)}')
    if not dry:
        path.write_text(with_faces(text, css))


def main():
    dry = '--dry' in sys.argv
    targets = sorted((ROOT / 'art' / 'v3').glob('*.svg')) + sorted((ROOT / 'art' / 'v4').glob('*.svg'))
    print(f'{len(targets)} SVGs')
    for path in targets:
        embed_into(path, dry)


if __name__ == '__main__':
    main()
