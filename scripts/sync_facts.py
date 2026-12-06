#!/usr/bin/env python3
"""Sync and validate docs/facts.json -> docs/facts.js and data-fact spans in docs/*.html."""

import argparse
from dataclasses import dataclass
import json
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
FACTS_JSON = ROOT / 'docs' / 'facts.json'
FACTS_JS = ROOT / 'docs' / 'facts.js'
FACT_RE = re.compile(r'(<[^>]+data-fact="([^"]+)"[^>]*>)([^<]*)(</[^>]+>)')
JS_TEMPLATE = (
    '/* Generated from docs/facts.json by scripts/sync_facts.py — '
    'single source of truth for static charts and data-fact elements. */\n'
    'window.FP_FACTS = __JSON__;\n'
    '(function () {\n'
    '  function lookup(path) {\n'
    '    return path.split(\'.\').reduce(function (o, k) { return o && o[k]; }, window.FP_FACTS);\n'
    '  }\n'
    '  function hydrate() {\n'
    '    document.querySelectorAll(\'[data-fact]\').forEach(function (el) {\n'
    '      var val = lookup(el.getAttribute(\'data-fact\'));\n'
    '      if (val !== undefined && val !== null) el.textContent = String(val);\n'
    '    });\n'
    '  }\n'
    '  if (document.readyState === \'loading\') document.addEventListener(\'DOMContentLoaded\', hydrate);\n'
    '  else hydrate();\n'
    '})();\n'
)


def lookup(facts: dict, dotted: str):
    """Resolve a dotted key path inside the facts dictionary."""
    cur = facts
    for part in dotted.split('.'):
        if not isinstance(cur, dict) or part not in cur:
            return None
        cur = cur[part]
    return cur


@dataclass(frozen=True, kw_only=True)
class RenderedHtml:
    """Rendered HTML content and count of mismatched data-fact spans."""

    text: str
    drifts: int


def render_html_facts(html_path: pathlib.Path, facts: dict) -> RenderedHtml:
    """Return updated HTML text and count of unknown or drifted data-fact spans."""
    rel = html_path.relative_to(ROOT)
    drifts = 0

    def sub_fn(match: re.Match) -> str:
        nonlocal drifts
        val = lookup(facts, match.group(2))
        if val is None:
            print(f'UNKNOWN data-fact "{match.group(2)}" in {rel}', file=sys.stderr)
            drifts += 1
            return match.group(0)
        sval = str(val)
        if match.group(3) != sval:
            drifts += 1
        return f'{match.group(1)}{sval}{match.group(4)}'

    new_text = FACT_RE.sub(sub_fn, html_path.read_text())
    return RenderedHtml(text=new_text, drifts=drifts)


def reconcile_target(path: pathlib.Path, expected: str, mode: str) -> int:
    """Either verify file matches expected or update file on disk; return 1 on check drift."""
    current = path.read_text() if path.exists() else ''
    if current == expected:
        return 0
    if mode == 'check':
        print(f'DRIFT: {path.relative_to(ROOT)} differs from docs/facts.json', file=sys.stderr)
        return 1
    path.write_text(expected)
    return 0


def sync_docs(facts: dict, mode: str) -> int:
    """Sync or check docs/facts.js and all docs/**/*.html data-fact spans."""
    js_text = JS_TEMPLATE.replace('__JSON__', json.dumps(facts, indent=2, ensure_ascii=False))
    drifts = reconcile_target(FACTS_JS, js_text, mode)
    for html_path in sorted((ROOT / 'docs').rglob('*.html')):
        rendered = render_html_facts(html_path, facts)
        if rendered.drifts:
            drifts += reconcile_target(html_path, rendered.text, mode) or rendered.drifts
    return drifts


def main() -> int:
    """CLI entrypoint for facts sync and validation."""
    ap = argparse.ArgumentParser()
    ap.add_argument('--check', action='store_true', help='Fail without writing if any fact disagrees')
    mode = 'check' if ap.parse_args().check else 'write'

    drifts = sync_docs(json.loads(FACTS_JSON.read_text()), mode)
    if mode == 'check' and drifts:
        return 1
    print(f'sync_facts OK (drifts={drifts})')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
