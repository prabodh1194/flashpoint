#!/usr/bin/env python3
"""Sync the Retro Poster x Energy Rings design skill to ~/.pi/agent/skills and a public GitHub Gist.

Modes:
  python3 scripts/sync_poster_gist.py --push   # stage skill files, create/update public Gist, write manifest
  python3 scripts/sync_poster_gist.py --check  # exit 1 if repo design files drifted from last Gist push
"""
from dataclasses import dataclass
from datetime import UTC, datetime
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
MANIFEST_PATH = ROOT / ".opencode" / "poster-gist-manifest.json"
SKILL_DIR = Path.home() / ".pi" / "agent" / "skills" / "retro-poster-design"
GIST_DESC = (
    "Retro Poster x Energy Rings — Editorial Design Language Skill "
    "(Tokens, Deck & Book CSS, SVG Art Director, Auditor & Mechanical Linter)"
)

REPO_TO_GIST: dict[str, str] = {
    "design-constitution.md": "design-constitution.md",
    "docs/tokens.css": "tokens.css",
    "docs/site.css": "poster-site.css",
    "docs/book.css": "poster-book.css",
    "docs/swatch.html": "swatch.html",
    ".opencode/agents/art-director.md": "agent-art-director.md",
    ".opencode/agents/design-reviewer.md": "agent-design-reviewer.md",
    ".opencode/agents/design-gist-keeper.md": "agent-gist-keeper.md",
    "scripts/check_design.py": "check_design.py",
    "scripts/design_guards.py": "design_guards.py",
    "scripts/embed_svg_fonts.py": "embed_svg_fonts.py",
}


@dataclass(frozen=True, kw_only=True)
class GistIdentity:
    gist_id: str
    gist_url: str


def _copy_all_to_skill() -> dict[str, str]:
    repo_hashes: dict[str, str] = {}
    for rel_src, dest_name in REPO_TO_GIST.items():
        raw_bytes = (ROOT / rel_src).read_bytes()
        repo_hashes[rel_src] = hashlib.sha256(raw_bytes).hexdigest()
        text = raw_bytes.decode("utf-8")
        if rel_src == "docs/swatch.html":
            text = text.replace('href="site.css"', 'href="poster-site.css"')
        (SKILL_DIR / dest_name).write_text(text, encoding="utf-8")
    return repo_hashes


def _stage_skill_bundle() -> dict[str, str]:
    SKILL_DIR.mkdir(parents=True, exist_ok=True)
    skill_md = SKILL_DIR / "SKILL.md"
    if not skill_md.exists():
        raise FileNotFoundError(f"Missing canonical skill file: {skill_md}")
    return _copy_all_to_skill()


def _create_public_gist(files: list[Path]) -> GistIdentity:
    cmd = ["gh-axi", "gist", "create", "--public", "--desc", GIST_DESC]
    for path in files:
        cmd.extend(["--file", str(path)])
    res = subprocess.run(cmd, check=True, capture_output=True, text=True)
    url_match = re.search(r"https://gist\.github\.com/[^\s\"']+?([0-9a-f]{20,})", res.stdout)
    if url_match:
        return GistIdentity(gist_id=url_match.group(1), gist_url=url_match.group(0))
    id_match = re.search(r"\bid:\s*([0-9a-f]{20,})", res.stdout)
    if not id_match:
        raise RuntimeError(f"Could not parse Gist ID:\n{res.stdout}")
    gid = id_match.group(1)
    return GistIdentity(gist_id=gid, gist_url=f"https://gist.github.com/{gid}")


def _remote_gist_files(gist_id: str) -> set[str]:
    cmd = ["gh-axi", "gist", "view", gist_id, "--files"]
    res = subprocess.run(cmd, check=True, capture_output=True, text=True)
    return {line.strip().lstrip("- ").split(",")[0] for line in res.stdout.splitlines() if line.strip()}


def _update_existing_gist(ident: GistIdentity, files: list[Path], remote: set[str]) -> GistIdentity:
    for path in files:
        if path.name in remote:
            cmd = ["gh-axi", "gist", "edit", ident.gist_id, "--filename", path.name]
            subprocess.run(cmd, input=path.read_text(encoding="utf-8"), check=True, capture_output=True, text=True)
        else:
            cmd = ["gh-axi", "gist", "edit", ident.gist_id, "--add", str(path)]
            subprocess.run(cmd, check=True, capture_output=True, text=True)
    return ident


def _sync_remote(files: list[Path]) -> GistIdentity:
    if not MANIFEST_PATH.exists():
        return _create_public_gist(files)
    existing = json.loads(MANIFEST_PATH.read_text())
    ident = GistIdentity(gist_id=existing["gist_id"], gist_url=existing["gist_url"])
    remote = _remote_gist_files(ident.gist_id)
    return _update_existing_gist(ident, files, remote)


def _write_manifest(ident: GistIdentity, repo_hashes: dict[str, str]) -> None:
    skill_sha = hashlib.sha256((SKILL_DIR / "SKILL.md").read_bytes()).hexdigest()
    manifest = {
        "gist_id": ident.gist_id,
        "gist_url": ident.gist_url,
        "skill_dir": str(SKILL_DIR),
        "synced_at": datetime.now(UTC).isoformat(),
        "skill_md_sha256": skill_sha,
        "repo_hashes": repo_hashes,
    }
    MANIFEST_PATH.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def _push_bundle() -> GistIdentity:
    repo_hashes = _stage_skill_bundle()
    files = [SKILL_DIR / name for name in ["SKILL.md", *REPO_TO_GIST.values()]]
    ident = _sync_remote(files)
    _write_manifest(ident, repo_hashes)
    return ident


def _check_sync() -> int:
    if not MANIFEST_PATH.exists():
        print("GIST SYNC: missing .opencode/poster-gist-manifest.json — run --push")
        return 1
    data = json.loads(MANIFEST_PATH.read_text())
    hashes: dict[str, str] = data["repo_hashes"]
    drifted = [
        rel for rel, exp in hashes.items()
        if not (ROOT / rel).exists() or hashlib.sha256((ROOT / rel).read_bytes()).hexdigest() != exp
    ]
    if drifted:
        print(f"GIST SYNC: drifted ({', '.join(drifted)}) — run: python3 scripts/sync_poster_gist.py --push")
        return 1
    print(f"GIST SYNC: clean ({data['gist_url']})")
    return 0


def main() -> None:
    if "--push" in sys.argv:
        ident = _push_bundle()
        print(f"GIST SYNCED: {ident.gist_url} (id={ident.gist_id})")
        return
    sys.exit(_check_sync())


if __name__ == "__main__":
    main()
