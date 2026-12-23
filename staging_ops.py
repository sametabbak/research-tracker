"""
staging_ops.py
The two operations that write to the repository's branches. Used by GitHub
Actions and by the Mac tool (araclar/fiyat-tara.command).

    python staging_ops.py scan                  # read all active centers → staging
    python staging_ops.py scan aku_tuam         # only these centers
    python staging_ops.py scan --failed         # only centers whose last scan failed
    python staging_ops.py publish               # everything on staging → main
    python staging_ops.py publish aku_tuam      # ONLY this center → main

Works in a temporary worktree, so the current checkout is never touched. If
someone else pushes meanwhile, the work is redone on top of their version.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from datetime import date
from pathlib import Path

ROOT     = Path(__file__).resolve().parent
ATTEMPTS = 6
CENTER_FILES = ["data/analyses/{}.json", "data/overrides/{}.json",
                "data/history/{}.json", "snapshots/{}.json"]
CENTER_LISTS = ["data/centers.json", "config/centers.json"]


def git(*args: str, cwd: Path = ROOT, check: bool = True) -> subprocess.CompletedProcess:
    p = subprocess.run(["git", *args], cwd=cwd, text=True, capture_output=True)
    if check and p.returncode:
        raise RuntimeError(f"git {' '.join(args)}\n{p.stdout}{p.stderr}")
    return p


@contextmanager
def worktree():
    with tempfile.TemporaryDirectory() as tmp:
        tree = Path(tmp) / "tree"
        git("fetch", "origin")
        git("worktree", "add", "--detach", str(tree), "origin/main")
        try:
            yield tree
        finally:
            git("worktree", "remove", "--force", str(tree), check=False)


def checkout_staging(tree: Path) -> None:
    """Latest staging plus anything new on main. Staging wins on conflicts."""
    git("fetch", "origin")
    has_staging = git("rev-parse", "-q", "--verify", "origin/staging", check=False).returncode == 0
    git("reset", "--hard", cwd=tree)
    git("clean", "-fdq", cwd=tree)
    git("checkout", "--detach", "origin/staging" if has_staging else "origin/main", cwd=tree)
    git("merge", "-X", "ours", "--no-edit", "origin/main", cwd=tree)


def check_json(tree: Path) -> None:
    for folder in ("data", "config", "snapshots"):
        for path in (tree / folder).rglob("*.json"):
            json.loads(path.read_text(encoding="utf-8"))


def push(tree: Path, **branches: str) -> bool:
    """Push all branches or none. False if someone else pushed first."""
    p = git("push", "--atomic", "origin", *[f"{sha}:refs/heads/{b}" for b, sha in branches.items()],
            cwd=tree, check=False)
    if p.returncode == 0:
        return True
    if any(w in p.stderr for w in ("rejected", "fetch first", "cannot lock ref", "failed to update ref")):
        print("↻ Dal bu sırada değişti, yeniden deneniyor...")
        return False
    raise RuntimeError(p.stderr)


def head(tree: Path) -> str:
    return git("rev-parse", "HEAD", cwd=tree).stdout.strip()


# ── scan ──────────────────────────────────────────────────────────────────────

def scan(ids: list[str]) -> None:
    def python(*args: str) -> None:
        subprocess.run([sys.executable, *args], cwd=tree, check=True)

    with worktree() as tree:
        checkout_staging(tree)
        status_file = tree / "data/scan_status.json"
        if ids == ["--failed"]:
            status = json.loads(status_file.read_text(encoding="utf-8")) if status_file.exists() else {}
            centers = json.loads((tree / "data/centers.json").read_text(encoding="utf-8"))
            active  = {c["id"] for c in centers if c.get("active", True)}
            ids = [i for i, s in status.items() if not s["ok"] and i in active]
            if not ids:
                print("✅ Okunamayan merkez yok.")
                return

        known   = {c["id"] for c in json.loads((tree / "config/centers.json").read_text(encoding="utf-8"))}
        unknown = [i for i in ids if i not in known]
        if unknown:
            sys.exit(f"❌ Taranamıyor, config/centers.json içinde tanımı yok: {', '.join(unknown)}")

        read = tree.parent / "read.json"
        python("tracker.py", "--fetch", str(read), *ids)          # slow
        outcomes = json.loads(read.read_text(encoding="utf-8"))

        for _ in range(ATTEMPTS):                                  # fast
            checkout_staging(tree)
            python("tracker.py", "--apply", str(read))
            python("sanitize.py")
            python("auto_categorizer.py")
            check_json(tree)
            git("add", "data", "snapshots", cwd=tree)
            if git("diff", "--staged", "--quiet", cwd=tree, check=False).returncode:
                label = f" ({', '.join(ids)})" if ids else ""
                git("commit", "-m", f"chore: tracker run {date.today()}{label}", cwd=tree)
            if push(tree, staging=head(tree)):
                break
        else:
            raise RuntimeError("Sonuçlar staging'e yazılamadı: dal sürekli değişiyor.")

        status = json.loads(status_file.read_text(encoding="utf-8")) if status_file.exists() else {}
        scanned = [i for i in outcomes if i in status and not (outcomes[i].get("result") or {}).get("manual")]
        failed  = [i for i in scanned if not status[i]["ok"]]
        print(f"\n✅ Staging güncellendi. Okunan: {len(scanned) - len(failed)}/{len(scanned)}")
        for i in failed:
            print(f"   ❌ {i}: {status[i]['error']}")
        if len(scanned) > 1 and len(failed) == len(scanned):
            sys.exit(1)


# ── publish ───────────────────────────────────────────────────────────────────

def publish(center: str | None, message: str) -> None:
    with worktree() as tree:
        for _ in range(ATTEMPTS):
            checkout_staging(tree)
            check_json(tree)
            staging = head(tree)

            if center is None:
                git("commit", "--allow-empty", "-m", message, cwd=tree)
                new_main = new_staging = head(tree)
            else:
                git("checkout", "--detach", "origin/main", cwd=tree)
                _copy_center(tree, staging, center)
                git("add", "-A", "data", "config", "snapshots", cwd=tree)
                git("commit", "--allow-empty", "-m", message, cwd=tree)
                new_main = head(tree)
                # Record it on staging too, so both branches share this version
                git("checkout", "--detach", staging, cwd=tree)
                git("merge", "-X", "ours", "--no-edit", new_main, cwd=tree)
                check_json(tree)
                new_staging = head(tree)

            if push(tree, main=new_main, staging=new_staging):
                print(f"✅ Yayınlandı: {center or 'tüm değişiklikler'}")
                return
        raise RuntimeError("Yayınlanamadı: dal sürekli değişiyor.")


def _copy_center(tree: Path, staging: str, center: str) -> None:
    """Bring one center's files and list entries from staging into main."""
    def show(path: str) -> str | None:
        p = git("show", f"{staging}:{path}", cwd=tree, check=False)
        return p.stdout if p.returncode == 0 else None

    for path in [f.format(center) for f in CENTER_FILES] + ["data/keywords.json"]:
        text = show(path)
        if text is not None:
            (tree / path).parent.mkdir(parents=True, exist_ok=True)
            (tree / path).write_text(text, encoding="utf-8")
        else:
            (tree / path).unlink(missing_ok=True)

    for path in CENTER_LISTS:
        theirs = json.loads(show(path) or "[]")
        entry  = next((c for c in theirs if c["id"] == center), None)
        mine   = json.loads((tree / path).read_text(encoding="utf-8"))
        at     = next((i for i, c in enumerate(mine) if c["id"] == center), None)
        if entry and at is not None:
            mine[at] = entry
        elif entry:
            mine.append(entry)
        elif at is not None:
            del mine[at]                     # deleted in the panel
        else:
            continue
        (tree / path).write_text(json.dumps(mine, ensure_ascii=False, indent=2), encoding="utf-8")


def main() -> None:
    command, *args = sys.argv[1:] or [""]
    args = [a for a in " ".join(args).replace(",", " ").split()]
    if any(not re.fullmatch(r"[a-z0-9_]+|--failed", a) for a in args):
        sys.exit("Geçersiz merkez ID.")
    if command == "scan":
        scan(args)
    elif command == "publish" and len(args) <= 1:
        note = os.environ.get("PUBLISH_NOTE") or "İnceleme panelinden onaylandı"
        publish(args[0] if args else None, note)
    else:
        sys.exit(__doc__)


if __name__ == "__main__":
    main()
