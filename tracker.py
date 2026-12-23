"""
tracker.py
Main entry point. Loads active centers, dispatches to the right fetcher,
diffs against snapshots, notifies on changes.

Usage:
    python tracker.py                    # run all active centers
    python tracker.py aku_tuam eu_taum   # run only these centers
    python tracker.py --check            # connectivity check only, no scraping

Reading the sites is slow, writing the result is fast. staging_ops.py runs them
separately so that edits made in the panel meanwhile are never overwritten:
    python tracker.py --fetch out.json [ids]   # only read the sites
    python tracker.py --apply out.json         # only write what was read
"""

from __future__ import annotations

import json
import os
import socket
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

from diff_engine import diff, load_snapshot, save_snapshot
from notifier import notify, notify_manual, notify_error, notify_merge
import json_exporter
from json_exporter import export_center

from fetchers import html_table, html_then_pdf, manual, taum, barum, cutam, bitam, daytam, gazi_gutmam, hacettepe_hunitek, gaun_ulutem

FETCHERS = {
    "html_table":    html_table.fetch,
    "html_then_pdf": html_then_pdf.fetch,
    "manual":        manual.fetch,
    # "html_dynamic": html_dynamic.fetch,  # coming later (ODTÜ MERLAB)

    # Center-specific fetchers
    "taum":          taum.fetch,
    "barum":         barum.fetch,
    "cutam":         cutam.fetch,
    "bitam":         bitam.fetch,
    "daytam":        daytam.fetch,
    "gazi_gutmam":   gazi_gutmam.fetch,
    "hacettepe_hunitek": hacettepe_hunitek.fetch,
    "gaun_ulutem":   gaun_ulutem.fetch,
}

CONFIG_PATH    = Path(__file__).parent / "config" / "centers.json"
PROBE_TIMEOUT  = 15  # generous timeout for the pre-check probe


# ── Connectivity probe ────────────────────────────────────────────────────────

def probe(center: dict) -> bool:
    """Return True if the center's host accepts a TCP connection."""
    if center.get("fetch_method") == "manual":
        return True
    url  = center.get("pricing_url") or center.get("url", "")
    host = urlparse(url).hostname
    if not host:
        return True
    try:
        sock = socket.create_connection((host, 443), timeout=PROBE_TIMEOUT)
        sock.close()
        return True
    except OSError:
        return False


def print_connectivity_report(centers: list[dict]) -> None:
    """--check mode: probe every center and report, then exit."""
    print("🔌 Connectivity check\n")
    all_ok = True
    for c in centers:
        url = c.get("pricing_url") or c.get("url", "")
        ok  = probe(c)
        icon = "✅" if ok else "❌"
        print(f"  {icon} {c['name']:<22} {url}")
        if not ok:
            all_ok = False
            print("       → Unreachable from this network.")
            print("         GitHub Actions (Azure) will likely reach it fine.\n")
    print()
    if all_ok:
        print(f"  All {len(centers)} center(s) reachable. Safe to run locally.")
    else:
        print(
            "  ⚠️  One or more centers unreachable locally.\n"
            "     Push to GitHub and use Actions → 'Run workflow' instead."
        )


# ── Centers loader ────────────────────────────────────────────────────────────

def load_centers(target_ids: list[str] | None = None) -> list[dict]:
    """
    config/centers.json says HOW a center is read. Name and links are edited in
    the panel (data/centers.json), so those values win when present.
    """
    centers = json.loads(CONFIG_PATH.read_text(encoding="utf-8"))
    index   = json_exporter.DATA_DIR / "centers.json"
    panel   = {c["id"]: c for c in json.loads(index.read_text(encoding="utf-8"))} if index.exists() else {}

    for c in centers:
        edited = panel.get(c["id"], {})
        for field in ("name", "url", "pricing_url"):
            if edited.get(field):
                c[field] = edited[field]
        if edited.get("active") is False:
            c["active"] = False

    if target_ids:
        return [c for c in centers if c["id"] in target_ids]
    return [c for c in centers if c.get("active", False)]


# ── Reading ───────────────────────────────────────────────────────────────────

def fetch_one(center: dict) -> dict:
    """Read one site. Returns {"result": ...} or {"error": ...}; never raises."""
    method = center["fetch_method"]
    if method == "html_table" and html_then_pdf.is_pdf_url(center.get("pricing_url") or ""):
        method = "html_then_pdf"   # the link was changed to a PDF in the panel
    if method not in FETCHERS:
        return {"error": f"'{method}' yöntemi henüz desteklenmiyor."}
    try:
        return {"result": FETCHERS[method](center)}
    except Exception as e:
        notify_error(center, e)
        return {"error": explain(e)}


def fetch_all(centers: list[dict]) -> dict[str, dict]:
    with ThreadPoolExecutor(max_workers=6) as pool:
        return dict(zip([c["id"] for c in centers], pool.map(fetch_one, centers)))


def explain(e: Exception) -> str:
    """Short reason shown in the review panel."""
    text = f"{type(e).__name__}: {e}"
    if "CERTIFICATE" in text.upper() or "SSLError" in text:
        return "Sitenin güvenlik sertifikası geçersiz veya süresi dolmuş."
    if "Timeout" in text or "timed out" in text:
        return "Siteye bağlanılamadı (zaman aşımı)."
    if "ConnectionError" in text:
        return "Siteye bağlanılamadı."
    if "HTTPError" in text:
        return f"Site hata verdi: {str(e)[:80]}"
    return str(e)[:200] or type(e).__name__


# ── Writing ───────────────────────────────────────────────────────────────────

def apply_one(center: dict, outcome: dict) -> bool:
    """
    Write one center's result. Returns False if it failed. A failure never
    stops the other centers.
    """
    result = outcome.get("result")
    if result and result.get("manual"):
        notify_manual(center)
        return True

    previous = load_snapshot(center["id"])
    error, report = outcome.get("error"), None
    if result:
        try:
            diff_report = diff(center["id"], result)
            notify(center, diff_report)
            report = export_center(center, result, diff_report, previous)
            notify_merge(center, report)
            # Last: if anything above fails, the change is detected again next run
            save_snapshot(result)
        except Exception as e:
            notify_error(center, e)
            error = explain(e)
    _save_status(center, error, report, previous)
    return error is None


def _save_status(center: dict, error: str | None, report: dict | None, previous: dict | None) -> None:
    """data/scan_status.json — shown per center in the review panel."""
    path   = json_exporter.DATA_DIR / "scan_status.json"
    status = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
    now    = datetime.now(timezone.utc).isoformat(timespec="seconds")
    entry  = status.setdefault(center["id"], {})
    entry.setdefault("last_success", (previous or {}).get("snapshot_time"))
    entry.update({
        "last_attempt": now,
        "ok":           error is None,
        "error":        error,
        "source":       os.environ.get("SCAN_SOURCE", "github" if os.environ.get("GITHUB_ACTIONS") else "local"),
    })
    if report is not None:
        entry["last_success"] = now
        entry["changes"] = {k: len(report[k]) for k in ("updated", "added", "removed")}
        entry["matched"] = report["matched"]   # [found on the page, in the list]
        # Warnings stay until someone clears them in the panel
        notes = entry.get("unresolved", [])
        known = {n["text"] for n in notes}
        notes += [{"date": now[:10], "text": t} for t in report["unresolved"] if t not in known]
        entry["unresolved"] = notes
    path.write_text(json.dumps(status, ensure_ascii=False, indent=2), encoding="utf-8")


def apply_all(centers: list[dict], outcomes: dict[str, dict]) -> list[str]:
    """Returns the names of the centers that could not be updated."""
    return [c["name"] for c in centers if c["id"] in outcomes and not apply_one(c, outcomes[c["id"]])]


# ── Entry point ───────────────────────────────────────────────────────────────

def main() -> None:
    args  = sys.argv[1:]
    mode  = next((a for a in args if a in ("--check", "--fetch", "--apply")), None)
    names = [a for a in args if not a.startswith("--")]
    file  = Path(names.pop(0)) if mode in ("--fetch", "--apply") else None

    if mode == "--apply":
        outcomes = json.loads(file.read_text(encoding="utf-8"))
        centers  = load_centers(list(outcomes)) if outcomes else []
    else:
        centers = load_centers(names)

    if not centers:
        print(f"No active centers found{f' matching: {names}' if names else ''}.")
        if names:
            sys.exit(2)
        if file and mode == "--fetch":
            file.write_text("{}", encoding="utf-8")
        return

    if mode == "--check":
        print_connectivity_report(centers)
        return

    if mode != "--apply":
        print(f"Running tracker for {len(centers)} center(s)...\n")
        outcomes = fetch_all(centers)
        if mode == "--fetch":
            file.write_text(json.dumps(outcomes, ensure_ascii=False), encoding="utf-8")
            return

    failed = apply_all(centers, outcomes)
    if failed:
        print(f"❌ {len(failed)}/{len(centers)} merkez okunamadı: {', '.join(failed)}")
    if mode != "--apply" and len(failed) == len(centers):
        sys.exit(1)


if __name__ == "__main__":
    main()
