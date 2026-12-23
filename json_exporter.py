"""
json_exporter.py
After a successful fetch + diff, writes structured JSON files the app reads.

Key improvements over v1:
  - Supports explicit column_map in centers.json to override auto-detection
  - Better price parsing (handles ranges, hourly rates, Turkish formatting)
  - Category inference from section headers when no category column exists
  - Skips known noise rows (page numbers, footers, empty cells)
  - Merges changes into the curated file instead of rebuilding it (price_merge.py)
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from datetime import datetime, timezone

import price_merge

DATA_DIR = Path(__file__).parent / "data"

# Rows whose first cell matches these patterns are noise (page numbers, footers, etc.)
NOISE_PATTERNS = [
    r"^\d+$",              # lone page number
    r"^sayfa\s*\d+",       # "Sayfa 1"
    r"^www\.",             # URLs in footer
    r"^not:",              # footnote markers
    r"^açıklama",          # disclaimer headers
    r"^\*+$",              # rows of asterisks
]


# ── Entry point ───────────────────────────────────────────────────────────────

def export_center(center: dict, result: dict, diff_report: dict,
                  previous: dict | None = None) -> dict:
    """
    Apply what changed on the page since `previous` (the last snapshot) to the
    curated analyses file. Returns the merge report (see price_merge.merge).
    """
    DATA_DIR.mkdir(exist_ok=True)
    (DATA_DIR / "analyses").mkdir(exist_ok=True)
    (DATA_DIR / "history").mkdir(exist_ok=True)

    new_items, new_skipped = parse_source(center, result)
    old_items, old_skipped = parse_source(center, previous) if previous else (None, [])

    if not new_items:
        _print_table_diagnostics(center, result)
        raise ValueError("Sayfada okunabilir fiyat tablosu bulunamadı; veriler korunuyor.")
    _check_not_collapsed(old_items, new_items)

    # A file that exists but cannot be read must stop here, not be replaced.
    path     = DATA_DIR / "analyses" / f"{center['id']}.json"
    existing = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    analyses, report = price_merge.merge(existing.get("analyses", []), old_items, new_items)

    # How much of the list this page can keep up to date
    report["matched"] = [len(price_merge.link(new_items, analyses)), len(analyses)]

    # Rows the parser cannot split reliably: never guess, but say they changed
    if previous:
        known = set(old_skipped)
        report["unresolved"] += [f"Ayrıştırılamayan satır değişti: {r}"
                                 for r in new_skipped if r not in known]

    # Merge manually maintained overrides
    overrides_path = DATA_DIR / "overrides" / f"{center['id']}.json"
    if overrides_path.exists():
        try:
            overrides_data = json.loads(overrides_path.read_text(encoding="utf-8"))
            existing_names = {a["name"] for a in analyses}
            for ov in overrides_data.get("overrides", []):
                if ov.get("name") and ov["name"] not in existing_names:
                    analyses.append(ov)
                    existing_names.add(ov["name"])
        except Exception as exc:
            print(f"  ⚠️  Override dosyası okunamadı ({center['id']}): {exc}")

    _write_analyses(center, analyses, existing)
    _update_history(center, diff_report, analyses, report)
    _rebuild_centers_index()
    return report


def _check_not_collapsed(old_items: list | None, new_items: list) -> None:
    """A page that suddenly lost most of its rows is broken, not repriced."""
    if old_items and len(new_items) < len(old_items) * 0.5:
        raise ValueError(
            f"Sayfadan yalnızca {len(new_items)} analiz okunabildi (önceki: {len(old_items)}). "
            "Sayfa yapısı değişmiş olabilir; veriler korunuyor."
        )


def _print_table_diagnostics(center: dict, result: dict) -> None:
    """
    Called when 0 analyses were parsed. Prints the raw table structure
    so you can identify the correct column indices and update column_map
    in centers.json.
    """
    tables = result.get("tables", [])
    name   = center["name"]

    if not tables:
        print(f"  ⚠️  [{name}] No tables found in page. Possible causes:")
        print(f"       - Page requires JavaScript (dynamic rendering)")
        print(f"       - CSS selector '{center.get('selector', 'table')}' matched nothing")
        print(f"       - Page structure changed since last audit")
        return

    print(f"  ⚠️  [{name}] {len(tables)} table(s) found but 0 analyses parsed.")
    print(f"       Showing first 5 rows of each table to help fix column_map:\n")

    for t_idx, table in enumerate(tables):
        print(f"       ── Table {t_idx} ({len(table)} rows) ──")
        for r_idx, row in enumerate(table[:5]):
            cols = " | ".join(f"[{i}] {str(v)[:30]:<30}" for i, v in enumerate(row))
            print(f"       Row {r_idx}: {cols}")
        if len(table) > 5:
            print(f"       ... ({len(table) - 5} more rows)")
        print()

    print(
        f"       ➡  Update 'column_map' in config/centers.json for '{center['id']}':\n"
        f"          Set 'name' to the column index containing the analysis name,\n"
        f"          and 'price' to the column containing the price (TL amount).\n"
        f"          Set other keys to null if that column doesn't exist.\n"
    )


# ── Analysis parsing ──────────────────────────────────────────────────────────

def parse_source(center: dict, result: dict) -> tuple[list[dict], list[str]]:
    """
    Convert raw table rows into structured Analysis objects.
    Returns (analyses, skipped): `skipped` holds rows that contain prices but
    cannot be split into single analyses reliably.

    Priority:
    1. Use explicit column_map from centers.json if provided
    2. Auto-detect columns by scanning header row for Turkish keywords
    3. Fall back to col-0=name, col-1=price
    """
    analyses: list[dict] = []
    skipped:  list[str]  = []
    seen:     set[tuple] = set()

    def add(name: str, price_raw: str, category: str, unit: str, notes: str) -> None:
        name  = _sanitize_name(name)
        price = _parse_price(price_raw)
        if price is None or _is_noise(name):
            return
        key = (name.lower(), category.lower(), price)
        if key in seen:
            return
        seen.add(key)
        analyses.append({
            "name":     name,
            "category": category,
            "price":    price,
            "currency": "TRY",
            "unit":     unit or _infer_unit(name, price_raw),
            "notes":    notes,
        })

    for table in result.get("tables", []):
        if len(table) < 2:
            continue

        cols = _columns_for(center, table[0])
        current_category = ""

        for r_idx, row in enumerate(table):
            row = [str(c or "").strip() for c in row]

            # Header row — some pages repeat it, with other columns, mid-table
            if _is_header_row(row, first=r_idx == 0):
                cols = _columns_for(center, row)
                continue

            name_col = cols.get("name", 0)
            name_raw = row[name_col] if name_col < len(row) else ""
            price_raw = _price_cell(row, name_col, cols.get("price", 1))

            def cell(field: str) -> str:
                i = cols.get(field)
                return row[i] if i is not None and i < len(row) else ""

            if not price_raw:
                # Section headers are short rows without a price
                if row[0] and len(row[0]) < 80 and _parse_price(row[0]) is None:
                    current_category = _sanitize_name(name_raw)
                continue

            category = cell("category") or current_category

            # One cell may hold several analyses (merged PDF rows)
            prices = PRICE_TOKEN.findall(re.sub(r"\(.*?\)", "", price_raw))
            if len(prices) > 1 and not RANGE.search(price_raw):
                heading, *names = [p.strip() for p in BULLETS.split(name_raw)]
                if len(names) == len(prices):
                    for n, p in zip(names, prices):
                        add(n, p, _sanitize_name(heading), "", "")
                else:
                    skipped.append(f"{name_raw} | {price_raw}")
                continue

            add(BULLETS.sub(" ", name_raw), price_raw, category, cell("unit"), cell("notes"))

    # If tables yielded nothing and raw_text is available, try text-based parsing
    if not analyses and result.get("raw_text") and center.get("pdf_text_fallback"):
        analyses = _parse_pdf_text(result["raw_text"])

    return analyses, skipped


# "2000 TL/Saat", "1.200,00 ₺" — a number that is explicitly money
PRICE_TOKEN = re.compile(r"\d[\d.,]*\s*(?:TL|₺)(?:\s*/\s*[^\d\s]+)?", re.IGNORECASE)
RANGE       = re.compile(r"\d\s*(?:TL|₺)?\s*[-–]\s*\d")
BULLETS     = re.compile(r"[\uf0a7\uf0b7•▪]")


def _columns_for(center: dict, header: list[str]) -> dict:
    """column_name_map (by header text) > column_map (by index) > auto-detect."""
    if center.get("column_name_map"):
        return _resolve_columns_by_name(header, center["column_name_map"])
    return center.get("column_map") or _detect_columns(header)


def _price_cell(row: list[str], name_col: int, price_col: int) -> str:
    """
    Return the price text of a row. Rowspan cells make some rows shorter than
    their header, which shifts the price; then use the last cell with money.
    """
    if price_col < len(row) and _parse_price(row[price_col]) is not None:
        return row[price_col]
    for cell in reversed(row[name_col + 1:]):
        if PRICE_TOKEN.search(cell):
            return cell
    return ""


def _detect_columns(header_row: list[str]) -> dict:
    """Auto-detect column indices from a header row."""
    mapping = {}
    for i, cell in enumerate(header_row):
        c = _tr_lower(cell)
        if any(k in c for k in ["analiz", "test", "hizmet", "ölçüm", "cihaz", "işlem"]):
            mapping.setdefault("name", i)
        elif re.search(r"ücret|fiyat|bedel|tutar|\btl\b|₺", c):
            mapping.setdefault("price", i)
        elif any(k in c for k in ["kategori", "grup", "tür", "alan", "bölüm"]):
            mapping.setdefault("category", i)
        elif any(k in c for k in ["birim", "unit", "süre", "zaman"]):
            mapping.setdefault("unit", i)
        elif any(k in c for k in ["açıklama", "not", "detay", "bilgi"]):
            mapping.setdefault("notes", i)

    # Fallback to positional
    mapping.setdefault("name",  0)
    mapping.setdefault("price", 1)
    return mapping


def _tr_lower(s: str) -> str:
    """Turkish-safe lowercase: handles İ→i and I→ı correctly."""
    return s.replace("İ", "i").replace("I", "ı").lower()


def _resolve_columns_by_name(header_row: list[str], column_name_map: dict) -> dict:
    """
    Find column indices by matching header cell text.
    column_name_map values are substrings to search for in the header (case-insensitive).
    Uses Turkish-aware lowercasing so "İşlem Türü" matches "işlem türü".
    Columns not found fall back to auto-detection.
    """
    auto = _detect_columns(header_row)
    resolved = dict(auto)

    for field, search_text in column_name_map.items():
        if search_text is None:
            resolved[field] = None
            continue
        search_lower = _tr_lower(search_text)
        for i, cell in enumerate(header_row):
            if search_lower in _tr_lower(cell):
                resolved[field] = i
                break

    return resolved


def _is_header_row(row: list[str], first: bool) -> bool:
    """
    Header rows name the columns and contain no price. Analysis names contain
    words like "analiz" too, so the price check matters.
    """
    if any(PRICE_TOKEN.search(c) for c in row) or _parse_price(row[-1]) is not None:
        return False
    text      = _tr_lower(" ".join(row))
    has_price = any(k in text for k in ["ücret", "fiyat", "bedel"])
    if first:
        return has_price or any(k in text for k in ["analiz", "hizmet"])
    # Mid-table: only short labels, not a sentence that mentions "fiyat"
    return has_price and len([c for c in row if c]) > 1 and all(len(c) < 40 for c in row)


def _is_noise(name: str) -> bool:
    if not name:
        return True
    n = name.lower()
    for pat in NOISE_PATTERNS:
        if re.match(pat, n):
            return True
    return False


# Characters that break Shell URL routing or SQLite LIKE matching when in names
_SANITIZE_MAP = {
    "+": "-",
    "&": ",",
    "#": "",
    "?": "",
    "=": "-",
}


def _sanitize_name(name: str) -> str:
    """
    Replace characters that cause problems in Shell navigation or SQLite queries.
    Applied to every analysis name before it is stored in data/analyses/*.json.
    """
    for char, replacement in _SANITIZE_MAP.items():
        name = name.replace(char, replacement)
    return re.sub(r"  +", " ", name).strip()


def _infer_unit(name: str, price_raw: str) -> str:
    """Infer unit from analysis name or price string."""
    n = name.lower()
    p = price_raw.lower()
    if "saat" in n or "saat" in p or "/sa" in p:
        return "saat"
    if "numune" in n or "örnek" in n:
        return "numune"
    if "element" in n:
        return "element"
    return "numune"


def _parse_price(raw: str) -> float | None:
    """
    Parse Turkish-formatted price strings.

    Handles:
      "1.200,00 ₺"   → 1200.0
      "800 TL"        → 800.0
      "1.500"         → 1500.0
      "1,200.00"      → 1200.0
      "1.250.00"      → 1250.0  (decimal point typed as a dot)
      "500-750"       → 500.0  (takes lower bound of range)
      "1.200,00 + KDV"→ 1200.0
      ""              → None
      "İstek üzerine" → None
    """
    if not raw:
        return None

    # Handle "1600 ₺/numune", "1200 ₺/saat", "15.000 ₺/gün" format
    if "/" in raw:
        raw = raw.split("/")[0]

    # Remove currency symbols, KDV notes, whitespace
    cleaned = re.sub(r"[₺TLtl€$\s]", "", raw)
    cleaned = re.sub(r"\+?kdv.*$", "", cleaned, flags=re.IGNORECASE)
    cleaned = re.sub(r"\(.*?\)", "", cleaned)
    cleaned = cleaned.strip()

    if not cleaned:
        return None

    # Handle ranges — take the lower bound
    if "-" in cleaned:
        cleaned = cleaned.split("-")[0].strip()

    cleaned = cleaned.rstrip(".,")   # "4.500 TL." → "4.500"

    if re.match(r"^[1-9]\d{0,2}([.,])\d{3}(\1\d{3})*$", cleaned):
        # thousands separators only: "1.200", "1,200", "1.200.000"
        cleaned = re.sub(r"[.,]", "", cleaned)
    else:
        # The last separator is the decimal one, whatever the style:
        # "1.200,50", "1,200.50", "1.200.50" → 1200.50
        whole, sep, decimals = re.match(r"^(.*?)(?:([.,])([^.,]*))?$", cleaned).groups()
        cleaned = re.sub(r"[.,]", "", whole) + (f".{decimals}" if sep else "")

    try:
        value = float(cleaned)
        if value <= 0:
            return None
        return int(value) if value.is_integer() else value
    except ValueError:
        return None


# ── File writers ───────────────────────────────────────────────────────────────

def _write_analyses(center: dict, analyses: list[dict], existing: dict) -> None:
    output = {
        **existing,
        "center_id":    center["id"],
        "center_name":  center["name"],
        "last_updated": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
        "source_url":   center.get("pricing_url") or center["url"],
        "kdv_note":     "Fiyatlara KDV dahil değildir.",
        "analyses":     analyses,
    }
    path = DATA_DIR / "analyses" / f"{center['id']}.json"
    path.write_text(json.dumps(output, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[{center['name']}] 💾 {len(analyses)} analiz yazıldı → {path.name}")


def _update_history(center: dict, diff_report: dict, analyses: list[dict], report: dict) -> None:
    path = DATA_DIR / "history" / f"{center['id']}.json"

    if path.exists():
        history = json.loads(path.read_text(encoding="utf-8"))
    else:
        history = {"center_id": center["id"], "events": []}

    if diff_report["status"] in ("new", "changed"):
        history["events"].insert(0, {
            "date":           datetime.now(timezone.utc).strftime("%Y-%m-%d"),
            "type":           diff_report["status"],
            "added_rows":     diff_report.get("added_rows",   []),
            "removed_rows":   diff_report.get("removed_rows", []),
            "price_changes":  report["updated"],
            "unresolved":     report["unresolved"],
            "analysis_count": len(analyses),
        })
        history["events"] = history["events"][:50]

    path.write_text(json.dumps(history, ensure_ascii=False, indent=2), encoding="utf-8")



def _parse_pdf_text(raw_text: str) -> list[dict]:
    """
    Fallback text-based parser for bilingual PDFs where pdfplumber table
    extraction produces fragmented or misaligned columns (e.g. DAYTAM).

    Strategy:
    - Scan each line for an analysis code  (e.g. TEM-01*, AFM-03, XRD-02**)
    - Find the associated price in the same or next 3 lines
    - Extract the Turkish analysis name from surrounding text
    - Infer category from all-caps section headers

    Enable by setting  "pdf_text_fallback": true  in centers.json.
    The fetcher must use  html_then_pdf  so raw_text is available in result.
    """
    if not raw_text:
        return []

    # Code pattern: 2-12 uppercase/Turkish chars, dash, 2 digits, 0-3 asterisks
    # (?=\s|[,(]|$) instead of \b so asterisks are included in the match
    CODE_RE  = re.compile(r'(?<![\w*])([A-ZÇĞİÖŞÜa-z]{2,12}-\d{2}[*]{0,3})(?=\s|[,(]|$)')
    PRICE_RE = re.compile(r'\b(\d{1,3}(?:\.\d{3})*,\d{2})\b')
    UNIT_STRIP = re.compile(
        r'\s*(Adet|Piece|Saat|Hour|Gün|Day|Set|Vial|Flask|Jel|Gel|Tüp|Tube|'
        r'Örnek|Sample|Mikroplaka|Microplate|Membran|Membrane|Günlük|Daily)\s*$',
        re.IGNORECASE)

    lines = [l.strip() for l in raw_text.split("\n")]
    analyses: list[dict] = []
    seen:     set[str]   = set()
    current_category     = ""

    for i, line in enumerate(lines):
        if not line:
            continue

        # Section header: all uppercase, short, no code or price
        if (re.match(r"^[A-ZÇĞİÖŞÜ\s\-–/()]{8,}$", line)
                and not CODE_RE.search(line)
                and not PRICE_RE.search(line)
                and len(line.split()) <= 8):
            current_category = line.title()
            continue

        code_m = CODE_RE.search(line)
        if not code_m:
            continue

        # Find price within next 3 lines
        price = None
        for offset in range(0, 4):
            idx = i + offset
            if idx >= len(lines):
                break
            pm = PRICE_RE.search(lines[idx])
            if pm:
                price = _parse_price(pm.group(1))
                break

        if not price:
            continue  # "Daytamla Görüşülecek" or similar — skip

        # Extract name from surrounding text
        after  = PRICE_RE.sub("", line[code_m.end():]).strip()
        after  = UNIT_STRIP.sub("", after).strip()
        before = UNIT_STRIP.sub("", line[:code_m.start()].strip()).strip()

        prev_name = ""
        for j in range(i - 1, max(i - 3, -1), -1):
            prev = lines[j]
            if (prev
                    and not CODE_RE.search(prev)
                    and not PRICE_RE.search(prev)
                    and not re.match(r"^[A-Z\s\-–/()*]{10,}$", prev)):
                cleaned = UNIT_STRIP.sub("", prev).strip()
                if len(cleaned) > 4 and not re.match(r"^[\*\d]", cleaned):
                    prev_name = cleaned
                    break

        name = after if len(after) > 4 else (before if len(before) > 4 else prev_name)

        if not name or len(name) < 4 or re.match(r"^[\*\d]", name):
            continue

        key = f"{name.lower()}_{price}"
        if key in seen:
            continue
        seen.add(key)

        analyses.append({
            "name":     name,
            "category": current_category,
            "price":    price,
            "currency": "TRY",
            "unit":     _infer_unit(name, ""),
            "notes":    "",
        })

    return analyses

def _rebuild_centers_index() -> None:
    """
    Refresh data/centers.json — the file the panel and mobile app read.

    Existing entries are owned by the panel: they are kept (including centers
    that config/centers.json marks inactive because they are maintained by
    hand) and only analysis_count / last_updated are refreshed. Active centers
    from config/centers.json that are missing are added.
    """
    config_path = Path(__file__).parent / "config" / "centers.json"
    centers_cfg = json.loads(config_path.read_text(encoding="utf-8"))
    out_path    = DATA_DIR / "centers.json"
    index       = json.loads(out_path.read_text(encoding="utf-8")) if out_path.exists() else []
    known       = {c["id"] for c in index}

    for c in centers_cfg:
        if c.get("active", False) and c["id"] not in known:
            index.append({
                "id":          c["id"],
                "name":        c.get("name", c["id"]),
                "university":  c.get("university", ""),
                "city":        c.get("city", ""),
                "url":         c.get("url", ""),
                "pricing_url": c.get("pricing_url"),
                "active":      True,
                "reference":   c.get("reference", False),
            })

    for c in index:
        path = DATA_DIR / "analyses" / f"{c['id']}.json"
        data = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}
        c["analysis_count"] = len(data.get("analyses", []))
        c["last_updated"]   = data.get("last_updated")

    out_path.write_text(json.dumps(index, ensure_ascii=False, indent=2), encoding="utf-8")
