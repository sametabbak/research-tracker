"""
price_merge.py
Applies price changes from a center's page onto the curated analyses list.

The curated file (data/analyses/<id>.json) is the source of truth: names,
categories, units, notes and keyword groups are edited by hand in the review
panel. The tracker therefore never rebuilds that list. It compares the page
with the PREVIOUS SNAPSHOT of the same page and applies only the difference:

  price changed on the page   → update the price of the matching entry
  row appeared on the page    → add an entry
  row disappeared from page   → remove the matching entry
  no confident match          → change nothing, report it for manual review

Everything still goes to staging, so each change is approved in the panel.
"""

from __future__ import annotations

import re
import unicodedata
from collections import defaultdict
from difflib import SequenceMatcher

SAME_PRICE_SIMILARITY = 0.75   # names that differ slightly, price identical
ANY_PRICE_SIMILARITY  = 0.92   # names nearly identical, price may differ


# ── Text helpers ──────────────────────────────────────────────────────────────

def name_key(text: str) -> str:
    """'13 C (Karbon)' and '13C (karbon)' → same key. Turkish-aware."""
    text = unicodedata.normalize("NFKC", text or "")
    text = text.replace("İ", "i").replace("I", "ı").lower()
    return "".join(ch for ch in text if ch.isalnum() or ch in "<>%")


def _digits(text: str) -> list[str]:
    return re.findall(r"\d+", unicodedata.normalize("NFKC", text or ""))


def _similarity(a: str, b: str) -> float:
    return SequenceMatcher(None, name_key(a), name_key(b), autojunk=False).ratio()


def _same_price(a: dict, b: dict) -> bool:
    try:
        return round(float(a["price"]) * 100) == round(float(b["price"]) * 100)
    except (KeyError, TypeError, ValueError):
        return False


def _contains(a: dict, b: dict) -> bool:
    short, long = sorted((name_key(a["name"]), name_key(b["name"])), key=len)
    return len(short) >= 4 and short in long


# ── Matching ──────────────────────────────────────────────────────────────────

def _pair_unique(left: list[dict], right: list[dict], pairs: dict[int, int], test) -> None:
    """Pair items where `test` holds for exactly one candidate on BOTH sides."""
    used = set(pairs.values())
    free_l = [i for i in range(len(left)) if i not in pairs]
    free_r = [j for j in range(len(right)) if j not in used]
    fwd, back = defaultdict(list), defaultdict(list)
    for i in free_l:
        for j in free_r:
            if test(left[i], right[j]):
                fwd[i].append(j)
                back[j].append(i)
    for i, js in fwd.items():
        if len(js) == 1 and len(back[js[0]]) == 1:
            pairs[i] = js[0]


def link(items: list[dict], curated: list[dict]) -> dict[int, int]:
    """Map page items → curated entries. Ambiguous items are left out."""
    def key(x): return name_key(x["name"])
    def cat(x): return name_key(x.get("category", ""))

    pairs: dict[int, int] = {}
    tests = [
        lambda a, b: key(a) == key(b) and cat(a) == cat(b) and _same_price(a, b),
        lambda a, b: key(a) == key(b) and _same_price(a, b),
        lambda a, b: key(a) == key(b),
        # Curated names often carry a prefix: "Kesme" → "MSL - Kesme"
        lambda a, b: _same_price(a, b) and _contains(a, b) and cat(a) == cat(b),
        lambda a, b: _same_price(a, b) and _contains(a, b),
        lambda a, b: (_same_price(a, b) and _digits(a["name"]) == _digits(b["name"])
                      and _similarity(a["name"], b["name"]) >= SAME_PRICE_SIMILARITY),
    ]
    for test in tests:
        _pair_unique(items, curated, pairs, test)
    return pairs


def compare_sources(old: list[dict], new: list[dict]) -> tuple[list, list, list]:
    """
    Compare two parses of the same page.
    Returns (changed [(old, new)], removed [old], added [new]).
    """
    changed: list[tuple[dict, dict]] = []

    def by_group(old, new, group):
        """Pair rows sharing a group key: equal prices first, rest in order."""
        g_old, g_new = defaultdict(list), defaultdict(list)
        for x in old: g_old[group(x)].append(x)
        for x in new: g_new[group(x)].append(x)
        rest_old, rest_new = [], []
        for k in list(dict.fromkeys([*g_old, *g_new])):
            o, n = list(g_old[k]), list(g_new[k])
            for x in list(o):
                hit = next((y for y in n if _same_price(x, y)), None)
                if hit is not None:
                    o.remove(x)
                    n.remove(hit)
            if len(o) == len(n):
                changed.extend(zip(o, n))
            else:
                rest_old += o
                rest_new += n
        return rest_old, rest_new

    old, new = by_group(old, new, lambda x: (name_key(x["name"]), name_key(x.get("category", ""))))
    old, new = by_group(old, new, lambda x: name_key(x["name"]))

    # Small wording edits on the page are not "removed + added"
    pairs: dict[int, int] = {}
    _pair_unique(old, new, pairs, lambda a, b: (
        _digits(a["name"]) == _digits(b["name"])
        and _similarity(a["name"], b["name"])
            >= (SAME_PRICE_SIMILARITY if _same_price(a, b) else ANY_PRICE_SIMILARITY)))
    changed += [(old[i], new[j]) for i, j in pairs.items() if not _same_price(old[i], new[j])]
    removed = [x for i, x in enumerate(old) if i not in pairs]
    added   = [x for j, x in enumerate(new) if j not in set(pairs.values())]
    return changed, removed, added


# ── Merge ─────────────────────────────────────────────────────────────────────

def merge(curated: list[dict], old: list[dict] | None, new: list[dict]) -> tuple[list[dict], dict]:
    """
    Returns (new curated list, report). `old` is None or empty without a usable snapshot.
    Curated entries that the page did not change are returned untouched.
    """
    report = {"updated": [], "added": [], "removed": [], "unresolved": []}
    result = [dict(a) for a in curated]

    def set_price(entry: dict, item: dict) -> None:
        if not _same_price(entry, item):
            report["updated"].append(
                {"name": entry["name"], "old_price": entry.get("price"), "new_price": item["price"]})
            entry["price"] = item["price"]

    if not curated:
        changed, removed, added = [], [], list(new)
    elif not old:
        # No baseline (or an empty one): only identical names can be compared safely
        changed, removed, added = [], [], []
        for i, j in link(new, result).items():
            if name_key(new[i]["name"]) == name_key(result[j]["name"]):
                set_price(result[j], new[i])
    else:
        changed, removed, added = compare_sources(old, new)

    links  = link(old, result) if old and curated else {}
    target = {id(old[i]): result[j] for i, j in links.items()} if old else {}

    for before, after in changed:
        entry = target.get(id(before))
        if entry is not None:
            set_price(entry, after)
        else:
            report["unresolved"].append(
                f"{before['name']}: {before['price']} → {after['price']}")

    gone = set()
    for item in removed:
        entry = target.get(id(item))
        if entry is not None:
            gone.add(id(entry))
            report["removed"].append({"name": entry["name"], "old_price": entry.get("price")})

    # A "new" row may already have been entered by hand
    linked  = {id(e) for e in target.values()}
    free    = [e for e in result if id(e) not in linked]
    already = link(added, free)
    names   = {e["name"] for e in result if id(e) not in gone}
    for i, item in enumerate(added):
        if i in already:
            set_price(free[already[i]], item)
            continue
        entry = dict(item)
        if entry["name"] in names and entry.get("category"):
            entry["name"] = f"{entry['name']} ({entry['category']})"
        if entry["name"] in names:   # the panel identifies entries by name
            report["unresolved"].append(f"{item['name']}: yeni satır, {item['price']} (aynı isim zaten var)")
            continue
        names.add(entry["name"])
        result.append(entry)
        report["added"].append({"name": entry["name"], "new_price": entry["price"]})

    return [e for e in result if id(e) not in gone], report
