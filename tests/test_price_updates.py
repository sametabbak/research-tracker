"""Run with:  python -m unittest discover tests"""
import json
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import diff_engine
import json_exporter
import tracker
from json_exporter import _parse_price, parse_source
from price_merge import merge


def item(name, price, category="", **extra):
    return {"name": name, "price": price, "category": category, "currency": "TRY",
            "unit": "numune", "notes": "", **extra}


class Merge(unittest.TestCase):
    def test_updates_renamed_entry_and_keeps_manual_fields(self):
        curated = [item("MSL - Kesme", 400, "Hazırlık", keyword_group="G", manual=True),
                   item("Elle eklenen", 99, manual=True)]
        out, rep = merge(curated, [item("Kesme", 400)], [item("Kesme", 450)])
        self.assertEqual(out, [{**curated[0], "price": 450}, curated[1]])
        self.assertEqual(rep["updated"], [{"name": "MSL - Kesme", "old_price": 400, "new_price": 450}])

    def test_unchanged_page_never_touches_manual_corrections(self):
        curated = [item("Liyofilizasyon", 1000)]
        page = [item("Liyofilizasyon", 1), item("Listeden silinen", 5)]
        out, rep = merge(curated, page, page)
        self.assertEqual(out, curated)
        self.assertFalse(any(rep.values()))

    def test_ambiguous_change_is_reported_not_guessed(self):
        curated = [item("GC İlave", 400), item("LC İlave", 400)]
        out, rep = merge(curated, [item("İlave", 400)], [item("İlave", 500)])
        self.assertEqual(out, curated)
        self.assertEqual(len(rep["unresolved"]), 1)

    def test_added_and_removed_rows(self):
        out, rep = merge([item("Eski", 10), item("Sabit", 20)],
                         [item("Eski", 10), item("Sabit", 20)],
                         [item("Sabit", 20), item("Bambaşka bir analiz", 30)])
        self.assertEqual([a["name"] for a in out], ["Sabit", "Bambaşka bir analiz"])

    def test_similar_names_with_different_numbers_are_not_mixed(self):
        old = [item("DSC 1 Saat", 100), item("DSC 2 Saat", 200)]
        new = [item("DSC 1 Saat", 110), item("DSC 2 Saat", 220)]
        out, _ = merge(old, old, new)
        self.assertEqual([a["price"] for a in out], [110, 220])


class Parsing(unittest.TestCase):
    def test_prices(self):
        for raw, want in {"1.200,00 ₺": 1200, "1.500": 1500, "4.500 TL.": 4500, "1,200.00": 1200,
                          "1.200.000 TL": 1200000, "12,50": 12.5, "500-750": 500,
                          "3500 TL/saat": 3500, "İstek üzerine": None, "": None}.items():
            self.assertEqual(_parse_price(raw), want, raw)

    def parse(self, *tables):
        items, skipped = parse_source({"id": "x"}, {"tables": list(tables)})
        return [(a["name"], a["price"]) for a in items], skipped

    def test_rowspan_shifted_price(self):
        rows, _ = self.parse([["Analiz Adı", "Cihaz", "ÜCRET"],
                              ["FE-SEM", "HITACHI", "3500 TL/saat"], ["STEM", "4500 TL/saat"]])
        self.assertEqual(rows, [("FE-SEM", 3500), ("STEM", 4500)])

    def test_first_row_is_data(self):
        rows, _ = self.parse([["XRF analizi", "1700 TL/numune"], ["XRD analizi", "900 TL"]])
        self.assertEqual(len(rows), 2)

    def test_merged_cells(self):
        rows, skipped = self.parse([["İŞLEM ADI", "FİYAT"],
            ["AAS \uf0b7 İlk element \uf0b7 Sonraki", "300 TL/Element 200 TL/Element"],
            ["HPLC \uf0b7 A \uf0b7 B \uf0b7 C", "1000 TL 250 TL"]])
        self.assertEqual(rows, [("İlk element", 300), ("Sonraki", 200)])
        self.assertEqual(len(skipped), 1)


class Pipeline(unittest.TestCase):
    """tracker.main() end to end, with fake pages and a temporary data folder."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for d in ("config", "data/analyses", "snapshots"):
            (self.root / d).mkdir(parents=True)
        base = {"active": True, "url": "https://x.test", "university": "", "city": ""}
        self.write("config/centers.json", [
            {**base, "id": "broken", "name": "Broken", "fetch_method": "boom"},
            {**base, "id": "man", "name": "Manual", "fetch_method": "manual"},   # no "notes"
            {**base, "id": "web", "name": "Web", "fetch_method": "page"},
            {**base, "id": "passive", "name": "Passive", "fetch_method": "manual", "active": False}])
        self.write("data/centers.json", [{**base, "id": "passive", "name": "Panel adı"}])
        self.price = 100
        for p in (mock.patch.object(tracker, "CONFIG_PATH", self.root / "config/centers.json"),
                  mock.patch.object(json_exporter, "DATA_DIR", self.root / "data"),
                  mock.patch.object(json_exporter, "__file__", str(self.root / "json_exporter.py")),
                  mock.patch.object(diff_engine, "SNAPSHOTS_DIR", self.root / "snapshots"),
                  mock.patch.object(tracker, "probe", return_value=True),
                  mock.patch.object(sys, "argv", ["tracker.py"]),
                  mock.patch("builtins.print"),
                  mock.patch.dict(tracker.FETCHERS, {"page": self.page, "boom": self.boom})):
            p.start()
            self.addCleanup(p.stop)

    def write(self, path, data):
        (self.root / path).write_text(json.dumps(data), encoding="utf-8")

    def read(self, path):
        return json.loads((self.root / path).read_text(encoding="utf-8"))

    def boom(self, center):
        raise OSError("down")

    def page(self, center):
        rows = [["Analiz", "Fiyat"]] + [[f"Test {c}", f"{self.price} TL"] for c in self.rows]
        return {"center_id": "web", "url": "", "tables": [rows], "raw_text": str(rows)}

    rows = "ABCD"

    def test_price_change_survives_failing_and_manual_centers(self):
        tracker.main()
        self.price = 150
        tracker.main()
        self.assertEqual({a["price"] for a in self.read("data/analyses/web.json")["analyses"]}, {150})
        self.assertEqual(len(self.read("data/history/web.json")["events"][0]["price_changes"]), 4)

    def test_index_keeps_panel_centers(self):
        tracker.main()
        index = {c["id"]: c for c in self.read("data/centers.json")}
        self.assertEqual(index["passive"]["name"], "Panel adı")
        self.assertEqual(index["web"]["analysis_count"], 4)

    def test_empty_page_never_wipes_the_list(self):
        tracker.main()
        for snapshot_exists in (True, False):
            if not snapshot_exists:
                (self.root / "snapshots/web.json").unlink()
            self.rows = ""
            tracker.main()
            self.assertEqual(len(self.read("data/analyses/web.json")["analyses"]), 4)
        self.rows, self.price = "ABCD", 150   # page is back, with new prices
        tracker.main()
        self.assertEqual([a["price"] for a in self.read("data/analyses/web.json")["analyses"]], [150] * 4)

    def test_broken_page_changes_nothing_and_is_retried(self):
        tracker.main()
        before = self.read("snapshots/web.json")
        self.rows = "A"
        tracker.main()
        self.assertEqual(len(self.read("data/analyses/web.json")["analyses"]), 4)
        self.assertEqual(self.read("snapshots/web.json"), before)


if __name__ == "__main__":
    unittest.main()
