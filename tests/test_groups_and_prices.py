import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from auto_categorizer import Suggester, current_group, find_group
from json_exporter import _parse_price


class Prices(unittest.TestCase):
    def test_separators(self):
        cases = {"1.250": 1250, "1,250": 1250, "1.250,00": 1250, "1,250.00": 1250, "1.250.00 TL": 1250,
                 "1.250,50 ₺": 1250.5, "1250,5": 1250.5, "12.500": 12500, "1.200.000": 1200000,
                 "1.200.000,00": 1200000, "12,50": 12.5, "0,500": 0.5, "4.500 TL.": 4500, "800 TL": 800,
                 "500-750": 500, "15.000 ₺/gün": 15000, "1.200,00 + KDV": 1200, "İstek üzerine": None, "": None}
        for raw, price in cases.items():
            self.assertEqual(_parse_price(raw), price, raw)


class Groups(unittest.TestCase):
    groups  = {"XRD ve XRR": [], "Termal": [], "Kütle": []}
    renames = {"XRD (X-Işını Kırınım) Analizleri": "Ara Ad", "Ara Ad": "XRD ve XRR", "A": "B", "B": "A"}

    def suggest(self, name, category="", center="m1"):
        lists = {"m1": [{"name": "GC-01", "category": "GC", "keyword_group": "Kütle"},
                        {"name": "GC-02", "category": "GC", "keyword_group": "Kütle"},
                        {"name": "Kül Tayini", "category": "Diğer", "keyword_group": "Termal"}]}
        return Suggester(lists, self.groups, self.renames).suggest(center, {"name": name, "category": category})

    def test_old_group_names_are_never_assigned(self):
        self.assertEqual(find_group("XRD Çekimi"), "XRD (X-Işını Kırınım) Analizleri")
        self.assertEqual(self.suggest("XRD Çekimi"), "XRD ve XRR")
        self.assertIsNone(self.suggest("AFM ölçümü"))            # group not in the panel's list
        self.assertIsNone(current_group("A", self.groups, self.renames))

    def test_learns_from_existing_list(self):
        self.assertEqual(self.suggest("KÜL TAYİNİ", center="m2"), "Termal")
        self.assertEqual(self.suggest("Bilinmeyen", "GC"), "Kütle")
        self.assertIsNone(self.suggest("Bilinmeyen", "Diğer"))   # one example is not enough

    def test_turkish_capitals(self):
        self.assertEqual(find_group("DİFERANSİYEL TARAMALI KALORİMETRE"), find_group("diferansiyel taramalı kalorimetre"))
        self.assertIsNotNone(find_group("DİFERANSİYEL TARAMALI KALORİMETRE"))


if __name__ == "__main__":
    unittest.main()
