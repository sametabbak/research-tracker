"""scan/publish against a real (temporary) git remote and a local web page."""
import http.server
import json
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def sh(*args, cwd, check=True):
    p = subprocess.run(args, cwd=cwd, text=True, capture_output=True)
    if check and p.returncode:
        raise AssertionError(f"{args}\n{p.stdout}{p.stderr}")
    return p.stdout.strip()


class StagingOps(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.remote, self.work, self.panel = (Path(tmp.name) / n for n in ("remote.git", "work", "panel"))
        self.prices, self.during_read = {"a": 100, "b": 100}, None
        test = self

        class Page(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                cid = self.path.strip("/")
                if test.during_read:
                    hook, test.during_read = test.during_read, None
                    hook()
                self.send_response(200 if cid in test.prices else 500)
                self.end_headers()
                rows = "".join(f"<tr><td>Test {n}</td><td>{test.prices.get(cid)} TL</td></tr>" for n in ("X", "Y"))
                self.wfile.write(f"<table><tr><td>Analiz</td><td>Fiyat</td></tr>{rows}</table>".encode())

            def log_message(self, *a): pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Page)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.base = f"http://127.0.0.1:{server.server_port}"

        self.work.mkdir()
        for p in [*ROOT.glob("*.py"), ROOT / "fetchers"]:
            (shutil.copytree if p.is_dir() else shutil.copy)(p, self.work / p.name)
        for cid in ("a", "b"):
            self.put(self.work, f"data/analyses/{cid}.json", {"analyses": [self.item("Test X"), self.item("Test Y")]})
        centers = [self.center("a"), self.center("b")]
        self.put(self.work, "data/centers.json", centers)
        self.put(self.work, "config/centers.json", centers)
        self.put(self.work, "data/keywords.json", {})
        (self.work / "snapshots").mkdir()
        (self.work / "snapshots/.gitkeep").touch()
        sh("git", "init", "-q", "--bare", "-b", "main", str(self.remote), cwd=tmp.name)
        sh("git", "init", "-q", "-b", "main", cwd=self.work)
        self.identity(self.work)
        sh("git", "remote", "add", "origin", str(self.remote), cwd=self.work)
        self.commit(self.work, "main", "staging")
        sh("git", "clone", "-q", "-b", "staging", str(self.remote), str(self.panel), cwd=tmp.name)
        self.identity(self.panel)

    # helpers
    def identity(self, repo):
        sh("git", "config", "user.name", "t", cwd=repo)
        sh("git", "config", "user.email", "t@example.invalid", cwd=repo)

    def item(self, name, price=100):
        return {"name": name, "price": price, "category": "", "currency": "TRY", "unit": "numune",
                "notes": "", "keyword_group": "G"}

    def center(self, cid):
        return {"id": cid, "name": cid.upper(), "url": self.base, "pricing_url": f"{self.base}/{cid}",
                "fetch_method": "html_table", "active": True}

    def put(self, repo, path, data):
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")

    def commit(self, repo, *branches):
        sh("git", "add", "-A", cwd=repo)
        sh("git", "commit", "-qm", "x", cwd=repo)
        sh("git", "push", "-q", "origin", *[f"HEAD:refs/heads/{b}" for b in branches], cwd=repo)

    def edit(self, path, change, branch="staging"):
        """What the panel does: change one file on a branch."""
        sh("git", "fetch", "-q", cwd=self.panel)
        sh("git", "checkout", "-q", "-B", branch, f"origin/{branch}", cwd=self.panel)
        file = self.panel / path
        data = json.loads(file.read_text(encoding="utf-8")) if file.exists() else {}
        self.put(self.panel, path, change(data) or data)
        self.commit(self.panel, branch)

    def set_price(self, cid, price):
        def change(d): d["analyses"][0]["price"] = price
        self.edit(f"data/analyses/{cid}.json", change)

    def ops(self, *args, check=True):
        p = subprocess.run([sys.executable, "-B", "staging_ops.py", *args], cwd=self.work, text=True, capture_output=True)
        if check and p.returncode:
            raise AssertionError(p.stdout + p.stderr)
        return p

    def read(self, branch, path):
        text = sh("git", "show", f"{branch}:{path}", cwd=self.remote, check=False)
        return json.loads(text) if text else None

    def price(self, branch, cid):
        return [a["price"] for a in self.read(branch, f"data/analyses/{cid}.json")["analyses"]]

    # publish
    def test_publishing_one_center_leaves_others_pending(self):
        self.set_price("a", 111)
        self.set_price("b", 222)
        self.ops("publish", "a")
        self.assertEqual((self.price("main", "a")[0], self.price("main", "b")[0]), (111, 100))
        self.assertEqual(self.price("staging", "b")[0], 222)
        self.ops("publish")
        self.assertEqual(self.price("main", "b")[0], 222)

    def test_published_price_can_be_reverted(self):
        self.set_price("a", 111)
        self.ops("publish", "a")
        self.set_price("a", 100)
        self.ops("publish", "a")
        self.assertEqual(self.price("main", "a")[0], 100)
        self.set_price("a", 130)
        self.ops("publish")
        self.assertEqual(self.price("main", "a")[0], 130)

    def test_new_and_deleted_center(self):
        self.edit("data/centers.json", lambda d: d + [self.center("c")])
        self.edit("data/analyses/c.json", lambda d: {"analyses": [self.item("Yeni")]})
        self.edit("data/centers.json", lambda d: [c for c in d if c["id"] != "a"])
        self.ops("publish", "c")
        self.assertEqual([c["id"] for c in self.read("main", "data/centers.json")], ["a", "b", "c"])
        self.ops("publish", "a")
        self.assertEqual([c["id"] for c in self.read("main", "data/centers.json")], ["b", "c"])
        self.assertIsNotNone(self.read("main", "data/analyses/a.json"))   # kept as archive

    def test_code_pushed_to_main_survives(self):
        self.edit("yeni_kod.json", lambda d: {"v": 1}, branch="main")
        self.set_price("a", 111)
        self.ops("publish", "a")
        self.ops("publish")
        self.assertEqual(self.read("main", "yeni_kod.json"), {"v": 1})
        self.assertEqual(self.read("staging", "yeni_kod.json"), {"v": 1})

    # scan
    def test_scan_one_center_goes_to_staging_only(self):
        self.ops("scan")
        self.prices = {"a": 150, "b": 160}
        self.ops("scan", "a")
        self.assertEqual((self.price("staging", "a"), self.price("staging", "b")), ([150] * 2, [100] * 2))
        self.assertEqual(self.price("main", "a"), [100] * 2)
        status = self.read("staging", "data/scan_status.json")["a"]
        self.assertTrue(status["ok"])
        self.assertEqual(status["changes"]["updated"], 2)

    def test_panel_edits_saved_during_a_scan_are_kept(self):
        self.ops("scan")
        self.prices["b"] = 160

        def note(d): d["analyses"][0]["notes"] = "panelden"
        self.during_read = lambda: self.edit("data/analyses/b.json", note)
        self.ops("scan")
        first = self.read("staging", "data/analyses/b.json")["analyses"][0]
        self.assertEqual((first["price"], first["notes"]), (160, "panelden"))

    def test_failed_center_is_reported_and_rescanned(self):
        self.ops("scan")
        del self.prices["b"]
        self.ops("scan")
        status = self.read("staging", "data/scan_status.json")
        self.assertEqual((status["a"]["ok"], status["b"]["ok"]), (True, False))
        self.assertTrue(status["b"]["error"] and status["b"]["last_success"])
        self.prices = {"b": 170}                  # "a" would fail if it were read
        self.ops("scan", "--failed")
        self.assertEqual(self.price("staging", "b"), [170] * 2)
        self.assertTrue(self.read("staging", "data/scan_status.json")["a"]["ok"])

    def test_new_center_is_read_with_panel_link(self):
        self.prices["c"] = 90
        self.edit("config/centers.json", lambda d: d + [{**self.center("c"), "pricing_url": self.base + "/eski"}])
        self.edit("data/centers.json", lambda d: d + [self.center("c")])
        self.ops("scan", "c")
        self.assertEqual(self.price("staging", "c"), [90] * 2)

    def test_rejects_bad_ids(self):
        self.assertNotEqual(self.ops("scan", "../x", check=False).returncode, 0)
        self.assertNotEqual(self.ops("scan", "yok", check=False).returncode, 0)


if __name__ == "__main__":
    unittest.main()
