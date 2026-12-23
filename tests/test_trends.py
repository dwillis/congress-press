import gzip
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import build_trends


class TrendTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE releases(month, date, title, text, domain, url, bioguide_id,
                                  party, state, chamber, collection);
            CREATE VIRTUAL TABLE releases_fts USING fts5(title, text, content=releases);
            CREATE TABLE _meta(key, value);
            INSERT INTO _meta VALUES ('last_build','today');
        """)

    def add(self, title, body=None, key="A000001", domain="example.senate.gov",
            date="2025-03-02", kind="member"):
        self.db.execute("INSERT INTO releases VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                        (date[:7], date, title, body, domain, "https://" + domain,
                         key, "Democrat", "MD", "House", kind))
        self.db.execute("INSERT INTO releases_fts(rowid,title,text) VALUES(last_insert_rowid(),?,?)",
                        (title, body))

    def test_matching_and_coverage(self):
        self.add("Climate CHANGE", "climate change and climate change")
        self.add("News", "On Climate-change")
        self.add("Climate policy change")
        self.add("Climate", "change")
        self.add("Climate change", kind="committee")
        self.add("Climate change", date="2025-02-31")
        self.add("Climate change", key=None)
        self.assertEqual(build_trends.query(self.db, "climate change"), [
            {"month": "2025-03", "version": "today",
             "counts": [["A000001","D","MD","S",2]]}])
        self.assertEqual(build_trends.query(self.db, "")[0]["counts"][0][-1], 4)
        self.assertEqual(build_trends.query(self.db, "missing"), [])

    def test_corrected_offices(self):
        self.add("One",key="C001129",domain="www.collins.senate.gov")
        self.add("Two",key="K000393",domain="kennedy.house.gov")
        self.assertEqual(build_trends.query(self.db, "")[0]["counts"],
                         [["C001035","R","ME","S",1],["K000402","D","NY","H",1]])

    def test_daily_cache(self):
        self.add("Obamacare")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "index.json").write_text('{"periods":{}}')
            build_trends.build(self.db,root)
            manifest = json.loads((root / "index.json").read_text())
            self.assertIn("periods",manifest)
            cached = json.loads(gzip.decompress((root / manifest["trends"]).read_bytes()))
            self.assertEqual(cached["obamacare"],cached[""])
            self.assertEqual(cached["climate crisis"],[])
