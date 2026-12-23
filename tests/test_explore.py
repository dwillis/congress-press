import gzip
import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
from build_explore import build, member_info

BODY = " ".join(f"term{i}" for i in range(140))


def release(key, day, slug, text=BODY):
    return dict(date=day, url=f"https://example.house.gov/{slug}", domain="example.house.gov",
                title="Senator introduces farm bill and urges funding for farmers", text=text,
                member=dict(bioguide_id=key, name=key, chamber="Senate", state="MD", party="Democrat"))


class ExploreTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.out = self.root / "out"

    def add(self, *records):
        for r in records:
            folder = self.root / r["date"][:4]
            folder.mkdir(exist_ok=True)
            with (folder / (r["date"][:7] + ".jsonl")).open("a") as f:
                print(json.dumps(r), file=f)

    def read(self, filename):
        return json.loads((self.out / filename).read_bytes())

    def test_rebuild_and_match_across_months(self):
        a = release("A000001", "2025-01-30", "a")
        self.add(a, a, release("A000001", "2025-01-31", "a2"))
        build(self.root, self.out)
        self.assertEqual(self.read("2025-copies.json"), [])
        self.add(release("B000002", "2025-02-06", "b", "New opening! " + BODY.upper()),
                 release("C000003", "2025-02-07", "late"),
                 release("D000004", "2025-02-01", "different", BODY.replace("term", "unrelated")),
                 release("E000005", "2025-02-01", "short", BODY[:180]))
        build(self.root, self.out)
        groups = self.read("2025-copies.json")
        self.assertEqual(len(groups), 1)
        self.assertEqual(groups[0]["members"], ["A000001", "B000002"])
        bodies = json.loads(gzip.decompress((self.out / "2025-01.json.gz").read_bytes()))
        self.assertEqual(bodies[groups[0]["id"]][1]["text"], "New opening! " + BODY.upper())
        self.assertEqual(self.read("index.json")["periods"]["2025"]["total"], 6)

    def test_profile_and_filters(self):
        r = release("A000001", "2026-12-31", "a", None)
        self.add(r, {**r, "url": "javascript:ignored"}, {**r, "member": None},
                 release("B000002", "2026-02-30", "bad"))
        self.add(release("B000002", "2027-01-01", "b"))
        build(self.root, self.out)
        p = self.read("2025.json")["A000001"]
        self.assertEqual(p["total"], 1)
        self.assertEqual(p["months"][-1], 1)
        self.assertEqual(p["texts"], 0)
        self.assertEqual(p["tagged"], [1, 1])
        self.assertEqual(sum(p["topics"]), 1)
        self.assertEqual(sum(p["actions"]), 3)
        self.assertEqual(p["chamber"], "House")
        self.assertEqual(self.read("2027.json")["B000002"]["months"][0], 1)
        self.assertEqual(set(self.read("index.json")["periods"]), {"2025", "2027"})
        self.assertEqual(self.read("history.json")["A000001"], [[2025, 1, 0, 0]])

    def test_archived_chamber(self):
        r = release("A000001", "2014-11-02", "early")
        r["domain"] = "web.archive.org"
        r["member"]["chamber"] = "House"
        r["url"] = "https://web.archive.org/web/20141103/http://example.senate.gov/news"
        self.assertEqual(member_info(r)[-1], "Senate")

    def test_conflicting_scraper_ids(self):
        r = release("C001129", "2025-01-31", "a")
        self.assertEqual(member_info(r)[0], "C001129")
        r["domain"] = "www.collins.senate.gov"
        self.assertEqual(member_info(r)[0], "C001035")
        r["domain"] = "kennedy.house.gov"
        r["member"]["bioguide_id"] = "K000393"
        self.assertEqual(member_info(r)[0], "K000402")
