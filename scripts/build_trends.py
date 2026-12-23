"""Cache common Phrase Trends queries from the daily search index for Pages."""

import gzip
import json
from pathlib import Path
import sqlite3

ROOT = Path(__file__).resolve().parents[1]
DOCS = ROOT / "docs"
EXAMPLES = ("climate change", "global warming", "climate crisis",
            "affordable care act", "obamacare", "artificial intelligence", "chatgpt")
TOTALS = (DOCS / "trends.sql").read_text()
MATCHES = TOTALS.replace("/*fts ", "").replace(" */", "")


def query(db, phrase):
    sql = MATCHES if phrase else TOTALS
    return [{"month": month, "counts": json.loads(counts), "version": version}
            for month, counts, version in db.execute(sql, {"phrase": f'"{phrase}"'})]


def build(db, output):
    results = {term: query(db, term) for term in ("", *EXAMPLES)}
    if not results[""]:
        raise ValueError("Empty member search index")
    data = json.dumps(results, separators=(",", ":")).encode()
    (output / "trends.json.gz").write_bytes(gzip.compress(data, mtime=0))
    index = output / "index.json"
    manifest = json.loads(index.read_bytes())
    manifest["trends"] = "trends.json.gz"
    index.write_text(json.dumps(manifest, separators=(",", ":")))
    print(f"Cached {len(EXAMPLES)} phrases over {len(results[''])} months")


if __name__ == "__main__":
    with sqlite3.connect((ROOT / "press.db").as_uri() + "?mode=ro", uri=True) as db:
        build(db, DOCS / "explore-data")
