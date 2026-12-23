"""Build static member portfolios and cross-office text matches for Explore."""

from collections import defaultdict, deque
from datetime import date
import gzip
import hashlib
import json
from pathlib import Path
import re
from zlib import crc32

from utils import DATA_DIR

OUTPUT = DATA_DIR.parent / "docs" / "explore-data"
# Multiple subjects or actions may apply. Count a category once per document.
SUBJECTS = {
    "Agriculture & food": "agriculture agricultural farm farmers farms crops dairy usda nutrition hunger snap fisheries",
    "Budget & taxes": "budget budgets deficit debt spending appropriations appropriators tax taxes irs fiscal",
    "Civil rights & elections": "elections election voting ballot voters discrimination equality lgbtq racism",
    "Courts & public safety": "court courts judges police crime criminal justice fentanyl guns firearms trafficking prison",
    "Defense & military": "military defense army navy pentagon troops servicemembers soldiers ndaa armed",
    "Disaster response": "fema disaster disasters hurricane hurricanes floods flooding wildfire wildfires tornado drought",
    "Education": "education schools school students student teachers college colleges universities pell",
    "Energy": "energy electricity solar wind gasoline oil gas nuclear batteries renewable grid",
    "Environment & land": "environment environmental climate emissions pollution epa lands conservation wildlife forests parks",
    "Foreign affairs": "foreign international diplomacy sanctions nato ukraine russia china israel gaza iran taiwan",
    "Health care": "health healthcare medicare medicaid hospital hospitals patients vaccines covid cancer opioids abortion",
    "Housing": "housing homelessness homeless mortgage mortgages renters rent hud",
    "Immigration": "immigration immigrants immigrant border asylum daca deportation migrants citizenship",
    "Jobs & labor": "jobs workers workforce wages employment unemployment labor unions pensions wage",
    "Technology": "broadband internet technology cybersecurity cyber privacy telecommunications semiconductor semiconductors ai",
    "Trade & business": "tariffs tariff trade businesses business manufacturing exports commerce sba",
    "Transportation": "transportation transit highways roads rail bridges airports airport infrastructure amtrak",
    "Veterans": "veterans veteran vets",
}
ACTIONS = {
    "Bill introductions": r"(?:re)?introduc(?:e[sd]?|ing|tion)|unveils? (?:a |new )?(?:bill|legislation)",
    "Votes & passage": r"vot(?:e[sd]?|ing)|pass(?:es|ed|age)?|approv(?:es|ed|al)",
    "Letters & requests": r"letters?|writ(?:es?|ing) to|urges?|calls? (?:on|for)|demands?",
    "Grants & funding": r"grants?|funding|million|billion|secures?|delivers?",
    "Statements & reactions": r"statements?|reacts?|responds?|applauds?|condemns?|welcomes?",
    "Events & visits": r"hosts?|hosted|visits?|visited|tours?|town halls?|roundtables?|meets? with",
    "Tributes": r"honors?|remembers?|recognizes?|commemorates?|tribute|mourns?|celebrates?",
    "Oversight": r"oversight|hearings?|investigation[s]?|probes?|subpoenas?|questions?",
    "Speeches": r"remarks|speech|speaks?|addresses|on the floor",
}
ACTION_RULES = [re.compile(r"\b(?:" + expr + r")\b", re.I) for expr in ACTIONS.values()]
TOPIC_WORDS = [set(words.split()) for words in SUBJECTS.values()]
WORD = re.compile(r"[^\W_]+")
WINDOW = 7
MIN_DICE = .70


def member_info(record):
    m = record.get("member") or {}
    key = m.get("bioguide_id")
    if not re.fullmatch(r"[A-Z]\d{6}", key or "") or not m.get("name"):
        return None
    host = (record.get("domain") or "").lower().removeprefix("www.")
    if host == "web.archive.org":
        original = re.search(r"/https?://([^/]+)/", record.get("url") or "", re.I)
        if original:
            host = original[1].lower().removeprefix("www.")
    # Historical scraper name collisions. Limit repairs to the conflicting ID and site.
    if (host, key) == ("collins.senate.gov", "C001129"):
        return "C001035", "Susan Collins", "Republican", "ME", "Senate"
    if (host, key) == ("kennedy.house.gov", "K000393") and record["date"] >= "2024-05":
        return "K000402", "Timothy M. Kennedy", "Democrat", "NY", "House"
    chamber = m.get("chamber")
    if host.endswith(".senate.gov"):
        chamber = "Senate"
    elif host.endswith(".house.gov"):
        chamber = "House"
    return key, m["name"], m.get("party") or "Unknown", m.get("state") or "", chamber or "Unknown"


def add_profile(profiles, info, day, title, url, words):
    key, name, party, state, chamber = info
    if key not in profiles:
        profiles[key] = dict(months=[0]*24, texts=0, recent=[], first=day.isoformat(),
                             topics=[0]*len(SUBJECTS), actions=[0]*len(ACTIONS),
                             tagged=[0, 0], total=0)
    p = profiles[key]
    p.update(name=name, party=party, state=state, chamber=chamber, last=day.isoformat())
    p["months"][(1-day.year % 2)*12 + day.month-1] += 1
    p["total"] += 1
    p["texts"] += bool(words)
    p["recent"] = [[day.isoformat(), title, url], *p["recent"][:4]]
    opening = set(words[:100]).union(WORD.findall(title.lower()))
    topics = [i for i, keywords in enumerate(TOPIC_WORDS) if not keywords.isdisjoint(opening)]
    actions = [i for i, pattern in enumerate(ACTION_RULES) if pattern.search(title)]
    for axis, field, hits in [(0, "topics", topics), (1, "actions", actions)]:
        p["tagged"][axis] += bool(hits)
        for i in hits:
            p[field][i] += 1


def shingles(words):
    return {" ".join(group) for group in zip(words, words[1:], words[2:], words[3:], words[4:])}


class CopyIndex:
    """Only keep recent group anchors indexed. Verify candidates with full shingle sets."""

    def __init__(self):
        self.queue = deque()
        self.index = defaultdict(set)
        self.groups = []
        self.bodies = defaultdict(dict)

    def add(self, day, key, title, url, text, words):
        if not 80 <= len(words) <= 4000:
            return
        while self.queue and (day - self.queue[0][0]).days > WINDOW:
            _, old, samples = self.queue.popleft()
            for sample in samples:
                self.index[sample].remove(old)
                if not self.index[sample]:
                    del self.index[sample]

        grams = shingles(words)
        if len(grams) < 60:
            return
        # Stable sampling reduces the inverted index. A collision cannot create
        # a match because the final check compares actual phrases.
        samples = {h for g in grams if (h := crc32(g.encode())) % 16 == 0}
        if not samples:
            samples = {crc32(min(grams).encode())}
        candidates = set()
        for sample in samples:
            candidates.update(self.index.get(sample, ()))
        best, score = None, 0
        # Break equal scores consistently, including after a new Python process.
        for anchor in sorted(candidates, key=lambda a: a.summary["id"]):
            original = anchor.grams
            if 2*min(len(original), len(grams)) < MIN_DICE*(len(original)+len(grams)):
                continue
            shared = len(original & grams)
            dice = 2*shared/(len(original)+len(grams))
            if shared >= 60 and dice >= MIN_DICE and dice > score:
                best, score = anchor, dice

        version = dict(member=key, date=day.isoformat(), title=title, url=url, text=text)
        if best is None:
            anchor = Anchor(grams, version)
            for sample in samples:
                self.index[sample].add(anchor)
            self.queue.append((day, anchor, samples))
        elif key not in best.members:
            if len(best.members) == 1:
                self.groups.append(best.summary)
                self.bodies[best.month][best.summary["id"]] = best.versions
            best.members.append(key)
            best.versions.append(version)


class Anchor:
    def __init__(self, grams, version):
        self.grams = grams
        self.members = [version["member"]]
        self.month = version["date"][:7]
        self.versions = [version]
        self.summary = dict(id=hashlib.sha256(version["url"].encode()).hexdigest()[:16],
                            date=version["date"], title=version["title"], members=self.members)


def encode(data):
    return json.dumps(data, ensure_ascii=False, separators=(",", ":")).encode()


def leading_category(counts):
    return counts.index(max(counts)) if any(counts) else None


def build(root=DATA_DIR, output=OUTPUT):
    output.mkdir(exist_ok=True, parents=True)
    periods = defaultdict(list)
    for path in sorted(root.glob("[0-9][0-9][0-9][0-9]/*.jsonl")):
        year = int(path.parent.name)
        periods[year if year % 2 else year-1].append(path)
    manifest = dict(subjects=list(SUBJECTS), actions=list(ACTIONS), periods={})
    history = defaultdict(list)
    for start, files in sorted(periods.items(), reverse=True):
        profiles, copies, seen = {}, CopyIndex(), set()
        for path in files:
            with path.open(encoding="utf-8") as f:
                records = [json.loads(line) for line in f if line.strip()]
            for r in sorted(records, key=lambda r: (r.get("date") or "", r.get("url") or "")):
                raw = r.get("date") or ""
                if not raw.startswith(path.stem + "-"):
                    continue
                try:
                    day = date.fromisoformat(raw)
                except ValueError:
                    continue
                info = member_info(r)
                url = r.get("url") or ""
                if not info or not url.startswith(("https://", "http://")) or url in seen:
                    continue
                seen.add(url)
                title = " ".join((r.get("title") or "").split()) or "Untitled release"
                text = (r.get("text") or "").strip()
                words = WORD.findall(text.lower())
                add_profile(profiles, info, day, title, url, words)
                copies.add(day, info[0], title, url, text, words)
        if not profiles:
            continue
        for key, p in profiles.items():
            history[key].append([start, p["total"], leading_category(p["topics"]),
                                 leading_category(p["actions"])])
        manifest["periods"][start] = dict(total=len(seen), members=len(profiles),
                                         groups=len(copies.groups),
                                         last=max(p["last"] for p in profiles.values()))
        (output / f"{start}.json").write_bytes(encode(profiles))
        (output / f"{start}-copies.json").write_bytes(encode(sorted(
            copies.groups, key=lambda g: (g["date"], len(g["members"])), reverse=True)))
        for month, bodies in copies.bodies.items():
            (output / f"{month}.json.gz").write_bytes(gzip.compress(encode(bodies), compresslevel=5, mtime=0))
        print(start, manifest["periods"][start], flush=True)
    if not manifest["periods"]:
        raise ValueError("No usable member releases")
    (output / "history.json").write_bytes(encode(history))
    (output / "index.json").write_bytes(encode(manifest))


if __name__ == "__main__":
    build()
