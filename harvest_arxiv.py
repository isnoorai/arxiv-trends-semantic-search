"""Harvest arXiv paper metadata through the official OAI-PMH API.

Usage:  python harvest_arxiv.py 2022-01 2026-11

Writes one JSON Lines file per month to raw/arxiv/. A month whose file
already exists is skipped, so the harvest can be stopped and resumed.
A month is written to a .part file first and renamed only when complete,
so an interrupted month is never mistaken for a finished one.
"""

import calendar
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

ENDPOINT = "https://oaipmh.arxiv.org/oai"
UA = "SDU-CSS439-Research/1.0"
SET = "cs"               # Computer Science; "" collects every subject area
OUT_DIR = "raw/arxiv"
PAUSE = 3.0              # arXiv allows one request every three seconds

OAI = "{http://www.openarchives.org/OAI/2.0/}"
ARX = "{http://arxiv.org/OAI/arXiv/}"


def fetch(params):
    """GET one OAI-PMH page, honouring the server's throttling."""
    url = ENDPOINT + "?" + urllib.parse.urlencode(params)
    for attempt in range(6):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA})
            with urllib.request.urlopen(req, timeout=120) as resp:
                return ET.fromstring(resp.read())
        except urllib.error.HTTPError as err:
            if err.code == 503:
                wait = int(err.headers.get("Retry-After", 20))
                print(f"      throttled, waiting {wait}s")
                time.sleep(wait)
                continue
            raise
        except Exception as err:
            print(f"      {err}; retrying in 10s")
            time.sleep(10)
    raise SystemExit("gave up after 6 attempts")


def text(node, tag):
    el = node.find(ARX + tag)
    return el.text.strip() if el is not None and el.text else None


def parse_record(rec):
    """One OAI record into one flat dict, or None if it is a deletion."""
    header = rec.find(OAI + "header")
    if header is None or header.get("status") == "deleted":
        return None
    meta = rec.find(OAI + "metadata")
    if meta is None:
        return None
    arx = meta.find(ARX + "arXiv")
    if arx is None:
        return None

    authors = []
    group = arx.find(ARX + "authors")
    if group is not None:
        for a in group.findall(ARX + "author"):
            name = ((text(a, "forenames") or "") + " " + (text(a, "keyname") or "")).strip()
            if name:
                authors.append(name)

    categories = (text(arx, "categories") or "").split()

    return {
        "id": text(arx, "id"),
        "title": " ".join((text(arx, "title") or "").split()),
        "abstract": " ".join((text(arx, "abstract") or "").split()),
        "authors": authors,
        "categories": categories,
        "primary_category": categories[0] if categories else None,
        # created = when the paper was published. USE THIS FOR TREND ANALYSIS.
        "created": text(arx, "created"),
        # updated = when the authors last revised the paper.
        "updated": text(arx, "updated"),
        # datestamp = when the RECORD last changed. This is what the API
        # filters on, so it is NOT the publication date. Kept only so we can
        # tell which harvest batch a record arrived in.
        "datestamp": header.findtext(OAI + "datestamp"),
        "doi": text(arx, "doi"),
        "journal_ref": text(arx, "journal-ref"),
        "license": text(arx, "license"),
    }


def harvest_month(label, first_day, last_day, path):
    """Collect one month, following resumption tokens until it is complete."""
    params = {"verb": "ListRecords", "metadataPrefix": "arXiv",
              "from": first_day, "until": last_day}
    if SET:
        params["set"] = SET

    tmp = path + ".part"
    written = 0
    pages = 0

    with open(tmp, "w") as out:
        while True:
            root = fetch(params)
            pages += 1

            error = root.find(OAI + "error")
            if error is not None:
                if error.get("code") == "noRecordsMatch":
                    break
                raise SystemExit(f"OAI error {error.get('code')}: {error.text}")

            listing = root.find(OAI + "ListRecords")
            if listing is None:
                break

            for rec in listing.findall(OAI + "record"):
                row = parse_record(rec)
                if row is not None:
                    out.write(json.dumps(row, ensure_ascii=False) + "\n")
                    written += 1

            token_el = listing.find(OAI + "resumptionToken")
            token = token_el.text.strip() if token_el is not None and token_el.text else None
            if not token:
                break

            # A resumption token is sent on its own, without the other params.
            params = {"verb": "ListRecords", "resumptionToken": token}
            time.sleep(PAUSE)

    os.replace(tmp, path)
    return written, pages


def months(start, end):
    sy, sm = (int(p) for p in start.split("-"))
    ey, em = (int(p) for p in end.split("-"))
    y, m = sy, sm
    while (y, m) <= (ey, em):
        last = calendar.monthrange(y, m)[1]
        yield f"{y:04d}-{m:02d}", f"{y:04d}-{m:02d}-01", f"{y:04d}-{m:02d}-{last:02d}"
        m += 1
        if m == 13:
            y, m = y + 1, 1


if len(sys.argv) != 3:
    sys.exit("usage: python harvest_arxiv.py START_MONTH END_MONTH   (e.g. 2022-01 2026-11)")

os.makedirs(OUT_DIR, exist_ok=True)
total = 0

for label, first_day, last_day in months(sys.argv[1], sys.argv[2]):
    path = os.path.join(OUT_DIR, f"{label}.jsonl")
    if os.path.exists(path):
        have = sum(1 for _ in open(path))
        total += have
        print(f"{label}   already collected: {have:>6} records")
        continue

    written, pages = harvest_month(label, first_day, last_day, path)
    total += written
    print(f"{label}   +{written:>6} records   ({pages} requests)   total {total}")
    time.sleep(PAUSE)

print(f"\ndone: {total} records in {OUT_DIR}/")
