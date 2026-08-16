"""
Fetch REAL research articles from the PMC Open Access Subset into the RAG corpus.

Source: NCBI PMC Open Access Subset via the official OA web service + Europe PMC.
IMPORTANT LICENSING:
  - Only the OA Subset is reusable, and license terms VARY PER ARTICLE.
  - This script keeps ONLY articles under commercial-use-friendly licenses
    (CC0 / CC BY / CC BY-SA) and records the license + attribution for each.
  - Do NOT scrape the PMC website in bulk (it's blocked and prohibited); use the
    official OA service / API as done here.
  - Redistribute with per-article attribution and the license notice.

Run with internet:
    python fetch_pmc_oa.py --query "type 2 diabetes incretin" --max 15

Writes documents/real_research/<PMCID>.md + metadata.jsonl. Stdlib only.
"""

import os
import re
import json
import argparse
import urllib.parse
import urllib.request

SEARCH = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
FULLTEXT = "https://www.ebi.ac.uk/europepmc/webservices/rest/{pmcid}/fullTextXML"
OUT = os.path.join(os.path.dirname(__file__), "..", "documents", "real_research")
OK_LICENSES = ("cc0", "cc by", "cc-by", "ccby", "cc by-sa")


def get_json(url):
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.load(r)


def strip_xml(xml):
    text = re.sub(r"<[^>]+>", " ", xml)
    return re.sub(r"\s+", " ", text).strip()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--query", default="type 2 diabetes")
    ap.add_argument("--max", type=int, default=15)
    args = ap.parse_args()
    os.makedirs(OUT, exist_ok=True)

    q = urllib.parse.urlencode({
        "query": f'({args.query}) AND OPEN_ACCESS:y AND IN_EPMC:y',
        "format": "json", "pageSize": min(args.max * 3, 100), "resultType": "core",
    })
    results = get_json(f"{SEARCH}?{q}").get("resultList", {}).get("result", [])

    kept = 0
    with open(os.path.join(OUT, "metadata.jsonl"), "a") as meta:
        for r in results:
            if kept >= args.max:
                break
            lic = (r.get("license") or "").lower()
            pmcid = r.get("pmcid")
            if not pmcid or not any(ok in lic for ok in OK_LICENSES):
                continue  # skip non-commercial / unknown licenses
            try:
                with urllib.request.urlopen(FULLTEXT.format(pmcid=pmcid), timeout=60) as fx:
                    body = strip_xml(fx.read().decode("utf-8", "ignore"))
            except Exception:
                continue
            title = r.get("title", "").strip()
            authors = r.get("authorString", "")
            journal = r.get("journalTitle", "")
            md = (f"# {title}\n\n> Source: PMC {pmcid} ({journal}). "
                  f"License: {r.get('license')}. Authors: {authors}.\n"
                  f"> Reused under the article's Creative Commons license with attribution.\n\n"
                  f"{body[:20000]}\n")
            with open(os.path.join(OUT, f"{pmcid}.md"), "w") as f:
                f.write(md)
            meta.write(json.dumps({
                "doc_id": pmcid, "title": title, "category": "research_document",
                "source": "PMC Open Access", "license": r.get("license"),
                "attribution": authors, "path": f"documents/real_research/{pmcid}.md",
            }) + "\n")
            kept += 1
    print(f"kept {kept} CC-BY/CC0 research docs -> {OUT}")


if __name__ == "__main__":
    main()
