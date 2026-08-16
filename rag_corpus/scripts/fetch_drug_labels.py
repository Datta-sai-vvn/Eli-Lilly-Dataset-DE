"""
Fetch REAL FDA drug-label (SPL) documents into the RAG corpus.

Source: openFDA drug/label API  (https://open.fda.gov/apis/drug/label/)
License: U.S. Government PUBLIC DOMAIN -- freely redistributable. Keep the FDA
disclaimer (labels are informational, not a substitute for medical judgment) and
do not imply FDA endorsement.

Run on a machine with internet (this sandbox is network-restricted):
    python fetch_drug_labels.py --drugs "metformin" "atorvastatin" "insulin glargine"
    python fetch_drug_labels.py --boxed-only --limit 50   # labels with a boxed warning

Writes one markdown doc per label into documents/real_drug_labels/ plus a
metadata.jsonl row, and refreshes SHA256SUMS-worthy content. Stdlib only.
"""

import os
import json
import argparse
import urllib.parse
import urllib.request

API = "https://api.fda.gov/drug/label.json"
OUT = os.path.join(os.path.dirname(__file__), "..", "documents", "real_drug_labels")
SECTIONS = [
    ("indications_and_usage", "Indications and Usage"),
    ("dosage_and_administration", "Dosage and Administration"),
    ("contraindications", "Contraindications"),
    ("boxed_warning", "Boxed Warning"),
    ("warnings_and_cautions", "Warnings and Precautions"),
    ("adverse_reactions", "Adverse Reactions"),
    ("drug_interactions", "Drug Interactions"),
]


def query(search, limit, api_key=None):
    params = {"search": search, "limit": str(limit)}
    if api_key:
        params["api_key"] = api_key
    url = API + "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.load(r).get("results", [])


def to_markdown(rec):
    of = rec.get("openfda", {})
    brand = (of.get("brand_name") or ["Unknown"])[0]
    generic = (of.get("generic_name") or [""])[0]
    setid = (of.get("spl_set_id") or [rec.get("id", "")])[0] if of.get("spl_set_id") else rec.get("id", "")
    lines = [f"# {brand} ({generic}) — FDA Label",
             "", f"> Source: openFDA drug/label (SPL). Public domain. spl_set_id: {setid}",
             f"> Not a substitute for the official label or medical judgment.", ""]
    for key, title in SECTIONS:
        val = rec.get(key)
        if val:
            text = " ".join(val) if isinstance(val, list) else str(val)
            lines += [f"## {title}", "", text.strip(), ""]
    return brand, generic, setid, "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--drugs", nargs="*", default=[])
    ap.add_argument("--boxed-only", action="store_true")
    ap.add_argument("--limit", type=int, default=25)
    ap.add_argument("--api-key", default=os.environ.get("OPENFDA_API_KEY"))
    args = ap.parse_args()

    os.makedirs(OUT, exist_ok=True)
    records = []
    if args.boxed_only:
        records = query("_exists_:boxed_warning", args.limit, args.api_key)
    elif args.drugs:
        for d in args.drugs:
            q = f'openfda.generic_name:"{d}"+openfda.brand_name:"{d}"'.replace("+", "+OR+")
            records += query(f'openfda.generic_name:"{d}"', 3, args.api_key)
    else:
        records = query("_exists_:indications_and_usage", args.limit, args.api_key)

    meta_path = os.path.join(OUT, "metadata.jsonl")
    with open(meta_path, "a") as meta:
        for i, rec in enumerate(records):
            brand, generic, setid, md = to_markdown(rec)
            safe = "".join(c if c.isalnum() else "_" for c in brand)[:40] or f"label_{i}"
            fname = f"{safe}_{i}.md"
            with open(os.path.join(OUT, fname), "w") as f:
                f.write(md)
            meta.write(json.dumps({
                "doc_id": f"FDA-LABEL-{setid or i}", "title": f"{brand} ({generic}) FDA Label",
                "category": "regulatory_labeling", "source": "openFDA drug/label",
                "license": "public-domain", "path": f"documents/real_drug_labels/{fname}",
            }) + "\n")
    print(f"wrote {len(records)} label docs -> {OUT}")


if __name__ == "__main__":
    main()
