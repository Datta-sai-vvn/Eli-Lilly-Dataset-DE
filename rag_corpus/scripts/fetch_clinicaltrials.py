"""
Fetch REAL ClinicalTrials.gov protocol/description text into the RAG corpus.

Source: ClinicalTrials.gov API v2 (https://clinicaltrials.gov/data-api/api)
License: freely usable public data; include a courtesy attribution to
ClinicalTrials.gov and do not imply endorsement.

Run with internet:
    python fetch_clinicaltrials.py --condition "type 2 diabetes" --max 25
    python fetch_clinicaltrials.py --sponsor "Eli Lilly" --max 25

Writes one markdown doc per study (title, summary, eligibility, outcomes) into
documents/real_trials/ plus metadata.jsonl. Stdlib only.
"""

import os
import json
import argparse
import urllib.parse
import urllib.request

API = "https://clinicaltrials.gov/api/v2/studies"
OUT = os.path.join(os.path.dirname(__file__), "..", "documents", "real_trials")


def fetch(params):
    url = API + "?" + urllib.parse.urlencode(params)
    with urllib.request.urlopen(url, timeout=60) as r:
        return json.load(r)


def study_to_md(s):
    ps = s.get("protocolSection", {})
    idm = ps.get("identificationModule", {})
    nct = idm.get("nctId", "")
    title = idm.get("briefTitle", "Untitled")
    desc = ps.get("descriptionModule", {})
    elig = ps.get("eligibilityModule", {})
    outs = ps.get("outcomesModule", {})
    status = ps.get("statusModule", {}).get("overallStatus", "")

    lines = [f"# {title}", "", f"> Source: ClinicalTrials.gov {nct}. Public data. Status: {status}", ""]
    if desc.get("briefSummary"):
        lines += ["## Brief Summary", "", desc["briefSummary"].strip(), ""]
    if desc.get("detailedDescription"):
        lines += ["## Detailed Description", "", desc["detailedDescription"].strip(), ""]
    if elig.get("eligibilityCriteria"):
        lines += ["## Eligibility Criteria", "", elig["eligibilityCriteria"].strip(), ""]
    prim = outs.get("primaryOutcomes") or []
    if prim:
        lines += ["## Primary Outcomes", ""]
        for o in prim:
            lines.append(f"- {o.get('measure','')}: {o.get('description','')}".strip())
        lines.append("")
    return nct, title, "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--condition", default=None)
    ap.add_argument("--sponsor", default=None)
    ap.add_argument("--max", type=int, default=25)
    args = ap.parse_args()

    os.makedirs(OUT, exist_ok=True)
    params = {"pageSize": min(args.max, 100), "format": "json"}
    if args.condition:
        params["query.cond"] = args.condition
    if args.sponsor:
        params["query.spons"] = args.sponsor

    data = fetch(params)
    studies = data.get("studies", [])[: args.max]
    with open(os.path.join(OUT, "metadata.jsonl"), "a") as meta:
        for s in studies:
            nct, title, md = study_to_md(s)
            fname = f"{nct or 'study'}.md"
            with open(os.path.join(OUT, fname), "w") as f:
                f.write(md)
            meta.write(json.dumps({
                "doc_id": nct, "title": title, "category": "clinical_protocol",
                "source": "ClinicalTrials.gov", "license": "public",
                "path": f"documents/real_trials/{fname}",
            }) + "\n")
    print(f"wrote {len(studies)} trial docs -> {OUT}")


if __name__ == "__main__":
    main()
