"""
OPTIONAL: fold REAL openFDA data into the dataset.

This sandbox can't reach the FDA servers, so run this on your own machine to
download a bounded, frozen slice of real openFDA bulk data and drop it alongside
the synthetic files. Dependency-free (stdlib only).

What it does:
  1. reads openFDA's file manifest at https://api.fda.gov/download.json
  2. selects drug/event partitions for the quarters you ask for
  3. downloads those .json.zip files into bronze_raw/openfda/
  4. writes bronze_raw/openfda/SHA256SUMS so everyone can verify identical bytes

Usage:
  python fetch_openfda.py --endpoint drug/event --quarters 2024q1 2024q2
  python fetch_openfda.py --endpoint drug/enforcement --quarters all   # recalls are small

IMPORTANT (redistribution): openFDA data is U.S. Government public domain and may
be shared, but you must NOT imply FDA endorsement and MUST carry FDA's disclaimer
that FAERS reports are unvalidated and not for clinical decisions. Freeze once and
share the FILES + checksums -- never have each friend re-download (openFDA updates
can change old records, so separate downloads drift apart).
"""

import os
import sys
import json
import hashlib
import argparse
import urllib.request

MANIFEST = "https://api.fda.gov/download.json"


def get_manifest():
    with urllib.request.urlopen(MANIFEST, timeout=60) as r:
        return json.load(r)


def partitions_for(manifest, endpoint):
    node = manifest["results"]
    for key in endpoint.split("/"):
        node = node[key]
    return node["partitions"]


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--endpoint", default="drug/event")
    ap.add_argument("--quarters", nargs="+", default=["2024q1"],
                    help="e.g. 2024q1 2024q2, or 'all'")
    ap.add_argument("--out", default=os.path.join(os.path.dirname(__file__),
                                                  "..", "bronze_raw", "openfda"))
    args = ap.parse_args()

    out = os.path.abspath(args.out)
    os.makedirs(out, exist_ok=True)
    want = set(q.lower() for q in args.quarters)
    all_q = "all" in want

    print(f"reading manifest for {args.endpoint} ...")
    parts = partitions_for(get_manifest(), args.endpoint)

    selected = [p for p in parts
                if all_q or any(q in p.get("display_name", "").lower() for q in want)]
    if not selected:
        sys.exit("No partitions matched. Check --quarters against the manifest "
                 "display_name values (e.g. '2024 q1').")

    total_mb = sum(float(p.get("size_mb", 0)) for p in selected)
    print(f"selected {len(selected)} file(s), ~{total_mb:.1f} MB compressed")

    sums = []
    for p in selected:
        url = p["file"].replace("http://", "https://")
        name = url.split("/")[-1]
        dest = os.path.join(out, name)
        print(f"  downloading {name} ({p.get('size_mb','?')} MB)...")
        urllib.request.urlretrieve(url, dest)
        sums.append(f"{sha256(dest)}  {name}")

    with open(os.path.join(out, "SHA256SUMS"), "w") as f:
        f.write("\n".join(sums) + "\n")
    print(f"done -> {out}  (+ SHA256SUMS). Verify with: sha256sum -c SHA256SUMS")


if __name__ == "__main__":
    main()
