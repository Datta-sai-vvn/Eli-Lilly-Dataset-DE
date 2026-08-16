#!/usr/bin/env python3
"""
verify_data.py — Read-only dataset verification.

Verifies the integrity of every file listed in data/SHA256SUMS,
then loads each Parquet and NDJSON file and prints:
  • row count
  • schema / column names + dtypes
  • 3 sample rows

This script does NOT write, transform, or modify any data.
Dependencies: pandas, pyarrow (for Parquet); stdlib for everything else.

Usage:
    python verify_data.py
"""

import hashlib
import json
import os
import sys
from pathlib import Path

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------
DATA_DIR = Path(__file__).resolve().parent / "data"
CHECKSUMS_FILE = DATA_DIR / "SHA256SUMS"
SAMPLE_ROWS = 3

# ---------------------------------------------------------------------------
# 1. SHA-256 checksum verification
# ---------------------------------------------------------------------------

def sha256_file(path: Path) -> str:
    """Return hex SHA-256 digest of a file, reading in 1 MiB chunks."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def verify_checksums() -> bool:
    """Verify every entry in SHA256SUMS. Returns True if all pass."""
    print("=" * 72)
    print("STEP 1 — SHA-256 INTEGRITY CHECK")
    print("=" * 72)

    if not CHECKSUMS_FILE.exists():
        print(f"  ERROR: {CHECKSUMS_FILE} not found.")
        return False

    all_ok = True
    with open(CHECKSUMS_FILE) as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            # Format: <hash>  <relative-path>  (two spaces between)
            parts = line.split("  ", 1)
            if len(parts) != 2:
                print(f"  SKIP  malformed line: {line}")
                continue
            expected_hash, rel_path = parts
            full_path = DATA_DIR / rel_path.strip()
            if not full_path.exists():
                print(f"  FAIL  {rel_path}  — file not found")
                all_ok = False
                continue
            actual_hash = sha256_file(full_path)
            if actual_hash == expected_hash:
                print(f"  OK    {rel_path}")
            else:
                print(f"  FAIL  {rel_path}")
                print(f"        expected: {expected_hash}")
                print(f"        got:      {actual_hash}")
                all_ok = False

    status = "ALL CHECKSUMS PASSED" if all_ok else "SOME CHECKSUMS FAILED"
    print(f"\n  >>> {status}\n")
    return all_ok


# ---------------------------------------------------------------------------
# 2. Load and preview each data file
# ---------------------------------------------------------------------------

def preview_parquet(path: Path) -> dict:
    """Load a Parquet file and print row count, schema, and sample rows."""
    import pandas as pd

    df = pd.read_parquet(path)
    info = {
        "file": str(path.relative_to(DATA_DIR)),
        "format": "Parquet",
        "rows": len(df),
        "columns": len(df.columns),
    }

    print(f"\n{'—' * 72}")
    print(f"  File:    {info['file']}")
    print(f"  Format:  Parquet")
    print(f"  Rows:    {info['rows']:,}")
    print(f"  Columns: {info['columns']}")
    print(f"\n  Schema:")
    for col in df.columns:
        print(f"    {col:<30s}  {str(df[col].dtype)}")
    print(f"\n  Sample ({SAMPLE_ROWS} rows):")
    print(df.head(SAMPLE_ROWS).to_string(index=False, max_colwidth=50))
    return info


def preview_ndjson(path: Path) -> dict:
    """Load an NDJSON file and print row count, top-level keys, and sample rows."""
    records = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line:
                records.append(json.loads(line))

    info = {
        "file": str(path.relative_to(DATA_DIR)),
        "format": "NDJSON",
        "rows": len(records),
    }

    # Collect all top-level keys across all records
    all_keys = {}
    for rec in records:
        for k, v in rec.items():
            if k not in all_keys:
                all_keys[k] = type(v).__name__

    info["top_level_keys"] = len(all_keys)

    print(f"\n{'—' * 72}")
    print(f"  File:    {info['file']}")
    print(f"  Format:  NDJSON (one JSON object per line)")
    print(f"  Rows:    {info['rows']:,}")
    print(f"  Top-level keys: {info['top_level_keys']}")
    print(f"\n  Schema (top-level keys -> Python type of first occurrence):")
    for key, typ in all_keys.items():
        print(f"    {key:<30s}  {typ}")
    print(f"\n  Sample ({SAMPLE_ROWS} rows, truncated):")
    for i, rec in enumerate(records[:SAMPLE_ROWS]):
        # Truncate long nested values for display
        display = {}
        for k, v in rec.items():
            s = json.dumps(v)
            display[k] = s if len(s) <= 60 else s[:57] + "..."
        print(f"    [{i}] {json.dumps(display, indent=None)}")
    return info


def load_and_preview_all() -> list:
    """Discover and preview every Parquet and NDJSON file under data/."""
    print("=" * 72)
    print("STEP 2 — LOAD & PREVIEW EACH DATA FILE")
    print("=" * 72)

    # Define the files we expect, in a logical order
    parquet_files = sorted(DATA_DIR.glob("batch/*.parquet"))
    ndjson_files = [
        DATA_DIR / "bronze_raw" / "adverse_events.ndjson",
        DATA_DIR / "streaming" / "stream_events.ndjson",
    ]

    summaries = []

    for pf in parquet_files:
        if pf.exists():
            summaries.append(preview_parquet(pf))
        else:
            print(f"\n  WARNING: expected {pf} — not found")

    for nf in ndjson_files:
        if nf.exists():
            summaries.append(preview_ndjson(nf))
        else:
            print(f"\n  WARNING: expected {nf} — not found")

    return summaries


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main():
    print()
    print("Pharma Lakehouse Dataset — Verification")
    print(f"Data directory: {DATA_DIR}")
    print()

    checksums_ok = verify_checksums()
    summaries = load_and_preview_all()

    # Final summary
    print(f"\n{'=' * 72}")
    print("SUMMARY")
    print(f"{'=' * 72}")
    print(f"  Checksums:   {'PASSED' if checksums_ok else 'FAILED'}")
    print(f"  Files loaded: {len(summaries)}")
    for s in summaries:
        row_str = f"{s['rows']:,}"
        print(f"    {s['file']:<45s}  {row_str:>8s} rows  ({s['format']})")
    print()

    if not checksums_ok:
        print("  ⚠  Some checksums failed. See details above.")
        sys.exit(1)
    else:
        print("  ✓  All checksums passed. Data is ready.")
        sys.exit(0)


if __name__ == "__main__":
    main()
