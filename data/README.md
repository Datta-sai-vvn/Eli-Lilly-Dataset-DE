# Pharma Lakehouse Dataset (synthetic) — batch + streaming

A shared, cloud-neutral dataset for the Senior Data Engineer pharma-lakehouse
project. One identical copy for everyone: build the same pipelines on **GCP,
AWS, or Azure** and compare implementations, not inputs.

> **All data is SYNTHETIC.** No real patients or real FDA records. Schemas mirror
> real public sources (openFDA `drug/event`, ClinicalTrials.gov) so the same code
> works if you later fold in real files with `scripts/fetch_openfda.py`.

## What's inside
```
batch/            columnar tables (Parquet) — for Spark / BigQuery / Synapse / Athena / Redshift
  patients.parquet
  adverse_events.parquet
  clinical_trials.parquet
  lab_results.parquet
  manufacturing_batches.parquet
bronze_raw/
  adverse_events.ndjson      RAW, openFDA drug/event-shaped (your Bronze layer)
streaming/
  stream_events.ndjson       time-ordered feed (sensor + lab + adverse-event)
  replay_producer.py         emits the feed live, 1 record / 5–10s, stdlib-only
scripts/
  generate_dataset.py        regenerate / scale up (--scale 5)
  fetch_openfda.py           OPTIONAL: download + freeze a REAL openFDA slice
SHA256SUMS                   integrity manifest — the guarantee of "same data"
DATA_DICTIONARY.md           every table and field
```

## Use cases covered (from the role)
pharmacovigilance · clinical operations · laboratory · manufacturing/IoT ·
real-world evidence — in both **batch** (files) and **near real-time** (streaming feed).

## Quick start
```bash
# verify you have identical bytes to everyone else
sha256sum -c SHA256SUMS

# batch: read anywhere
python -c "import pandas as pd; print(pd.read_parquet('batch/adverse_events.parquet').head())"

# streaming: replay as a live feed (Ctrl+C to stop)
cd streaming && python replay_producer.py --interval-min 5 --interval-max 10
```
Point the replay at your cloud's stream by piping stdout into a tiny publisher:
Azure Event Hubs, AWS Kinesis, or GCP Pub/Sub — the core feed stays identical.

## The "same data for everyone" rule
Distribute the **files + SHA256SUMS**. Have each person run `sha256sum -c SHA256SUMS`
after downloading. Do **not** re-run the generator to "get your own copy" — parquet
bytes vary across library versions, so regeneration is for *scaling*, not for
*matching*. The shipped files are canonical.

## Adding real openFDA data (optional, run at home)
```bash
python scripts/fetch_openfda.py --endpoint drug/event --quarters 2024q1 2024q2
```
Downloads a bounded, frozen slice into `bronze_raw/openfda/` with its own checksums.
openFDA is U.S. Government public domain — redistributable, but keep FDA's disclaimer
(reports are unvalidated, not for clinical decisions) and don't imply FDA endorsement.

## Hosting it so everyone can pull it (pick one)
Cloud-neutral options, so no one's cloud gets an unfair edge:
- **Hugging Face dataset**: `huggingface-cli upload <user>/pharma-lakehouse-dataset . --repo-type dataset`
- **Kaggle dataset**: `kaggle datasets create -p .` (needs a `dataset-metadata.json`)
- **GitHub Release**: attach a single `.zip` to a release (best if total < ~2 GB)
Whatever you choose, upload the files **and** `SHA256SUMS` together.
```
