# Pharma Lakehouse Dataset

> **All data in this repository is SYNTHETIC.** No real patients. No real FDA records.
> See [DISCLAIMER.md](DISCLAIMER.md) for full details.

A shared, cloud-neutral dataset for building pharma data-engineering pipelines.
One identical copy for everyone — build the same pipelines on **GCP, AWS, or Azure**
and compare implementations, not inputs.

Schemas intentionally mirror real public sources (openFDA `drug/event`,
ClinicalTrials.gov) so pipeline code is a drop-in when you later fold in real data.

---

## Use-case domains

| Domain | Batch file(s) | Streaming |
|--------|--------------|-----------|
| **Pharmacovigilance** | `batch/adverse_events.parquet`, `bronze_raw/adverse_events.ndjson` | adverse_event events |
| **Clinical operations** | `batch/clinical_trials.parquet` | — |
| **Laboratory** | `batch/lab_results.parquet` | lab_result events |
| **Manufacturing / IoT** | `batch/manufacturing_batches.parquet` | sensor events |
| **Real-world evidence** | `batch/patients.parquet` (spine table) | — |

---

## Repository layout

```
.
├── data/
│   ├── batch/
│   │   ├── adverse_events.parquet       15,000 rows  (pharmacovigilance, flattened)
│   │   ├── clinical_trials.parquet         800 rows  (clinical operations)
│   │   ├── lab_results.parquet          60,000 rows  (laboratory)
│   │   ├── manufacturing_batches.parquet    300 rows  (manufacturing / IoT)
│   │   └── patients.parquet              3,000 rows  (real-world-evidence spine)
│   ├── bronze_raw/
│   │   └── adverse_events.ndjson        15,000 rows  (raw openFDA drug/event schema)
│   ├── streaming/
│   │   ├── stream_events.ndjson         28,255 rows  (mixed: sensor + lab + adverse_event)
│   │   └── replay_producer.py                        (replays the feed as live events)
│   ├── scripts/
│   │   ├── generate_dataset.py                       (regenerate / scale up)
│   │   ├── fetch_openfda.py                          (OPTIONAL: download real openFDA)
│   │   └── make_checksums.sh                         (regenerate SHA256SUMS)
│   ├── SHA256SUMS                                    (integrity manifest)
│   └── DATA_DICTIONARY.md                            (every table and field documented)
├── verify_data.py          # read-only: checksum + load/preview each file
├── README.md               # ← you are here
├── DISCLAIMER.md
├── LICENSE                 # MIT
└── .gitignore
```

---

## Quick start

### 1. Clone

```bash
git clone <REPO_URL>
cd <REPO_NAME>
```

### 2. Install dependencies (pandas + pyarrow)

```bash
pip install pandas pyarrow
```

### 3. Verify & preview

```bash
python verify_data.py
```

This will:
1. Check every file against `data/SHA256SUMS` (SHA-256 integrity check)
2. Load each Parquet and NDJSON file and print row count, schema, and 3 sample rows

Expected output (abbreviated):

```
========================================================================
STEP 1 — SHA-256 INTEGRITY CHECK
========================================================================
  OK    DATA_DICTIONARY.md
  OK    README.md
  OK    batch/adverse_events.parquet
  OK    batch/clinical_trials.parquet
  OK    batch/lab_results.parquet
  OK    batch/manufacturing_batches.parquet
  OK    batch/patients.parquet
  OK    bronze_raw/adverse_events.ndjson
  OK    scripts/fetch_openfda.py
  OK    scripts/generate_dataset.py
  OK    scripts/make_checksums.sh
  OK    streaming/replay_producer.py
  OK    streaming/stream_events.ndjson

  >>> ALL CHECKSUMS PASSED

========================================================================
STEP 2 — LOAD & PREVIEW EACH DATA FILE
========================================================================
  ...loads and previews each file...

========================================================================
SUMMARY
========================================================================
  Checksums:   PASSED
  Files loaded: 7
    batch/adverse_events.parquet                      15,000 rows  (Parquet)
    batch/clinical_trials.parquet                        800 rows  (Parquet)
    batch/lab_results.parquet                         60,000 rows  (Parquet)
    batch/manufacturing_batches.parquet                  300 rows  (Parquet)
    batch/patients.parquet                             3,000 rows  (Parquet)
    bronze_raw/adverse_events.ndjson                  15,000 rows  (NDJSON)
    streaming/stream_events.ndjson                    28,255 rows  (NDJSON)

  ✓  All checksums passed. Data is ready.
```

### 4. Load in your own code

```python
import pandas as pd

patients = pd.read_parquet("data/batch/patients.parquet")
adverse  = pd.read_parquet("data/batch/adverse_events.parquet")
labs     = pd.read_parquet("data/batch/lab_results.parquet")
trials   = pd.read_parquet("data/batch/clinical_trials.parquet")
mfg      = pd.read_parquet("data/batch/manufacturing_batches.parquet")
```

### 5. Replay the streaming feed (optional)

```bash
cd data/streaming
python replay_producer.py --interval-min 5 --interval-max 10
```

Pipe stdout into your cloud's stream ingestion (Pub/Sub, Kinesis, Event Hubs).

---

## File details — schemas and sample rows

### `batch/adverse_events.parquet` — 15,000 rows, 11 columns

| Column | Type | Description |
|--------|------|-------------|
| `safetyreportid` | string | Matches `bronze_raw` nested record |
| `receivedate` | string (date) | Report received date |
| `serious` | int64 | 1 = serious, 2 = non-serious (openFDA convention) |
| `patient_sex` | string | M / F |
| `patient_age` | int64 | Years |
| `drug_primary` | string | First suspect drug |
| `drugs` | string | `\|`-separated list |
| `num_drugs` | int64 | Count of drugs |
| `reaction_primary` | string | MedDRA-style preferred term |
| `reactions` | string | `\|`-separated list |
| `num_reactions` | int64 | Count of reactions |

Sample:

| safetyreportid | receivedate | serious | patient_sex | patient_age | drug_primary | reaction_primary |
|---|---|---|---|---|---|---|
| 10000000-1 | 2025-03-07 | 1 | F | 76 | INSULIN GLARGINE | INSOMNIA |
| 10000001-7 | 2025-01-27 | 2 | F | 29 | DULAGLUTIDE | RASH |
| 10000002-7 | 2025-02-17 | 2 | M | 52 | DONANEMAB | WEIGHT DECREASED |

---

### `batch/clinical_trials.parquet` — 800 rows, 10 columns

| Column | Type | Description |
|--------|------|-------------|
| `nct_id` | string | ClinicalTrials.gov ID |
| `brief_title` | string | Study title |
| `phase` | string | PHASE1–PHASE4 |
| `overall_status` | string | e.g. RECRUITING, COMPLETED |
| `condition` | string | Indication |
| `intervention` | string | Drug name |
| `sponsor` | string | Sponsoring org |
| `enrollment` | int64 | Target enrollment |
| `start_date` | string (date) | Study start |
| `primary_completion_date` | string (date) | Expected completion |

Sample:

| nct_id | brief_title | phase | overall_status | sponsor | enrollment |
|---|---|---|---|---|---|
| NCT40000000 | A Study of ATORVASTATIN in Type 2 Diabetes... | PHASE2 | ACTIVE_NOT_RECRUITING | Eli Lilly and Company | 621 |
| NCT40000001 | A Study of LEVOTHYROXINE in Alzheimer's Disease | PHASE4 | NOT_YET_RECRUITING | AstraZeneca | 196 |
| NCT40000002 | A Study of DONANEMAB in Rheumatoid Arthritis | PHASE3 | NOT_YET_RECRUITING | University of Indiana | 1277 |

---

### `batch/lab_results.parquet` — 60,000 rows, 9 columns

| Column | Type | Description |
|--------|------|-------------|
| `result_id` | string | `LAB######` |
| `patient_id` | string | `PT######`, joins to `patients` |
| `test_code` | string | e.g. HBA1C, CREATININE, AST, LDL |
| `value` | float64 | Result value |
| `unit` | string | e.g. %, mg/dL, U/L |
| `ref_low` | float64 | Reference range lower bound |
| `ref_high` | float64 | Reference range upper bound |
| `abnormal_flag` | string | H (high), L (low), N (normal) |
| `collected_at` | string (ISO ts) | Collection timestamp |

Sample:

| result_id | patient_id | test_code | value | unit | ref_low | ref_high | abnormal_flag |
|---|---|---|---|---|---|---|---|
| LAB2000000 | PT100102 | HBA1C | 7.47 | % | 4.5 | 9.0 | N |
| LAB2000001 | PT101003 | CREATININE | 0.96 | mg/dL | 0.6 | 1.3 | N |
| LAB2000002 | PT100571 | AST | 14.24 | U/L | 8.0 | 48.0 | N |

---

### `batch/manufacturing_batches.parquet` — 300 rows, 6 columns

| Column | Type | Description |
|--------|------|-------------|
| `batch_id` | string | `B[A-C]5####` |
| `line` | string | LINE-A / LINE-B / LINE-C |
| `product` | string | Drug product name |
| `start_time` | string (ISO ts) | Batch start |
| `mean_fill_ml` | float64 | Mean fill volume |
| `out_of_spec` | bool | ~8% flagged True (anomaly-detection label) |

Sample:

| batch_id | line | product | start_time | mean_fill_ml | out_of_spec |
|---|---|---|---|---|---|
| BA50000 | LINE-A | DULAGLUTIDE | 2025-06-13T23:00:00+00:00 | 500.8 | False |
| BC50001 | LINE-C | INSULIN GLARGINE | 2025-07-07T09:00:00+00:00 | 499.1 | False |
| BB50002 | LINE-B | ADALIMUMAB | 2025-06-29T08:00:00+00:00 | 472.0 | True |

---

### `batch/patients.parquet` — 3,000 rows, 6 columns

| Column | Type | Description |
|--------|------|-------------|
| `patient_id` | string | `PT######`, joins to `lab_results` |
| `age` | int64 | 18–89 |
| `sex` | string | M / F |
| `country` | string | ISO-2 country code |
| `enrolled_date` | string (date) | 2023–2025 |
| `primary_condition` | string | Indication |

Sample:

| patient_id | age | sex | country | enrolled_date | primary_condition |
|---|---|---|---|---|---|
| PT100000 | 24 | F | FR | 2024-04-02 | TYPE 2 DIABETES MELLITUS |
| PT100001 | 73 | F | DE | 2024-02-14 | ALZHEIMER'S DISEASE |
| PT100002 | 65 | F | US | 2023-03-07 | ALZHEIMER'S DISEASE |

---

### `bronze_raw/adverse_events.ndjson` — 15,000 rows (raw, nested)

One JSON object per line, **identical to openFDA `drug/event` results**. Top-level keys:

| Key | Type | Description |
|-----|------|-------------|
| `safetyreportid` | string | Report ID |
| `receivedate` | string | Date received (YYYYMMDD) |
| `serious` | string | "1" = serious, "2" = non-serious |
| `primarysource` | object | `{reportercountry, qualification}` |
| `patient` | object | Nested: `patientsex`, `patientonsetage`, `drug[]`, `reaction[]` |

Use this as your **Bronze layer** — it mirrors exactly what openFDA returns.

---

### `streaming/stream_events.ndjson` — 28,255 rows (time-ordered mixed feed)

One JSON per line with `event_type` in `{sensor, lab_result, adverse_event}`, each with
`event_time`. The `replay_producer.py` emits these on a 5–10s timer re-stamped to "now".

| event_type | Additional fields |
|---|---|
| **sensor** | `batch_id`, `line`, `product`, `temperature_c`, `pressure_bar`, `ph`, `fill_volume_ml` |
| **lab_result** | `patient_id`, `test_code`, `value`, `unit`, `abnormal_flag` |
| **adverse_event** | `safetyreportid`, `serious`, `drug_primary`, `reaction_primary` |

---

## The "same data for everyone" rule

Distribute the **files + SHA256SUMS**. Have each person run:

```bash
python verify_data.py
# or on Linux/macOS:
cd data && sha256sum -c SHA256SUMS
```

Do **not** re-run the generator to "get your own copy" — parquet bytes vary across
library versions, so regeneration is for *scaling*, not for *matching*. The shipped
files are canonical.

---

## Adding real openFDA data (optional — run at home)

```bash
python data/scripts/fetch_openfda.py --endpoint drug/event --quarters 2024q1 2024q2
```

Downloads a bounded, frozen slice into `data/bronze_raw/openfda/` with its own checksums.
This script requires network access; it cannot run in a sandboxed environment.

> **Important:** If you add real openFDA data, you must carry the FDA disclaimer
> (reports are unvalidated, not for clinical decisions) and must not imply FDA
> endorsement. See [DISCLAIMER.md](DISCLAIMER.md).

---

## Hosting options (so everyone can pull)

Cloud-neutral, so no one's cloud gets an unfair edge:

- **GitHub Release** — attach a single `.zip` to a release (best if < ~2 GB)
- **Hugging Face dataset** — `huggingface-cli upload <user>/pharma-lakehouse-dataset . --repo-type dataset`
- **Kaggle dataset** — `kaggle datasets create -p .` (needs a `dataset-metadata.json`)

Whatever you choose, upload the files **and** `SHA256SUMS` together.

---

## Data dictionary

See [data/DATA_DICTIONARY.md](data/DATA_DICTIONARY.md) for the complete schema
documentation of every table and field.

---

## Disclaimer

**All data is synthetic.** See [DISCLAIMER.md](DISCLAIMER.md) for details,
including the FDA disclaimer that applies if real openFDA data is later added.

---

## License

[MIT](LICENSE)
