"""
Generate a synthetic-but-realistic pharmaceutical dataset for the
"Senior Data Engineer / Eli Lilly" lakehouse project.

Covers the resume's use cases across batch and streaming:
  - pharmacovigilance  -> adverse_events  (openFDA drug/event schema, drop-in)
  - clinical operations -> clinical_trials (ClinicalTrials.gov-shaped)
  - laboratory          -> lab_results
  - manufacturing       -> manufacturing_batches + sensor telemetry (streaming)
  - patients            -> patients (real-world-evidence spine)

Outputs:
  batch/*.parquet            columnar tables for Spark / BigQuery / Synapse / Athena
  bronze_raw/adverse_events.ndjson   nested JSON identical to openFDA drug/event
  streaming/stream_events.ndjson     time-ordered mixed event feed for replay

All data is SYNTHETIC. No real patients. Seeded for reproducibility, but the
canonical shared copy is the SHIPPED files + SHA256SUMS (parquet bytes are not
guaranteed identical across library versions -- verify the files, don't re-gen).
"""

import os
import json
import random
import argparse
from datetime import datetime, timedelta, timezone

import numpy as np
import pandas as pd

SEED = 42

# --- small realistic vocabularies (Eli Lilly-flavoured where sensible) --------
DRUGS = [
    "INSULIN GLARGINE", "DULAGLUTIDE", "TIRZEPATIDE", "OLANZAPINE", "DONANEMAB",
    "METFORMIN", "ATORVASTATIN", "LISINOPRIL", "WARFARIN", "PREDNISONE",
    "ADALIMUMAB", "PEMBROLIZUMAB", "PACLITAXEL", "ASPIRIN", "AMOXICILLIN",
    "SEMAGLUTIDE", "EMPAGLIFLOZIN", "APIXABAN", "LEVOTHYROXINE", "SERTRALINE",
]
REACTIONS = [
    "NAUSEA", "HEADACHE", "DIZZINESS", "FATIGUE", "RASH", "VOMITING",
    "DIARRHOEA", "HYPOGLYCAEMIA", "INJECTION SITE REACTION", "DYSPNOEA",
    "PYREXIA", "ABDOMINAL PAIN", "DECREASED APPETITE", "CONSTIPATION",
    "ARTHRALGIA", "INSOMNIA", "ANXIETY", "WEIGHT DECREASED", "OEDEMA PERIPHERAL",
]
INDICATIONS = [
    "TYPE 2 DIABETES MELLITUS", "OBESITY", "HYPERTENSION", "HYPERLIPIDAEMIA",
    "RHEUMATOID ARTHRITIS", "ALZHEIMER'S DISEASE", "MAJOR DEPRESSIVE DISORDER",
    "ATRIAL FIBRILLATION", "HYPOTHYROIDISM", "BREAST CANCER",
]
COUNTRIES = ["US", "GB", "DE", "JP", "CA", "FR", "IN", "BR", "AU", "IT"]
TRIAL_STATUS = ["RECRUITING", "COMPLETED", "ACTIVE_NOT_RECRUITING",
                "TERMINATED", "NOT_YET_RECRUITING"]
PHASES = ["PHASE1", "PHASE1/PHASE2", "PHASE2", "PHASE2/PHASE3", "PHASE3", "PHASE4"]
SPONSORS = ["Eli Lilly and Company", "NIH", "Mayo Clinic", "Pfizer",
            "AstraZeneca", "University of Indiana", "Novo Nordisk"]

# lab test -> (unit, low, high, sd)
LAB_TESTS = {
    "GLUCOSE": ("mg/dL", 70, 140, 25),
    "HBA1C": ("%", 4.5, 9.0, 1.2),
    "ALT": ("U/L", 7, 55, 15),
    "AST": ("U/L", 8, 48, 14),
    "CREATININE": ("mg/dL", 0.6, 1.3, 0.25),
    "HEMOGLOBIN": ("g/dL", 12.0, 17.5, 1.5),
    "LDL": ("mg/dL", 60, 190, 35),
    "WBC": ("10^9/L", 4.0, 11.0, 2.0),
}
MFG_LINES = ["LINE-A", "LINE-B", "LINE-C"]


def daterange_str(start, end, rng):
    d = start + timedelta(days=int(rng.integers(0, (end - start).days)))
    return d.strftime("%Y%m%d"), d


def gen_patients(n, rng):
    return pd.DataFrame({
        "patient_id": [f"PT{100000 + i}" for i in range(n)],
        "age": rng.integers(18, 90, n),
        "sex": rng.choice(["M", "F"], n),
        "country": rng.choice(COUNTRIES, n, p=_norm([40, 12, 10, 9, 7, 6, 6, 4, 3, 3])),
        "enrolled_date": [(datetime(2023, 1, 1) + timedelta(days=int(x))).date()
                          for x in rng.integers(0, 900, n)],
        "primary_condition": rng.choice(INDICATIONS, n),
    })


def _norm(w):
    w = np.array(w, float)
    return (w / w.sum()).tolist()


def gen_adverse_events(n, patients, rng):
    """Return (flat_df, nested_records) where nested matches openFDA drug/event."""
    start, end = datetime(2023, 1, 1), datetime(2025, 12, 31)
    flat, nested = [], []
    for i in range(n):
        recv_str, recv_d = daterange_str(start, end, rng)
        serious = int(rng.choice([1, 2], p=[0.28, 0.72]))  # 1=serious, 2=non
        n_drugs = int(rng.integers(1, 4))
        n_reac = int(rng.integers(1, 4))
        drugs = list(rng.choice(DRUGS, n_drugs, replace=False))
        reacs = list(rng.choice(REACTIONS, n_reac, replace=False))
        sex = int(rng.choice([1, 2]))            # openFDA: 1=male, 2=female
        age = int(rng.integers(18, 90))
        rid = f"{10000000 + i}-{int(rng.integers(0, 9))}"

        nested.append({
            "safetyreportid": rid,
            "receivedate": recv_str,
            "serious": str(serious),
            "primarysource": {"reportercountry": str(rng.choice(COUNTRIES)),
                              "qualification": str(int(rng.integers(1, 6)))},
            "patient": {
                "patientsex": str(sex),
                "patientonsetage": str(age),
                "patientonsetageunit": "801",  # years
                "drug": [{"medicinalproduct": d,
                          "drugindication": str(rng.choice(INDICATIONS)),
                          "drugcharacterization": "1"} for d in drugs],
                "reaction": [{"reactionmeddrapt": r,
                              "reactionoutcome": str(int(rng.integers(1, 7)))}
                             for r in reacs],
            },
        })
        flat.append({
            "safetyreportid": rid,
            "receivedate": recv_d.date(),
            "serious": serious,
            "patient_sex": {1: "M", 2: "F"}[sex],
            "patient_age": age,
            "drug_primary": drugs[0],
            "drugs": "|".join(drugs),
            "num_drugs": n_drugs,
            "reaction_primary": reacs[0],
            "reactions": "|".join(reacs),
            "num_reactions": n_reac,
        })
    return pd.DataFrame(flat), nested


def gen_clinical_trials(n, rng):
    start = datetime(2020, 1, 1)
    rows = []
    for i in range(n):
        s_str, s_d = daterange_str(start, datetime(2025, 6, 1), rng)
        enroll = int(rng.integers(20, 1500))
        rows.append({
            "nct_id": f"NCT{40000000 + i}",
            "brief_title": f"A Study of {rng.choice(DRUGS)} in {rng.choice(INDICATIONS).title()}",
            "phase": rng.choice(PHASES),
            "overall_status": rng.choice(TRIAL_STATUS),
            "condition": rng.choice(INDICATIONS),
            "intervention": rng.choice(DRUGS),
            "sponsor": rng.choice(SPONSORS, p=_norm([30, 12, 10, 12, 12, 12, 12])),
            "enrollment": enroll,
            "start_date": s_d.date(),
            "primary_completion_date": (s_d + timedelta(days=int(rng.integers(180, 1200)))).date(),
        })
    return pd.DataFrame(rows)


def gen_lab_results(n, patients, rng):
    pids = patients["patient_id"].values
    tests = list(LAB_TESTS.keys())
    rows = []
    base = datetime(2024, 1, 1, tzinfo=timezone.utc)
    for i in range(n):
        t = random.choice(tests)
        unit, lo, hi, sd = LAB_TESTS[t]
        mid = (lo + hi) / 2
        val = float(np.round(rng.normal(mid, sd), 2))
        flag = "H" if val > hi else ("L" if val < lo else "N")
        ts = base + timedelta(minutes=int(rng.integers(0, 60 * 24 * 300)))
        rows.append({
            "result_id": f"LAB{2000000 + i}",
            "patient_id": random.choice(pids),
            "test_code": t,
            "value": val,
            "unit": unit,
            "ref_low": lo,
            "ref_high": hi,
            "abnormal_flag": flag,
            "collected_at": ts.isoformat(),
        })
    return pd.DataFrame(rows)


def gen_manufacturing(n_batches, rng):
    """Batch metadata + a list of streaming sensor readings (with injected anomalies)."""
    batch_rows, sensor_events = [], []
    base = datetime(2025, 6, 1, tzinfo=timezone.utc)
    for b in range(n_batches):
        line = random.choice(MFG_LINES)
        product = random.choice(DRUGS)
        batch_id = f"B{line[-1]}{50000 + b}"
        anomaly = rng.random() < 0.08   # 8% of batches drift out of spec
        start = base + timedelta(hours=int(rng.integers(0, 24 * 60)))
        n_read = int(rng.integers(15, 40))
        yields = []
        for k in range(n_read):
            ts = start + timedelta(minutes=k * 2)
            temp = float(np.round(rng.normal(37.0 if not anomaly else 41.5, 0.6), 2))
            pressure = float(np.round(rng.normal(1.20 if not anomaly else 1.55, 0.05), 3))
            ph = float(np.round(rng.normal(7.0 if not anomaly else 6.3, 0.15), 2))
            fill = float(np.round(rng.normal(500 if not anomaly else 472, 6), 1))
            yields.append(fill)
            sensor_events.append({
                "event_type": "sensor",
                "event_time": ts.isoformat(),
                "batch_id": batch_id, "line": line, "product": product,
                "temperature_c": temp, "pressure_bar": pressure,
                "ph": ph, "fill_volume_ml": fill,
            })
        batch_rows.append({
            "batch_id": batch_id, "line": line, "product": product,
            "start_time": start.isoformat(),
            "mean_fill_ml": float(np.round(np.mean(yields), 1)),
            "out_of_spec": bool(anomaly),
        })
    return pd.DataFrame(batch_rows), sensor_events


def build_stream(sensor_events, labs_df, ae_nested, rng, max_events):
    """Interleave sensor + lab + adverse-event records into one time-ordered feed."""
    stream = list(sensor_events)
    for _, r in labs_df.sample(min(len(labs_df), max_events // 3),
                               random_state=SEED).iterrows():
        stream.append({"event_type": "lab_result", "event_time": r["collected_at"],
                       "patient_id": r["patient_id"], "test_code": r["test_code"],
                       "value": r["value"], "unit": r["unit"],
                       "abnormal_flag": r["abnormal_flag"]})
    for rec in random.sample(ae_nested, min(len(ae_nested), max_events // 3)):
        # place adverse events on the same synthetic streaming window
        ts = datetime(2025, 6, 1, tzinfo=timezone.utc) + timedelta(
            minutes=int(rng.integers(0, 60 * 24 * 60)))
        stream.append({"event_type": "adverse_event", "event_time": ts.isoformat(),
                       "safetyreportid": rec["safetyreportid"],
                       "serious": rec["serious"],
                       "drug_primary": rec["patient"]["drug"][0]["medicinalproduct"],
                       "reaction_primary": rec["patient"]["reaction"][0]["reactionmeddrapt"]})
    stream.sort(key=lambda e: e["event_time"])
    return stream


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(os.path.dirname(__file__), ".."))
    ap.add_argument("--scale", type=float, default=1.0,
                    help="multiply all row counts (e.g. 5 for a bigger dataset)")
    args = ap.parse_args()

    random.seed(SEED)
    rng = np.random.default_rng(SEED)
    s = args.scale
    out = os.path.abspath(args.out)
    for d in ("batch", "bronze_raw", "streaming"):
        os.makedirs(os.path.join(out, d), exist_ok=True)

    print("patients...");     patients = gen_patients(int(3000 * s), rng)
    print("adverse events..."); ae_flat, ae_nested = gen_adverse_events(int(15000 * s), patients, rng)
    print("clinical trials..."); trials = gen_clinical_trials(int(800 * s), rng)
    print("lab results...");   labs = gen_lab_results(int(60000 * s), patients, rng)
    print("manufacturing..."); batches, sensors = gen_manufacturing(int(300 * s), rng)
    print("stream feed...");   stream = build_stream(sensors, labs, ae_nested, rng, int(30000 * s))

    # batch parquet
    patients.to_parquet(f"{out}/batch/patients.parquet", index=False)
    ae_flat.to_parquet(f"{out}/batch/adverse_events.parquet", index=False)
    trials.to_parquet(f"{out}/batch/clinical_trials.parquet", index=False)
    labs.to_parquet(f"{out}/batch/lab_results.parquet", index=False)
    batches.to_parquet(f"{out}/batch/manufacturing_batches.parquet", index=False)

    # bronze raw (openFDA-shaped)
    with open(f"{out}/bronze_raw/adverse_events.ndjson", "w") as f:
        for r in ae_nested:
            f.write(json.dumps(r) + "\n")

    # streaming feed
    with open(f"{out}/streaming/stream_events.ndjson", "w") as f:
        for e in stream:
            f.write(json.dumps(e) + "\n")

    print(f"\nDone. patients={len(patients)} adverse_events={len(ae_flat)} "
          f"trials={len(trials)} labs={len(labs)} batches={len(batches)} "
          f"stream_events={len(stream)}")


if __name__ == "__main__":
    main()
