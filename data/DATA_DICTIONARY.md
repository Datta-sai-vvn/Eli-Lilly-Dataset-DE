# Data dictionary

All data is **synthetic**. Schemas mirror real public sources so pipeline code is
a drop-in when you later add real openFDA / ClinicalTrials.gov files.

## batch/patients.parquet  (real-world-evidence spine)
| field | type | notes |
|---|---|---|
| patient_id | string | `PT######`, joins to lab_results |
| age | int | 18–89 |
| sex | string | M / F |
| country | string | ISO-2 |
| enrolled_date | date | 2023–2025 |
| primary_condition | string | indication |

## batch/adverse_events.parquet  (pharmacovigilance, flattened)
| field | type | notes |
|---|---|---|
| safetyreportid | string | matches bronze_raw nested record |
| receivedate | date | report received |
| serious | int | 1 = serious, 2 = non-serious (openFDA convention) |
| patient_sex | string | M / F |
| patient_age | int | years |
| drug_primary | string | first suspect drug |
| drugs | string | `|`-separated |
| num_drugs | int | |
| reaction_primary | string | MedDRA-style preferred term |
| reactions | string | `|`-separated |
| num_reactions | int | |

## bronze_raw/adverse_events.ndjson  (pharmacovigilance, RAW)
One JSON object per line, **identical to openFDA `drug/event` results**:
`safetyreportid`, `receivedate`, `serious`, `primarysource{}`, and nested
`patient{ patientsex, patientonsetage, drug[]{medicinalproduct, drugindication},
reaction[]{reactionmeddrapt, reactionoutcome} }`. Use this as your Bronze layer.

## batch/clinical_trials.parquet  (clinical operations)
`nct_id, brief_title, phase, overall_status, condition, intervention, sponsor,
enrollment, start_date, primary_completion_date` — shaped like ClinicalTrials.gov.

## batch/lab_results.parquet  (laboratory)
`result_id, patient_id, test_code, value, unit, ref_low, ref_high,
abnormal_flag (H/L/N), collected_at (ISO ts)`.

## batch/manufacturing_batches.parquet  (manufacturing)
`batch_id, line, product, start_time, mean_fill_ml, out_of_spec (bool)` —
~8% flagged out_of_spec, the label for anomaly-detection models.

## streaming/stream_events.ndjson  (real-time feed source)
Time-ordered mixed feed, one JSON per line, `event_type` in {sensor, lab_result,
adverse_event}, each with `event_time`. `replay_producer.py` emits these on a
5–10s timer re-stamped to "now".

- **sensor**: batch_id, line, product, temperature_c, pressure_bar, ph, fill_volume_ml
- **lab_result**: patient_id, test_code, value, unit, abnormal_flag
- **adverse_event**: safetyreportid, serious, drug_primary, reaction_primary
