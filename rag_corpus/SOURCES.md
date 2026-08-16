# Sources & licensing

## Shipped now (synthetic, ready to use)
`documents/` contains ~10 ORIGINAL synthetic documents authored for this project,
spanning all five RAG categories: SOPs, clinical protocol, regulatory labeling &
submission, safety narratives (ICSRs), a research-style note, and enterprise glossary.
- **License:** original content, shareable (treat as CC BY 4.0).
- **Nature:** fully synthetic; fictional products (e.g., "LILVEXIN"). Not real FDA data.

## Real documents (pulled by the scripts, run with internet)
| Source | Script | Content | License / rules |
|---|---|---|---|
| openFDA `drug/label` (SPL) | `scripts/fetch_drug_labels.py` | Indications, boxed warnings, adverse reactions, dosage for real drugs | **U.S. public domain** — freely redistributable; keep FDA disclaimer, no endorsement |
| ClinicalTrials.gov API v2 | `scripts/fetch_clinicaltrials.py` | Protocol summaries, eligibility, outcomes | Public data; courtesy attribution to ClinicalTrials.gov |
| PMC Open Access Subset | `scripts/fetch_pmc_oa.py` | Full-text research articles | **Per-article CC license.** Script keeps only **CC0 / CC BY / CC BY-SA** and records attribution. Never bulk-scrape the PMC website (prohibited) — use the official API |

**Redistribution rule:** ship the synthetic docs freely; for real docs, keep each
file's recorded source + license + attribution (in `metadata.jsonl`) alongside it.
