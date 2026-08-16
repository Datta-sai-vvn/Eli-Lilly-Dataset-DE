# RAG corpus — pharma documents (for the lakehouse project's RAG use case)

A **separate** document corpus for the Retrieval-Augmented Generation layer
("secure semantic search across research documents, clinical protocols, regulatory
submissions, SOPs and enterprise knowledge"). Kept apart from the structured dataset
on purpose — this folder feeds the vector store, not the lakehouse tables.

## Layout
```
documents/
  sops/  protocols/  regulatory/  safety_narratives/  research/  enterprise/
                     # ~10 SYNTHETIC, ready-to-use docs (all 5 RAG categories)
  real_drug_labels/  real_trials/  real_research/     # created by the scripts
scripts/
  fetch_drug_labels.py     # REAL FDA SPL labels  (public domain)
  fetch_clinicaltrials.py  # REAL trial protocols (public data)
  fetch_pmc_oa.py          # REAL CC-BY research articles
metadata.jsonl             # one row per doc: doc_id, title, category, source, license, path
SOURCES.md  DISCLAIMER.md  SHA256SUMS
```

## Use it in a RAG pipeline
1. **Load** every file under `documents/` (walk recursively; keep the folder name as
   the `category` and read `metadata.jsonl` for source/license).
2. **Chunk** ~500–800 tokens with ~10% overlap; keep the YAML front-matter fields and
   `category`/`source`/`license` as chunk metadata so answers can cite and filter.
3. **Embed** with any model (e.g., a local sentence-transformer, or Azure OpenAI /
   Vertex / OpenAI embeddings) and index in a vector store (Chroma/Qdrant/pgvector or
   Azure AI Search / Vertex Vector Search).
4. **Retrieve + generate**, returning citations from the chunk metadata. Filter by
   `category` for scoped search (e.g., only `regulatory_labeling`).

## Add real documents (run with internet; sandbox can't reach these hosts)
```bash
python scripts/fetch_drug_labels.py --boxed-only --limit 50
python scripts/fetch_clinicaltrials.py --condition "type 2 diabetes" --max 25
python scripts/fetch_pmc_oa.py --query "type 2 diabetes incretin" --max 15
```
Then re-run the checksum step. See SOURCES.md for licensing; keep attribution for
real docs. The shipped synthetic docs are enough to build and demo RAG today.
