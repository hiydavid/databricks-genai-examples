# Knowledge Graph Workspace Test Results (Template)

Copy this file to `knowledge-graph/.test-results/TEST_RESULTS.md` for manual tracking, or run `knowledge-graph/tests/run_workspace_tests.py` to generate and update it automatically.

> **Do not commit populated test results** containing workspace URLs, run URLs, or personal emails. `.test-results/` is gitignored.

## Run Configuration

- **Date (UTC):** `<YYYY-MM-DD HH:MM UTC>`
- **Databricks Profile:** `<PROFILE>`
- **Unity Catalog Target:** `<CATALOG>.<SCHEMA>` (Volume: `<VOLUME>`)
- **Lakebase Endpoint:** `projects/<PROJECT_ID>/branches/<BRANCH_ID>/endpoints/<ENDPOINT_ID>`
- **Embedding Model:** `<EMBEDDING_MODEL>`
- **Chat Model:** `<CHAT_MODEL>`

## Phase Summary

| Phase | Notebook | Status | Duration (s) | Key Metrics | Run ID |
| --- | --- | --- | --- | --- | --- |
| Phase 1 | `00_setup_and_ingest.py` | PENDING | - | pdfs=0, lakebase_ok=- | - |
| Phase 2 | `01_extract_triplets.py` | PENDING | - | passages=0, nodes=0, edges=0, same_as=0, orphans=0 | - |
| Phase 3 | `02_load_lakebase_graph.py` | PENDING | - | nodes=0, edges=0, embeddings=0, chunks=0 | - |
| Phase 4 | `03_graphrag_retrieval.py` | PENDING | - | questions=0, fallback_ok=-, avg_graph_ms=- | - |

## Detailed Test Checklist

### Phase 1 — Setup & SEC 10-K Ingestion
- [ ] `P1-01` UC schema and volume created idempotently
- [ ] `P1-02` SEC EDGAR 10-K filings fetched for NVDA, AMD, MSFT
- [ ] `P1-03` Valid PDFs (`%PDF-`, `> 1 KB`) written to UC Volume
- [ ] `P1-04` Lakebase Autoscaling OAuth connectivity verified (`sslmode=require`)
- [ ] `P1-05` Idempotent rerun verified

### Phase 2 — AI Functions Triplet Extraction & Entity Resolution
- [ ] `P2-01` `ai_parse_document` v2.0 parsed all 3 PDFs with 0 parse errors
- [ ] `P2-02` `kg_passages` populated for all 3 companies
- [ ] `P2-03` `ai_extract` v2.1 extracted non-null triplets with confidence scores
- [ ] `P2-04` All predicates conform to pinned ontology (`ALLOWED_PREDICATES` + `SAME_AS`)
- [ ] `P2-05` `kg_gold_triplets` matches 8-column contract with auditable `SAME_AS` merges
- [ ] `P2-06` Zero orphan edges between `kg_edges` and `kg_nodes`

### Phase 3 — Lakebase Autoscaling Schema & Graph Load
- [ ] `P3-01` 1024-d embeddings generated for all nodes and chunks
- [ ] `P3-02` `sql/schema.sql` applied (`vector`, `pg_trgm`, HNSW + GIN indexes)
- [ ] `P3-03` Lakebase row counts match UC Delta counts exactly
- [ ] `P3-04` `<=>` cosine self-match (`>= 0.99`) and `pg_trgm` `similarity()` pass
- [ ] `P3-05` Idempotent snapshot synchronization preserves row counts

### Phase 4 — Hybrid GraphRAG Retrieval & Flat-RAG Comparison
- [ ] `P4-01` `pg_trgm` fuzzy entity lookup resolves canonical entity
- [ ] `P4-02` Shortest-path recursive CTE completes cleanly
- [ ] `P4-03` All 3 multi-hop questions return hop-0 seeds + hop>=1 neighbors + edges
- [ ] `P4-04` Empty-seed fallback (`seed_floor=0.999`) triggers and recovers
- [ ] `P4-05` Unity Gateway Responses API synthesizes answers for Flat RAG and GraphRAG
- [ ] `P4-06` Qualitative & latency comparison recorded

## Notes & Issues Found

- _Record any workspace-specific observations, errors, or follow-up fixes here._
