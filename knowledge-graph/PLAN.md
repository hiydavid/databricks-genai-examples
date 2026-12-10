# Knowledge Graph & GraphRAG on Databricks — Phased Implementation

## Status

- **Phase 1: COMPLETE** — Foundation, scaffolding (`README.md`, `AGENTS.md`, `PLAN.md`, `requirements.txt`), `sec_ingest.py`, `00_setup_and_ingest.py`, and `tests/test_phase1_setup.py`.
- **Phase 2: COMPLETE** — `graph_pipeline.py`, `01_extract_triplets.py` (`ai_parse_document` v2.0 + `ai_extract` v2.1 + trigram/acronym entity resolution to UC Delta), and `tests/test_phase2_extraction.py`.
- **Phase 3: COMPLETE** — `sql/schema.sql`, `02_load_lakebase_graph.py` (embeddings + `w.postgres` OAuth + `psycopg` 3 idempotent load into Lakebase Autoscaling), and `tests/test_phase3_lakebase_load.py`.
- **Phase 4: COMPLETE** — `sql/graphrag_retrieval.sql`, `graph_retrieve.py` (offline twin), `03_graphrag_retrieval.py` (GraphRAG + `pg_trgm`/path queries + Flat RAG comparison via Unity Gateway Responses API), and `tests/test_phase4_retrieval.py`.

Conventions and hard rules live in `AGENTS.md`; user-facing setup and run instructions live in `README.md`.

## Phase 1: Foundation, Scaffolding & SEC 10-K Ingestion — COMPLETE

- Created `README.md`, `AGENTS.md`, `PLAN.md`, `requirements.txt`, `sec_ingest.py`, and `00_setup_and_ingest.py`.
- Fetches Item 1 (Business) and Item 1A (Risk Factors) from public SEC EDGAR Form 10-K filings for NVIDIA, AMD, and Microsoft and renders concise PDFs to a Unity Catalog Volume.
- Provides Lakebase Autoscaling (`w.postgres`) OAuth connectivity helper and workspace validation cell.
- Validated offline with `tests/test_phase1_setup.py`.

## Phase 2: Component 1 — AI Functions Triplet Extraction & Entity Resolution — COMPLETE

- Created `graph_pipeline.py` (chunking, pinned `ai_extract` v2.1 schema, predicate allowlist, trigram Jaccard + containment + acronym union-find resolver, `SAME_AS` emission, FK-safe node/edge assembly) and `01_extract_triplets.py`.
- Materializes `kg_raw_parsed`, `kg_passages`, `kg_raw_extractions`, `kg_raw_mentions`, `kg_gold_triplets`, `kg_nodes`, and `kg_edges` in Unity Catalog Delta.
- Validated offline with `tests/test_phase2_extraction.py`.

## Phase 3: Component 2a — Lakebase Autoscaling Schema, Embeddings & Graph Load — COMPLETE

- Created `sql/schema.sql` (`vector`, `pg_trgm`, `graph.nodes`, `graph.edges`, `graph.node_embeddings`, `graph.chunks`, HNSW/GIN/B-tree indexes) and `02_load_lakebase_graph.py`.
- Embeds nodes and chunks with a validated configurable dimension (1024d by default) and synchronizes the UC snapshot into Lakebase Autoscaling via `w.postgres` OAuth + `psycopg` 3 (`sslmode="require"`).
- Validated offline with `tests/test_phase3_lakebase_load.py`.

## Phase 4: Component 2b — Hybrid GraphRAG Retrieval & Flat-RAG Comparison — COMPLETE

- Created `sql/graphrag_retrieval.sql`, `graph_retrieve.py` (offline twin), and `03_graphrag_retrieval.py`.
- Compares Flat Vector RAG (`graph.chunks`) vs. Lakebase GraphRAG (`pgvector` HNSW seed + bounded `WITH RECURSIVE` traversal + connecting edges/evidence) using Unity Gateway Responses API (`/ai-gateway/mlflow/v1/responses`).
- Validated offline with `tests/test_phase4_retrieval.py` and the full `knowledge-graph/tests/` suite.

## Phase Completion Criteria

Each phase satisfies:

- Runs after the preceding phase without manual code changes beyond widget configuration.
- Keeps all files scoped inside `knowledge-graph/`.
- Preserves Databricks notebook cell markers (`# Databricks notebook source`, `# COMMAND ----------`).
- Uses Lakebase Autoscaling (`w.postgres`) only and commits zero secrets or real emails.
- Passes its offline `unittest`/`pytest` suite and includes a workspace validation cell at the end of its notebook.
