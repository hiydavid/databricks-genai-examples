# AGENTS.md — knowledge-graph/ (AI Functions + Lakebase GraphRAG)

Folder-local rules for working in this example. The repo root `AGENTS.md` also applies.

## What this is

A 4-phase example (`PLAN.md`) that extracts an enterprise knowledge graph from public SEC
EDGAR Form 10-K filings (NVIDIA, AMD, Microsoft) using Databricks AI Functions
(`ai_parse_document` v2.0 + `ai_extract` v2.1), resolves entities across documents, and
serves hybrid GraphRAG retrieval from **Lakebase Autoscaling Postgres** (`pgvector` HNSW +
`WITH RECURSIVE` CTEs + `pg_trgm`).

## Hard rules

- **Preserve cell markers:** Every notebook `.py` keeps `# Databricks notebook source` on
  line 1 and `# COMMAND ----------` between cells. Markdown cells use `# MAGIC %md`.
- **Lakebase Autoscaling only:** Always use `databricks postgres` / `w.postgres`
  (`get_endpoint`, `generate_database_credential`) with `sslmode="require"`. Never use
  the retired Provisioned Lakebase API (`databricks database` / `w.database`).
- **Task-specific AI Functions first:** Prefer `ai_parse_document` v2.0 and `ai_extract`
  v2.1 over `ai_query`. Check VARIANT nulls with `is_variant_null(...)`, not SQL `IS NULL`.
- **Materialize AI outputs once:** Always write AI Function outputs to Delta tables before
  downstream querying.
- **No secrets, no real identifiers:** Never commit tokens, PATs, workspace URLs, or real
  emails. Use widgets and placeholder defaults (e.g., `contact@example.com` for the SEC
  `User-Agent` header).
- **Idempotent reruns:** Every notebook (`00`–`03`) must be safe to rerun without
  duplicating rows or failing on existing schemas/volumes/tables.
- **Scoped changes:** Keep all edits inside `knowledge-graph/`.

## Run order

`00_setup_and_ingest.py` -> `01_extract_triplets.py` -> `02_load_lakebase_graph.py` ->
`03_graphrag_retrieval.py`

## Validation

Run offline `pytest` tests after each phase:

```bash
python3 -m unittest discover -s knowledge-graph/tests -v
# or: pytest knowledge-graph/tests/ -v
```
