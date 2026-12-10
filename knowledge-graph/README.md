# Knowledge Graph & GraphRAG on Databricks (AI Functions + Lakebase)

Build an end-to-end **Knowledge Graph** and **GraphRAG** pipeline on Databricks using two core components:

1. **Triplet Extraction with Databricks AI Functions** — Download public SEC EDGAR Form 10-K filings (NVIDIA, AMD, Microsoft), parse PDFs with `ai_parse_document` v2.0, extract typed entities and pinned-vocabulary relationships with `ai_extract` v2.1, resolve aliases across filings with trigram Jaccard + containment similarity, and materialize governed Unity Catalog Delta tables (`kg_gold_triplets`, `kg_nodes`, `kg_edges`).
2. **Graph Storage & Hybrid GraphRAG Retrieval on Lakebase Autoscaling** — Load nodes, edges, and `pgvector` embeddings into **Lakebase Autoscaling Postgres**, run hybrid retrieval (`pgvector` HNSW semantic seeding + bounded `WITH RECURSIVE` k-hop traversal), and compare **Flat Vector RAG** vs. **Lakebase GraphRAG** side-by-side using Unity Gateway's unified Responses API.

> **Honest capability note:** Lakebase is managed PostgreSQL — there is no native property-graph engine (no Apache AGE / Cypher). This example builds GraphRAG on verified Lakebase Postgres extensions (`vector` for pgvector HNSW, `pg_trgm` for fuzzy entity lookup) plus relational `nodes`/`edges` tables and `WITH RECURSIVE` CTEs. This pattern is well-suited for bounded k-hop operational retrieval (2–3 hops), not billion-edge graph analytics.

## Architecture

```text
SEC EDGAR 10-K (NVDA, AMD, MSFT)
  └─> UC Volume PDFs (/Volumes/<catalog>/<schema>/<volume>/sec_10k/)
        └─> ai_parse_document(..., map('version', '2.0'))        -> kg_raw_parsed
              └─> ai_prep_search(parsed, map('schema', ...))     -> kg_prepped_docs / kg_passages
                    └─> ai_extract(..., map('version', '2.1'))   -> kg_raw_mentions
                          └─> trigram entity resolution (SAME_AS)-> kg_gold_triplets / kg_nodes / kg_edges
                                └─> Embeddings (system.ai.gte-large-en) + psycopg -> Lakebase Postgres (graph.*)
                                      └─> pgvector seed + WITH RECURSIVE k-hop -> Unity Gateway Responses API
```

## Layout

- `00_setup_and_ingest.py` — Widget configuration, idempotent Unity Catalog schema/volume setup, SEC EDGAR 10-K Item 1 & Item 1A ingestion into PDFs, and Lakebase Autoscaling connectivity check.
- `01_extract_triplets.py` — Component 1: `ai_parse_document` v2.0, `ai_prep_search()` semantic chunking + enrichment, `ai_extract` v2.1 pinned-ontology extraction, trigram entity resolution, and Delta materialization.
- `02_load_lakebase_graph.py` — Component 2a: configurable-dimension embeddings (1024-d `system.ai.gte-large-en` by default), Lakebase Autoscaling OAuth auth (`w.postgres`), templated `sql/schema.sql` + `sql/graph_functions.sql` deployment, and snapshot synchronization into `graph.nodes`, `graph.edges`, `graph.node_embeddings`, and `graph.chunks`.
- `03_graphrag_retrieval.py` — Component 2b: hybrid GraphRAG retrieval (`sql/graphrag_retrieval.sql`), `pg_trgm` fuzzy entity lookup + `graph.neighbors()` / `graph.shortest_path()` / `graph.follow()`, and Flat Vector RAG vs. GraphRAG synthesis via Unity Gateway Responses API.
- `sec_ingest.py` — Pure-Python SEC EDGAR HTML section extractor and `fpdf2` PDF renderer.
- `graph_pipeline.py` — Pure-Python chunking utilities, pinned `ai_extract` v2.1 schema, predicate filtering, trigram Jaccard + containment entity resolution, and FK-safe graph assembly.
- `graph_retrieve.py` — Dependency-free in-memory twin of `sql/graphrag_retrieval.sql` for offline validation.
- `sql/schema.sql` — Lakebase Postgres DDL (`vector`, `pg_trgm`, tables, HNSW/GIN/B-tree indexes).
- `sql/graph_functions.sql` — Reusable Postgres graph helpers (`graph.edges_both`, `graph.neighbors()`, `graph.shortest_path()`, `graph.follow()`).
- `sql/graphrag_retrieval.sql` — Parameterized `psycopg` 3 hybrid GraphRAG retrieval query.
- `tests/` — Offline `pytest` validation suites for every phase (`test_phase1_setup.py` through `test_phase4_retrieval.py`).

## Prerequisites

- **Compute:** **Serverless Notebook (Environment v3+, latest recommended)** or a classic cluster running **Databricks Runtime 18.2+** (required for `ai_prep_search()` Beta and `ai_parse_document` v2.0 with `VARIANT`). All notebooks use Unity Catalog tables, `/Volumes/...` paths, and pure Python/SQL APIs with no classic-only Spark dependencies.
- **Unity Catalog** privileges: `USE CATALOG`, `CREATE SCHEMA` (if creating a new schema), `CREATE VOLUME`, and `CREATE TABLE` on your target `<catalog>.<schema>`.
- **Outbound access to `data.sec.gov` / `www.sec.gov`** from the cluster running `00_setup_and_ingest.py` (SEC requires a descriptive `User-Agent` header set via the `sec_user_agent` widget).
- **Lakebase Autoscaling project** (AWS/Azure GA, GCP Beta). Provisioned Lakebase (`databricks database` / `w.database`) is retired — always use Autoscaling (`databricks postgres` / `w.postgres`).
- **Databricks model access (Unity Gateway `system.ai.*`):**
  - **Embeddings (1024-d):** `system.ai.gte-large-en` (default; queried via `/ai-gateway/mlflow/v1/embeddings`).
  - **Chat / synthesis:** `system.ai.claude-sonnet-4-6` (discover available `system.ai.*` services with `databricks ai-gateway list-model-services --parent schemas/system.ai --view BASIC`).

### Create a Lakebase Autoscaling project (CLI)

If you do not already have a Lakebase Autoscaling project, create one with the Databricks CLI (`>= v0.294.0`):

```bash
# 1. Create a Lakebase Autoscaling project (auto-provisions production branch + primary endpoint)
databricks postgres create-project kg-graphrag \
  --json '{"spec": {"display_name": "Knowledge Graph GraphRAG Demo"}}' \
  --profile <PROFILE>

# 2. Discover your endpoint resource path (pass this to the lakebase_endpoint widget)
databricks postgres list-endpoints projects/kg-graphrag/branches/production --profile <PROFILE>
# Example output name: projects/kg-graphrag/branches/production/endpoints/primary
```

> **Why `psycopg` synchronization instead of Lakebase Synced Tables?** Lakebase Synced Tables map Unity Catalog `ARRAY` columns to Postgres `JSONB` rather than a dimensioned `VECTOR`, and synced tables are read-only in Postgres. Loading through `psycopg` 3 gives native `pgvector` HNSW indexes, FK integrity, and exact snapshot reconciliation. The configured dimension must be `1–2000`; changing it on an existing schema requires `reset_graph_tables=true` so the vector tables can be recreated.

## How to run

### 1. Run in a Databricks Workspace

Import or sync this folder into Databricks Repos / Workspace, attach a DBR 18.2+ cluster (or Serverless Notebook environment v3+), and run the notebooks in order:

1. `00_setup_and_ingest.py` — Set `catalog`, `schema`, `volume`, `sec_user_agent`, and `lakebase_endpoint` widgets, then run all cells.
2. `01_extract_triplets.py` — Parses PDFs with `ai_parse_document` v2.0, extracts cited triplets with `ai_extract` v2.1, aggregates cross-filing provenance, resolves entities, and materializes UC Delta tables.
3. `02_load_lakebase_graph.py` — Computes embeddings, applies the dimension-templated `sql/schema.sql`, and synchronizes the graph + chunks snapshot into Lakebase Autoscaling.
4. `03_graphrag_retrieval.py` — Runs hybrid GraphRAG retrieval, fuzzy `pg_trgm` + path queries, and compares Flat Vector RAG vs. GraphRAG side-by-side.

Every notebook ends with a **Workspace Validation** assertion cell that verifies that phase's outputs live.

### 2. Run local offline validation tests (`unittest` or `pytest`)

No Databricks workspace, Lakebase instance, or third-party packages are required to run the offline test suite:

```bash
# Zero-dependency stdlib runner (works offline out of the box)
python3 -m unittest discover -s knowledge-graph/tests -v

# Or per phase:
python3 -m unittest discover -s knowledge-graph/tests -p "test_phase1_*.py" -v
python3 -m unittest discover -s knowledge-graph/tests -p "test_phase2_*.py" -v
python3 -m unittest discover -s knowledge-graph/tests -p "test_phase3_*.py" -v
python3 -m unittest discover -s knowledge-graph/tests -p "test_phase4_*.py" -v

# Or with pytest if installed:
pytest knowledge-graph/tests/ -v
```

## Operational guardrails

- **Materialize AI Functions once:** Both `ai_parse_document` and `ai_extract` run model inference per row. Always persist outputs to Delta tables (`kg_raw_parsed`, `kg_raw_mentions`) and never re-invoke them in downstream queries. Extraction defaults to standard mode for short chunks; use the `extraction_mode=precision` widget only for unusually complex inputs.
- **Pin the relation vocabulary:** Constraining predicates via `ai_extract`'s `enum` schema plus a post-extraction allowlist prevents predicate explosion (`IS_LOCATED_IN`, `OPERATES_IN_REGION`, etc.) that fragments graph traversal.
- **Preserve cited provenance:** Logical edges remain unique, while their JSONB props retain deduplicated evidence, source chunks, confidence, and exact STRING-input citation offsets from every filing mention.
- **Bound `max_hops` to 2 on dense graphs:** Recursive-CTE cost grows with graph density; keep `max_hops=2` by default and include per-path cycle guards (`NOT (next_id = ANY(visited))`).
- **Calibrate `seed_floor` to your embedding model:** `seed_floor = -1.0` keeps all top-`seed_k` seeds. Under noisy corpora, raise `seed_floor` (e.g., `0.45–0.55` for `databricks-gte-large-en`) and always handle the empty-seed case (fall back to `-1.0` or decline to answer).
- **Use `sslmode=require` and refresh OAuth tokens:** Lakebase OAuth credentials expire after 1 hour; long-running apps should refresh tokens before expiry.

## References

- [Databricks AI Functions](https://docs.databricks.com/large-language-models/ai-functions)
- [Databricks Lakebase Postgres](https://docs.databricks.com/oltp/projects/manage-projects)
- [Unity Gateway Model Services](https://docs.databricks.com/aws/en/ai-gateway/query-model-services)
- [Lakebase Cookbook — GraphRAG](https://github.com/databricks-solutions/lakebase-cookbook/tree/main/agents/graphrag)
