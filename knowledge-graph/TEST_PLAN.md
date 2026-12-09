# Workspace Test Plan — Knowledge Graph & GraphRAG on Databricks

This document defines the end-to-end **Databricks workspace test plan** for all four phases of `knowledge-graph/`, the execution workflow (upload `knowledge-graph/` to your workspace, execute each notebook on Serverless compute, and validate every test case), and how results are tracked across runs.

## Pre-Flight Checklist

Before running Phase 1 on a Databricks workspace (configured with `--profile genie-workbench`, or any target profile), verify:

1. **CLI & Authentication:** `databricks current-user me --profile <PROFILE>` succeeds (Databricks CLI `>= v1.0.0`).
2. **Compute / Runtime requirement:** **Serverless environment v4** (`"client": "4"`) or **DBR 18.2+** — required for `ai_prep_search()` (Beta; requires DBR 18.2+ / Serverless env v3+) and `ai_parse_document` v2.0 (requires DBR 17.3+).
3. **Unity Catalog target:** Choose an existing catalog where you have `CREATE SCHEMA`, `CREATE VOLUME`, and `CREATE TABLE` privileges (e.g., `genie_workbench_dev_catalog`; verify with `databricks catalogs list --profile <PROFILE>`).
4. **Lakebase Autoscaling target:** Create a fresh Lakebase Autoscaling project (`kg-graphrag-test`) or a dedicated TTL test branch on an existing project, then capture the endpoint path (`projects/<PROJECT_ID>/branches/<BRANCH_ID>/endpoints/<ENDPOINT_ID>`).
5. **Unity Gateway Model Services (`system.ai.*`):** Verify both models appear in `databricks ai-gateway list-model-services --parent schemas/system.ai --view BASIC --profile <PROFILE>` and that your user has `EXECUTE`:
   - **Embeddings model (1024-d):** `system.ai.gte-large-en` (queried via Unity Gateway `/ai-gateway/mlflow/v1/embeddings`).
   - **Chat / synthesis model:** `system.ai.meta-llama-3-3-70b-instruct` (queried via Unity Gateway `/ai-gateway/mlflow/v1/responses`).
6. **Offline baseline green:** Run `python3 -m unittest discover -s knowledge-graph/tests -v` locally before submitting workspace compute.

Run automated pre-flight checks (no compute billed):

```bash
python3 knowledge-graph/tests/run_workspace_tests.py \
  --profile genie-workbench \
  --catalog genie_workbench_dev_catalog \
  --schema knowledge_graph_test \
  --embedding-model system.ai.gte-large-en \
  --chat-model system.ai.meta-llama-3-3-70b-instruct \
  --lakebase-endpoint projects/kg-graphrag-test/branches/production/endpoints/primary \
  --preflight
```

---

## Execution Workflow (Upload -> Execute -> Validate -> Track)

1. **Upload folder to workspace:** Sync `knowledge-graph/` (`00`–`03` notebooks, Python helpers, and `sql/*.sql`) into `/Workspace/Users/<current_user>/knowledge-graph-test/` via `databricks workspace import-dir --overwrite` (`--sync`).
2. **Execute notebooks in order on Serverless compute:** Submit `00_setup_and_ingest` -> `01_extract_triplets` -> `02_load_lakebase_graph` -> `03_graphrag_retrieval` via `databricks jobs submit` (`performance_target: PERFORMANCE_OPTIMIZED`, environment `client: "4"`).
3. **Validate & capture results:** Each notebook ends with an inline Workspace Validation cell that runs assertions and emits structured metrics via `dbutils.notebook.exit(json.dumps(...))`.
4. **Track results:** `tests/run_workspace_tests.py` writes timestamped JSON records to `knowledge-graph/.test-results/run_<timestamp>.json` and updates the rolling Markdown dashboard at `knowledge-graph/.test-results/TEST_RESULTS.md` (gitignored so run URLs and emails are never committed).

---

## Phase 1 Test Plan — Foundation, UC Setup & SEC 10-K Ingestion

**Notebook under test:** `00_setup_and_ingest.py`  
**Objective:** Verify idempotent Unity Catalog setup, live SEC EDGAR 10-K download + PDF rendering into the UC Volume, and Lakebase Autoscaling OAuth connectivity.

| Test ID | Test Case | Pass Criteria |
| --- | --- | --- |
| `P1-01` | UC Schema & Volume creation | `CREATE SCHEMA IF NOT EXISTS` and `CREATE VOLUME IF NOT EXISTS` succeed; `/Volumes/<catalog>/<schema>/<volume>/sec_10k` exists. |
| `P1-02` | SEC EDGAR 10-K download & section extraction | Latest Form 10-K fetched for `NVDA`, `AMD`, and `MSFT` with valid `sec_user_agent`; Item 1 and Item 1A extracted without TOC noise. |
| `P1-03` | PDF rendering into UC Volume | `nvda_10k.pdf`, `amd_10k.pdf`, `msft_10k.pdf` exist in the UC Volume, each `> 1 KB` and starting with `%PDF-`. |
| `P1-04` | Lakebase Autoscaling connectivity | When `lakebase_endpoint` is set, `w.postgres.get_endpoint` + `generate_database_credential` connects with `sslmode="require"` and `SELECT current_database(), version()` succeeds. |
| `P1-05` | Idempotent rerun | Running `00_setup_and_ingest.py` a second time completes with no errors and leaves exactly the 3 expected PDFs. |

**Common failure triage:**
- `403 Forbidden` from SEC EDGAR: update `sec_user_agent` widget to a valid `"AppName contact@example.com"` string.
- `CATALOG_NOT_FOUND`: pass an existing catalog via `--catalog`.
- Lakebase connection timeout on first call: endpoint waking from scale-to-zero; retry once.

---

## Phase 2 Test Plan — Component 1: AI Functions Parsing, `ai_prep_search()` Chunking & Triplet Extraction

**Notebook under test:** `01_extract_triplets.py`  
**Objective:** Verify `ai_parse_document` v2.0 parsing, **`ai_prep_search()`** semantic chunking + context enrichment (per [Databricks `ai_prep_search` docs](https://docs.databricks.com/aws/en/sql/language-manual/functions/ai_prep_search)), `ai_extract` v2.1 pinned-ontology triplet extraction, cross-filing entity resolution, and Delta graph integrity.

**`ai_prep_search()` contract verified against official docs:**
- Requires **DBR 18.2+** or **Serverless environment v3+** (we use `"client": "4"`).
- Chains directly onto `ai_parse_document` VARIANT output: `ai_prep_search(parsed, MAP('schema', '["company", "document_type", "fiscal_year"]'))`.
- Flattened via `LATERAL variant_explode(prepped.result:document.contents) AS chunk` (or `explode(variant_get(prep, '$.document.contents', 'ARRAY<VARIANT>'))`), yielding:
  - `chunk_id` (`STRING`) and `chunk_position` (`INT`)
  - `chunk_to_retrieve` (`STRING`) — raw chunk text (fed to `ai_extract` and returned to the LLM in Flat RAG)
  - `chunk_to_embed` (`STRING`) — context-enriched text with Document Title, Section Header, Page Number, metadata fields, context sentence, and table summaries (**embedded** in Phase 3 for `graph.chunks`)
  - `metadata` (`VARIANT`) — typed document-level fields (`company`, `document_type`, `fiscal_year`)

| Test ID | Test Case | Pass Criteria |
| --- | --- | --- |
| `P2-01` | PDF parsing (`ai_parse_document` v2.0) | `kg_raw_parsed` contains all 3 filings; `0` rows fail `is_variant_null(parse_error)`; each document has `element_count > 0`. |
| `P2-02` | Semantic chunking (`ai_prep_search()`) | `ai_prep_search(parsed, MAP('schema', ...))` succeeds with `is_variant_null(prep:error_status)`; `kg_passages` contains `chunk_id`, `chunk_position`, `chunk_to_retrieve`, `chunk_to_embed`, and `metadata` for all 3 companies (`NVDA`, `AMD`, `MSFT`), with non-empty enriched `chunk_to_embed` text. |
| `P2-03` | Structured extraction (`ai_extract` v2.1) | `kg_raw_extractions` persists VARIANT results over `chunk_to_retrieve`; `kg_raw_mentions` extracts non-null `(subject, subject_type, predicate, object, object_type)` rows with confidence scores. |
| `P2-04` | Pinned predicate vocabulary | Every distinct `predicate` in `kg_gold_triplets` belongs to `ALLOWED_PREDICATES` or `SAME_AS` (no invented predicates). |
| `P2-05` | Portable 8-column contract & alias merges | `kg_gold_triplets` includes all 8 contract columns (`subject_id`, `subject_type`, `predicate`, `object_id`, `object_type`, `confidence`, `source_method`, `source_agent`); cross-filing aliases (e.g., TSMC / NVIDIA / AMD variants) produce auditable `SAME_AS` edges. |
| `P2-06` | Foreign-key integrity (zero orphan edges) | Anti-join of `kg_edges` (`src_id`, `dst_id`) against `kg_nodes` (`node_id`) returns `0` orphan rows. |

**Common failure triage:**
- `ai_prep_search` not found: ensure Serverless environment v3+ (`"client": "4"`) or DBR 18.2+.
- Zero rows in `kg_raw_mentions`: inspect `kg_raw_extractions` for `NOT is_variant_null(extract_error)` and verify `ai_extract` v2.1 availability in the workspace region.

---

## Phase 3 Test Plan — Component 2a: Lakebase Autoscaling Schema, Embeddings & Graph Load

**Notebook under test:** `02_load_lakebase_graph.py`  
**Cookbook alignment:** Follows [`databricks-solutions/lakebase-cookbook/agents/graphrag`](https://github.com/databricks-solutions/lakebase-cookbook/tree/main/agents/graphrag) (`sql/schema.sql` relational `graph.nodes`, `graph.edges`, `graph.node_embeddings` + `pgvector` HNSW `vector_cosine_ops` + `pg_trgm` GIN index, plus `sql/graph_functions.sql` reusable traversal helpers `graph.edges_both`, `graph.neighbors()`, `graph.shortest_path()`, `graph.follow()`), modernized from the cookbook's commented Provisioned `w.database` scaffold to live **Lakebase Autoscaling** (`w.postgres` + `psycopg` 3 upserts) and extended with `graph.chunks` (embedding `chunk_to_embed` from `ai_prep_search()` while storing `chunk_to_retrieve`) for the Flat Vector RAG baseline.

**Objective:** Verify 1024-d `system.ai.gte-large-en` embedding generation via Unity Gateway, Postgres DDL + graph function deployment (`pgvector` + `pg_trgm` + `sql/graph_functions.sql`), full row-count parity with Unity Catalog, and idempotent upserts.

| Test ID | Test Case | Pass Criteria |
| --- | --- | --- |
| `P3-01` | 1024-d embedding generation (`system.ai.gte-large-en`) | All `kg_nodes` (`embedding_text`) and `kg_passages` (`chunk_to_embed`) embed cleanly via Unity Gateway `/ai-gateway/mlflow/v1/embeddings` with exact dimension `1024` and zero NaN/Inf values. |
| `P3-02` | Schema, indexes & graph functions (`sql/schema.sql` + `sql/graph_functions.sql`) | `vector` and `pg_trgm` extensions active; `graph.nodes`, `graph.edges`, `graph.node_embeddings`, and `graph.chunks` exist with HNSW (`vector_cosine_ops`) and GIN (`gin_trgm_ops`) indexes; `graph.edges_both`, `graph.neighbors()`, `graph.shortest_path()`, and `graph.follow()` are installed cleanly. |
| `P3-03` | UC-to-Lakebase row-count parity | Lakebase row counts for `nodes`, `edges`, `node_embeddings`, and `chunks` match Unity Catalog source counts (`node_embeddings == nodes`). |
| `P3-04` | Extension & function smoke checks | `<=>` cosine self-match returns similarity `>= 0.99`; `pg_trgm` `similarity(name, 'Taiwan Semiconductor')` and `graph.neighbors()` return valid rows without error. |
| `P3-05` | Idempotent upsert check | Re-upserting existing rows leaves `COUNT(*)` in `graph.nodes` unchanged (`ON CONFLICT DO UPDATE`). |

**Common failure triage:**
- `42501 permission denied` on `CREATE EXTENSION`: notebook tolerates pre-existing extensions; if missing, run `CREATE EXTENSION` once as the Lakebase project owner.
- `403 PERMISSION_DENIED` on `system.ai.gte-large-en`: verify `EXECUTE` grant on `system.ai.gte-large-en` in Unity Catalog.

---

## Phase 4 Test Plan — Component 2b: Hybrid GraphRAG Retrieval & Flat-RAG Comparison

**Notebook under test:** `03_graphrag_retrieval.py`  
**Cookbook alignment:** Follows `lakebase-cookbook/agents/graphrag`'s core hybrid retrieval algorithm in `sql/graphrag_retrieval.sql` (`pgvector` HNSW semantic seed with cosine-distance `seed_floor` + `NaN` guard -> bidirectional `adj` -> bounded `WITH RECURSIVE` k-hop `walk` with cycle guard -> `MAX(seed_similarity * POWER(0.5, hop))` scoring), its reusable Postgres helpers (`sql/graph_functions.sql`), and its dependency-free offline Python twin (`graph_retrieve.py`). Extends the single SQL query to return `connected_edges` + `evidence` inline and adds a side-by-side Flat Vector RAG comparison over `graph.chunks`.

**Objective:** Verify deterministic Postgres graph queries (`pg_trgm`, `graph.neighbors()`, `graph.shortest_path()`, `graph.follow()`), hybrid `pgvector` + `WITH RECURSIVE` GraphRAG retrieval, empty-seed safety, Unity Gateway Responses API synthesis, and measurable advantage over Flat Vector RAG on multi-hop questions.

| Test ID | Test Case | Pass Criteria |
| --- | --- | --- |
| `P4-01` | Fuzzy entity lookup (`pg_trgm`) | Searching `"Taiwan Semiconductor"` resolves the canonical TSMC node via `similarity()` / `word_similarity()`. |
| `P4-02` | Reusable graph functions (`sql/graph_functions.sql`) | `graph.neighbors()`, `graph.shortest_path()`, and `graph.follow()` execute cleanly on Lakebase without cycles. |
| `P4-03` | Hybrid GraphRAG retrieval (`sql/graphrag_retrieval.sql`) | All 3 multi-hop questions return both `hop=0` semantic seeds AND `hop>=1` expanded neighbors plus connecting `connected_edges` with evidence snippets. |
| `P4-04` | Empty-seed fallback guard | Calling `graphrag_retrieve(..., seed_floor=0.999)` triggers automatic fallback to `seed_floor=-1.0` and returns non-empty context instead of synthesizing from nothing. |
| `P4-05` | Unity Gateway Responses API synthesis | Both Flat Vector RAG (passing `chunk_to_retrieve` to the LLM) and Lakebase GraphRAG synthesize non-empty grounded answers via `/ai-gateway/mlflow/v1/responses` (`system.ai.meta-llama-3-3-70b-instruct`). |
| `P4-06` | Qualitative & latency comparison | Latency (ms) logged for both modes; GraphRAG answers surface cross-filing entities/risks (e.g., shared foundry + Taiwan/export risk) missed or fragmented in Flat Vector RAG chunks. |

---

## Tracking Test Results

### Automated Runner & Tracker (Recommended)

Run any individual phase or the full 4-phase suite from your terminal using `tests/run_workspace_tests.py`. It syncs `knowledge-graph/` to `/Workspace/Users/<you>/knowledge-graph-test/`, executes each notebook on **Serverless compute** (`databricks jobs submit`), captures the structured JSON emitted by `dbutils.notebook.exit(...)`, and updates:

- `knowledge-graph/.test-results/run_<YYYYMMDD_HHMMSS>.json` — Full machine-readable record per run (parameters, run IDs, durations, validation metrics, errors).
- `knowledge-graph/.test-results/TEST_RESULTS.md` — Rolling human-readable test dashboard (summary table, latest phase metrics, and `P1-01`..`P4-06` checklist).

Both files live inside `.test-results/` (gitignored via `knowledge-graph/.gitignore`) so workspace URLs, run links, and user identities are never committed.

```bash
# Sync folder and run one phase at a time (1 -> 2 -> 3 -> 4) or --phase all
python3 knowledge-graph/tests/run_workspace_tests.py \
  --profile genie-workbench \
  --catalog genie_workbench_dev_catalog \
  --schema knowledge_graph_test \
  --embedding-model system.ai.gte-large-en \
  --chat-model system.ai.meta-llama-3-3-70b-instruct \
  --lakebase-endpoint projects/kg-graphrag-test/branches/production/endpoints/primary \
  --sync --phase 1
```

### Manual Workspace Run Tracker

If you run notebooks interactively in the Databricks Workspace UI, copy `TEST_RESULTS.template.md` to `.test-results/TEST_RESULTS.md` and record each notebook's final Workspace Validation cell output.

---

## Cleanup (After Testing)

- **Unity Catalog test schema (optional):** `DROP SCHEMA IF EXISTS genie_workbench_dev_catalog.knowledge_graph_test CASCADE;`
- **Lakebase test project (if created solely for testing):** `databricks postgres delete-project projects/kg-graphrag-test --profile genie-workbench`
- **Uploaded test notebooks:** `databricks workspace delete /Workspace/Users/<USER>/knowledge-graph-test --recursive --profile genie-workbench`
