# Workspace Test Plan — Knowledge Graph & GraphRAG on Databricks

This document defines the end-to-end **Databricks workspace test plan** for all four phases of `knowledge-graph/`, plus the workflow for executing tests and tracking results across runs.

## Pre-Flight Checklist

Before running Phase 1 on a Databricks workspace (e.g., `--profile <PROFILE>`), verify:

1. **CLI & Authentication:** `databricks current-user me --profile <PROFILE>` succeeds (Databricks CLI `>= v1.0.0`).
2. **Unity Catalog target:** Choose an existing catalog where you have `CREATE SCHEMA`, `CREATE VOLUME`, and `CREATE TABLE` privileges (note: some workspaces do not have a `main` catalog — verify with `databricks catalogs list --profile <PROFILE>`).
3. **Lakebase Autoscaling target:** Choose whether to:
   - **Create a dedicated test branch** on an existing Lakebase Autoscaling project (`databricks postgres create-branch projects/<PROJECT_ID> kg-test --json '{"spec":{"source_branch":"projects/<PROJECT_ID>/branches/production","ttl":"172800s"}}'`), **or**
   - **Create a fresh project** (`databricks postgres create-project kg-graphrag-test --json '{"spec":{"display_name":"KG GraphRAG Test"}}'`).
   - Record the endpoint resource path: `projects/<PROJECT_ID>/branches/<BRANCH_ID>/endpoints/<ENDPOINT_ID>`.
4. **Models:**
   - Embeddings (1024d): verify `databricks-gte-large-en` (serving endpoint) or `system.ai.gte-large-en` (Unity Gateway model service).
   - Chat / synthesis: verify a `system.ai.*` model service exists via `databricks ai-gateway list-model-services --parent schemas/system.ai --view BASIC --profile <PROFILE>` (default: `system.ai.meta-llama-3-3-70b-instruct`).
5. **Offline baseline green:** Run `python3 -m unittest discover -s knowledge-graph/tests -v` locally first (all offline unit/contract tests must pass before touching workspace compute).

You can automate steps 1–4 with:

```bash
python3 knowledge-graph/tests/run_workspace_tests.py \
  --profile <PROFILE> \
  --catalog <CATALOG> \
  --schema <SCHEMA> \
  --lakebase-endpoint <ENDPOINT_PATH> \
  --preflight
```

---

## Phase 1 Test Plan — Foundation, UC Setup & SEC 10-K Ingestion

**Notebook under test:** `00_setup_and_ingest.py`  
**Objective:** Verify idempotent Unity Catalog setup, live SEC EDGAR 10-K download + PDF generation, and Lakebase Autoscaling OAuth connectivity.

| Test ID | Test Case | Pass Criteria |
| --- | --- | --- |
| `P1-01` | UC Schema & Volume creation | `CREATE SCHEMA IF NOT EXISTS` and `CREATE VOLUME IF NOT EXISTS` succeed; `/Volumes/<catalog>/<schema>/<volume>/sec_10k` exists. |
| `P1-02` | SEC EDGAR 10-K download & section extraction | Latest Form 10-K fetched for `NVDA`, `AMD`, and `MSFT` with valid `sec_user_agent`; Item 1 and Item 1A extracted without TOC noise. |
| `P1-03` | PDF rendering into UC Volume | `nvda_10k.pdf`, `amd_10k.pdf`, `msft_10k.pdf` exist in the UC Volume, each `> 1 KB` and starting with `%PDF-`. |
| `P1-04` | Lakebase Autoscaling connectivity | When `lakebase_endpoint` is set, `w.postgres.get_endpoint` + `generate_database_credential` connects with `sslmode="require"` and `SELECT current_database(), version()` succeeds. |
| `P1-05` | Idempotent rerun | Running `00_setup_and_ingest.py` a second time completes with no errors and leaves exactly the 3 expected PDFs. |

**Common failure triage:**
- `403 Forbidden` from SEC EDGAR: update `sec_user_agent` widget to a valid `"AppName contact@example.com"` string (SEC blocks default/generic user agents).
- `CATALOG_NOT_FOUND`: pass an existing catalog via `--catalog`.
- Lakebase connection timeout on first call: endpoint waking from scale-to-zero; retry once.

---

## Phase 2 Test Plan — Component 1: AI Functions Triplet Extraction & Entity Resolution

**Notebook under test:** `01_extract_triplets.py`  
**Objective:** Verify `ai_parse_document` v2.0 parsing, `document.elements[]` chunking, `ai_extract` v2.1 pinned-ontology extraction, cross-filing entity resolution, and Delta graph integrity.

| Test ID | Test Case | Pass Criteria |
| --- | --- | --- |
| `P2-01` | PDF parsing (`ai_parse_document` v2.0) | `kg_raw_parsed` contains all 3 filings; `0` rows fail `is_variant_null(parse_error)`; each document has `element_count > 0`. |
| `P2-02` | Passage chunking (`kg_passages`) | `kg_passages` has rows for all 3 companies (`NVDA`, `AMD`, `MSFT`), bounded by `max_passages_per_doc`, with zero empty texts. |
| `P2-03` | Structured extraction (`ai_extract` v2.1) | `kg_raw_extractions` persists VARIANT results; `kg_raw_mentions` extracts non-null `(subject, subject_type, predicate, object, object_type)` rows with confidence scores. |
| `P2-04` | Pinned predicate vocabulary | Every distinct `predicate` in `kg_gold_triplets` belongs to `ALLOWED_PREDICATES` or `SAME_AS` (no invented predicates). |
| `P2-05` | Portable 8-column contract & alias merges | `kg_gold_triplets` includes all 8 contract columns (`subject_id`, `subject_type`, `predicate`, `object_id`, `object_type`, `confidence`, `source_method`, `source_agent`); cross-filing aliases (e.g., TSMC / NVIDIA / AMD variants) produce auditable `SAME_AS` edges. |
| `P2-06` | Foreign-key integrity (zero orphan edges) | Anti-join of `kg_edges` (`src_id`, `dst_id`) against `kg_nodes` (`node_id`) returns `0` orphan rows. |

**Common failure triage:**
- `ai_parse_document` not found: ensure Serverless environment v4 or DBR 17.3+.
- Zero rows in `kg_raw_mentions`: inspect `kg_raw_extractions` for `NOT is_variant_null(extract_error)` and verify `ai_extract` v2.1 preview/region support.

---

## Phase 3 Test Plan — Component 2a: Lakebase Autoscaling Schema, Embeddings & Graph Load

**Notebook under test:** `02_load_lakebase_graph.py`  
**Objective:** Verify 1024-d embedding generation, Postgres DDL deployment (`pgvector` + `pg_trgm`), full row-count parity with Unity Catalog, and idempotent upserts.

| Test ID | Test Case | Pass Criteria |
| --- | --- | --- |
| `P3-01` | 1024-d embedding generation | All `kg_nodes` (`embedding_text`) and `kg_passages` (`text`) embed cleanly with exact dimension `1024` and zero NaN/Inf values. |
| `P3-02` | Schema & index deployment (`sql/schema.sql`) | `vector` and `pg_trgm` extensions active; `graph.nodes`, `graph.edges`, `graph.node_embeddings`, and `graph.chunks` exist with HNSW (`vector_cosine_ops`) and GIN (`gin_trgm_ops`) indexes. |
| `P3-03` | UC-to-Lakebase row-count parity | Lakebase row counts for `nodes`, `edges`, `node_embeddings`, and `chunks` match Unity Catalog source counts (`node_embeddings == nodes`). |
| `P3-04` | Extension query smoke checks | `<=>` cosine self-match returns similarity `>= 0.99`; `pg_trgm` `similarity(name, 'Taiwan Semiconductor')` returns ranked rows without error. |
| `P3-05` | Idempotent upsert check | Re-upserting existing rows leaves `COUNT(*)` in `graph.nodes` unchanged (`ON CONFLICT DO UPDATE`). |

**Common failure triage:**
- `42501 permission denied` on `CREATE EXTENSION`: notebook tolerates pre-existing extensions; if extension is genuinely missing, run `CREATE EXTENSION` once as the Lakebase project owner.
- `403 PERMISSION_DENIED` on embeddings endpoint: switch `embedding_model` between `system.ai.gte-large-en` and `databricks-gte-large-en` depending on workspace grants.

---

## Phase 4 Test Plan — Component 2b: Hybrid GraphRAG Retrieval & Flat-RAG Comparison

**Notebook under test:** `03_graphrag_retrieval.py`  
**Objective:** Verify deterministic Postgres graph queries (`pg_trgm`, shortest path), hybrid `pgvector` + `WITH RECURSIVE` GraphRAG retrieval, empty-seed safety, Unity Gateway Responses API synthesis, and measurable advantage over Flat Vector RAG on multi-hop questions.

| Test ID | Test Case | Pass Criteria |
| --- | --- | --- |
| `P4-01` | Fuzzy entity lookup (`pg_trgm`) | Searching `"Taiwan Semiconductor"` resolves the canonical TSMC node via `similarity()` / `word_similarity()`. |
| `P4-02` | Shortest-path recursive CTE | Recursive path query between two company nodes (e.g., NVIDIA and AMD) completes cleanly within 3 hops without cycles. |
| `P4-03` | Hybrid GraphRAG retrieval (`sql/graphrag_retrieval.sql`) | All 3 multi-hop questions return both `hop=0` semantic seeds AND `hop>=1` expanded neighbors plus connecting `connected_edges` with evidence snippets. |
| `P4-04` | Empty-seed fallback guard | Calling `graphrag_retrieve(..., seed_floor=0.999)` triggers automatic fallback to `seed_floor=-1.0` and returns non-empty context instead of synthesizing from nothing. |
| `P4-05` | Unity Gateway Responses API synthesis | Both Flat Vector RAG and Lakebase GraphRAG synthesize non-empty grounded answers via `/ai-gateway/mlflow/v1/responses` (`CHAT_MODEL`). |
| `P4-06` | Qualitative & latency comparison | Latency (ms) logged for both modes; GraphRAG answers surface cross-filing entities/risks (e.g., shared foundry + Taiwan/export risk) missed or fragmented in Flat Vector RAG chunks. |

---

## Tracking Test Results

### Option A — Automated Runner & Tracker (Recommended)

Run any individual phase or the full 4-phase suite from your terminal using `tests/run_workspace_tests.py`. It syncs `knowledge-graph/` to `/Workspace/Users/<you>/knowledge-graph-test/`, executes each notebook on **Serverless compute** (`databricks jobs submit`), captures the structured JSON emitted by `dbutils.notebook.exit(...)`, and automatically updates:

- `knowledge-graph/.test-results/run_<YYYYMMDD_HHMMSS>.json` — Full machine-readable record per run (parameters, run IDs, durations, validation metrics, errors).
- `knowledge-graph/.test-results/TEST_RESULTS.md` — Rolling human-readable test dashboard (summary table, latest phase metrics, and `P1-01`..`P4-06` checklist).

Both files live inside `.test-results/` (gitignored via `knowledge-graph/.gitignore`) so workspace URLs, run links, and user identities are never accidentally committed.

```bash
# 1. Pre-flight check only (no compute billed)
python3 knowledge-graph/tests/run_workspace_tests.py \
  --profile <PROFILE> \
  --catalog <CATALOG> \
  --schema kg_test \
  --lakebase-endpoint projects/<PROJECT_ID>/branches/<BRANCH_ID>/endpoints/<ENDPOINT_ID> \
  --preflight

# 2. Sync folder and run one phase at a time (e.g., Phase 1 -> 2 -> 3 -> 4)
python3 knowledge-graph/tests/run_workspace_tests.py \
  --profile <PROFILE> \
  --catalog <CATALOG> \
  --schema kg_test \
  --lakebase-endpoint projects/<PROJECT_ID>/branches/<BRANCH_ID>/endpoints/<ENDPOINT_ID> \
  --sync --phase 1

# 3. Or run all 4 phases sequentially in one go
python3 knowledge-graph/tests/run_workspace_tests.py \
  --profile <PROFILE> \
  --catalog <CATALOG> \
  --schema kg_test \
  --lakebase-endpoint projects/<PROJECT_ID>/branches/<BRANCH_ID>/endpoints/<ENDPOINT_ID> \
  --sync --phase all
```

### Option B — Manual Workspace Run Tracker

If you prefer running the notebooks interactively in the Databricks Workspace UI, copy `TEST_RESULTS.template.md` to `.test-results/TEST_RESULTS.md` and record the printed `[PASS]` outputs from each notebook's final Workspace Validation cell.

---

## Cleanup (After Testing)

- **Unity Catalog test schema (optional):** `DROP SCHEMA IF EXISTS <CATALOG>.<SCHEMA> CASCADE;`
- **Lakebase test branch (if you created a dedicated test branch):** `databricks postgres delete-branch projects/<PROJECT_ID>/branches/<TEST_BRANCH_ID> --profile <PROFILE>` (never delete `production` on a shared project).
- **Uploaded test notebooks:** `databricks workspace delete /Workspace/Users/<USER>/knowledge-graph-test --recursive --profile <PROFILE>`
