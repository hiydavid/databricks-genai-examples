# Verification Results and Resolution Status

## 1. Unsupported `tags` on one-time runs — Resolved

`jobs/runs/submit` supports the serverless environment and performance target used here, but not job-level custom `tags`. The runner now omits `tags`, tests assert their absence, and the environment uses `environment_version: "4"` instead of deprecated `client`. `usage_policy_id` is not presented as a custom tagging mechanism; use a saved Job/DAB when job tags are required.

## 2. Stale DBR version — Resolved

`ai_parse_document` v2.0 requires DBR 17.3+, but this workflow also uses `ai_prep_search`, which requires DBR 18.2+ or Serverless environment v3+. The README quickstart now states the workflow-level DBR 18.2+ requirement.

## 3. Extraction mode and citations — Resolved

`mode => 'precision'` is valid, but is intended for more demanding extraction than these short chunks normally require. Standard mode is now the default, precision is an explicit widget option, and `enableCitations` preserves STRING-input `{id, start, stop}` spans with every evidence record. Unverified DBU estimates are intentionally omitted.

## 4. Configurable vector dimensions — Resolved

Both vector columns are templated from `embedding_dim`, which is validated within pgvector HNSW's `1–2000` dimension range. Existing Lakebase vector columns are inspected before billed embedding inference. A mismatch fails clearly unless `reset_graph_tables=true`, which recreates the dimension-dependent tables.

## 5. Cross-filing edge provenance — Resolved

Logical edges retain `PRIMARY KEY (src_id, dst_id, rel)`, while deterministic JSONB props preserve deduplicated evidence, source chunks, citations, mention count, and maximum confidence from all filings. The cookbook uses the same key shape but does not document duplicate-path prevention as its rationale. Lakebase now synchronizes to the authoritative Unity Catalog snapshot, and both SQL and offline retrieval surface aggregated provenance while retaining scalar `evidence` compatibility.
