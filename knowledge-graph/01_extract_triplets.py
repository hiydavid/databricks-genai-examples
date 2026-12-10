# Databricks notebook source

# MAGIC %md
# MAGIC # 01 — Component 1: Extract Knowledge Graph Triplets with Databricks AI Functions
# MAGIC
# MAGIC This notebook turns the SEC Form 10-K PDFs ingested in `00_setup_and_ingest.py` into a clean, governed Knowledge Graph in Unity Catalog Delta tables:
# MAGIC
# MAGIC 1. **Parse PDFs** using `ai_parse_document(content, MAP('version', '2.0', ...))` -> `kg_raw_parsed`.
# MAGIC 2. **Semantic chunking & context enrichment** using `ai_prep_search(parsed, MAP('schema', ...))` (requires DBR 18.2+ / Serverless env v3+) -> `kg_prepped_docs` & `kg_passages` (`chunk_to_retrieve` for extraction/LLM context, `chunk_to_embed` for vector indexing).
# MAGIC 3. **Extract entities & relations (triplets)** using task-specific `ai_extract(..., MAP('version', '2.1', 'enableCitations', 'true', 'enableConfidenceScores', 'true', ...))` with a pinned `enum` ontology -> `kg_raw_extractions` & `kg_raw_mentions`. Standard mode is the cost-conscious default for short chunks; select precision mode for unusually complex extraction.
# MAGIC 4. **Resolve entity aliases** across filings (e.g., `TSMC` / `Taiwan Semiconductor Manufacturing Company Limited`, `AMD` / `Advanced Micro Devices, Inc.`) using trigram Jaccard + containment + acronym union-find, emitting auditable `SAME_AS` edges -> `kg_gold_triplets`, `kg_nodes`, and `kg_edges`.
# MAGIC
# MAGIC **Cost & performance discipline:** Every AI Function stage runs **once** and persists to a Delta table so downstream steps never re-invoke model inference.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Unity Catalog")
dbutils.widgets.text("schema", "knowledge_graph", "Schema")
dbutils.widgets.text("volume", "raw_docs", "UC Volume for PDFs")
dbutils.widgets.text("max_passages_per_doc", "15", "Max passages per 10-K (cost guard)")
dbutils.widgets.dropdown("extraction_mode", "standard", ["standard", "precision"], "AI extraction mode")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
VOLUME = dbutils.widgets.get("volume").strip()
MAX_PASSAGES_PER_DOC = int(dbutils.widgets.get("max_passages_per_doc") or "15")
EXTRACTION_MODE = dbutils.widgets.get("extraction_mode").strip().lower() or "standard"
if EXTRACTION_MODE not in {"standard", "precision"}:
    raise ValueError("extraction_mode must be 'standard' or 'precision'")

PDF_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/sec_10k"
RAW_PARSED_TABLE = f"{CATALOG}.{SCHEMA}.kg_raw_parsed"
PREPPED_DOCS_TABLE = f"{CATALOG}.{SCHEMA}.kg_prepped_docs"
PASSAGES_TABLE = f"{CATALOG}.{SCHEMA}.kg_passages"
RAW_EXTRACTIONS_TABLE = f"{CATALOG}.{SCHEMA}.kg_raw_extractions"
RAW_MENTIONS_TABLE = f"{CATALOG}.{SCHEMA}.kg_raw_mentions"
GOLD_TRIPLETS_TABLE = f"{CATALOG}.{SCHEMA}.kg_gold_triplets"
NODES_TABLE = f"{CATALOG}.{SCHEMA}.kg_nodes"
EDGES_TABLE = f"{CATALOG}.{SCHEMA}.kg_edges"

print(f"Source PDFs:         {PDF_DIR}")
print(f"Gold Triplets Table: {GOLD_TRIPLETS_TABLE}")
print(f"Nodes / Edges:       {NODES_TABLE} / {EDGES_TABLE}")
print(f"Extraction Mode:     {EXTRACTION_MODE} (citations enabled)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parse SEC 10-K PDFs with `ai_parse_document` v2.0
# MAGIC
# MAGIC - Requires **DBR 17.3+**.
# MAGIC - Passing `'descriptionElementTypes', ''` skips figure description generation on text-only filings to reduce cost.
# MAGIC - Check `is_variant_null(parsed:error_status)` rather than SQL `IS NULL` (JSON `null` inside a `VARIANT` is not SQL `NULL`).

# COMMAND ----------

spark.sql(
    f"""
CREATE OR REPLACE TABLE {RAW_PARSED_TABLE} AS
WITH parsed_files AS (
  SELECT
    path AS doc_id,
    regexp_extract(path, r'([^/]+)\\.pdf$', 1) AS doc_name,
    ai_parse_document(
      content,
      MAP('version', '2.0', 'descriptionElementTypes', '')
    ) AS parsed
  FROM read_files('{PDF_DIR}', format => 'binaryFile', pathGlobFilter => '*.pdf')
)
SELECT
  doc_id,
  doc_name,
  upper(split(doc_name, '_')[0]) AS company,
  parsed,
  parsed:error_status AS parse_error
FROM parsed_files
"""
)

display(
    spark.sql(
        f"""
SELECT
  doc_name,
  company,
  is_variant_null(parse_error) AS parsed_ok,
  size(from_json(to_json(parsed:document.elements), 'ARRAY<STRUCT<id:INT,type:STRING,content:STRING>>')) AS element_count
FROM {RAW_PARSED_TABLE}
ORDER BY doc_name
"""
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Semantic Chunking & Context Enrichment with `ai_prep_search()`
# MAGIC
# MAGIC Chaining `ai_prep_search(parsed, MAP('schema', ...))` directly onto `ai_parse_document` output (requires **DBR 18.2+** or **Serverless environment v3+**) splits each filing into semantic chunks and emits two distinct fields per chunk:
# MAGIC - **`chunk_to_retrieve`** — raw chunk text, fed into `ai_extract` below and shown to the LLM at retrieval time.
# MAGIC - **`chunk_to_embed`** — enriched with Document Title, Section Header, Page Number, extracted document metadata (`company`, `document_type`, `fiscal_year`), a generated context sentence, and table summaries — embedded in Notebook 02 for `graph.chunks`.
# MAGIC
# MAGIC Materializing `kg_prepped_docs` once ensures `ai_prep_search()` is never re-invoked downstream.

# COMMAND ----------

from pyspark.sql import Row
from pyspark.sql import types as T

# Step 2a: Run ai_prep_search() once per parsed PDF and persist to Delta.
spark.sql(
    f"""
CREATE OR REPLACE TABLE {PREPPED_DOCS_TABLE} AS
SELECT
  doc_id,
  doc_name,
  company,
  ai_prep_search(
    parsed,
    MAP('schema', '["company", "document_type", "fiscal_year"]')
  ) AS prepped
FROM {RAW_PARSED_TABLE}
WHERE is_variant_null(parse_error)
"""
)

# Step 2b: Explode prepped:document.contents into kg_passages (capped per filing via MAX_PASSAGES_PER_DOC).
spark.sql(
    f"""
CREATE OR REPLACE TABLE {PASSAGES_TABLE} AS
WITH exploded AS (
  SELECT
    p.doc_name                                                        AS doc_id,
    p.company                                                         AS company,
    chunk.value:chunk_id::STRING                                      AS prep_chunk_id,
    chunk.value:chunk_position::INT                                   AS chunk_position,
    chunk.value:chunk_to_retrieve::STRING                             AS chunk_to_retrieve,
    chunk.value:chunk_to_embed::STRING                                AS chunk_to_embed,
    chunk.value:metadata                                              AS metadata,
    chunk.value:metadata:company::STRING                              AS extracted_company,
    chunk.value:metadata:document_type::STRING                        AS document_type,
    chunk.value:metadata:fiscal_year::STRING                          AS fiscal_year,
    ROW_NUMBER() OVER (
      PARTITION BY p.doc_name
      ORDER BY chunk.value:chunk_position::INT ASC
    )                                                                 AS rn
  FROM {PREPPED_DOCS_TABLE} p,
  LATERAL variant_explode(p.prepped:document.contents) AS chunk
  WHERE is_variant_null(p.prepped:error_status)
    AND chunk.value:chunk_to_retrieve::STRING IS NOT NULL
    AND length(trim(chunk.value:chunk_to_retrieve::STRING)) > 0
)
SELECT
  CONCAT(doc_id, ':c', CAST(chunk_position AS STRING)) AS chunk_id,
  prep_chunk_id,
  doc_id,
  company,
  chunk_position,
  chunk_position                                       AS chunk_index,
  chunk_to_retrieve,
  COALESCE(chunk_to_embed, chunk_to_retrieve)          AS chunk_to_embed,
  chunk_to_retrieve                                    AS text,
  metadata,
  extracted_company,
  document_type,
  fiscal_year
FROM exploded
WHERE rn <= {MAX_PASSAGES_PER_DOC}
"""
)

passage_cnt = spark.table(PASSAGES_TABLE).count()
print(f"Materialized {passage_cnt} ai_prep_search() passages into {PASSAGES_TABLE}")
display(
    spark.sql(
        f"""
SELECT
  company,
  COUNT(*) AS passages,
  ROUND(AVG(length(chunk_to_retrieve))) AS avg_retrieve_chars,
  ROUND(AVG(length(chunk_to_embed))) AS avg_embed_chars,
  FIRST(document_type) AS sample_doc_type,
  FIRST(fiscal_year) AS sample_fiscal_year
FROM {PASSAGES_TABLE}
GROUP BY company
ORDER BY company
"""
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Extract Typed Entity-Relation Triplets with `ai_extract` v2.1
# MAGIC
# MAGIC Why `ai_extract` v2.1 instead of raw prompting?
# MAGIC - **Task-specific AI Function** — no endpoint setup, no API keys, optimized for batch SQL/PySpark pipelines.
# MAGIC - **Pinned `enum` vocabulary** — constraining both `entity_type` and `predicate` prevents predicate explosion (`IS_LOCATED_IN`, `OPERATES_IN_REGION`, etc.) that fragments graph traversal downstream.
# MAGIC - **Built-in confidence scores** — `enableConfidenceScores => 'true'` attaches per-field `confidence_score` alongside `:value` on every extracted scalar leaf.
# MAGIC
# MAGIC > **Alternative (`ai_query`):** If you need a specific Unity Gateway hosted model service (e.g., `system.ai.claude-sonnet-4-6`), you can swap `ai_extract` for `ai_query('system.ai.<model>', prompt, responseFormat => '{"type":"json_schema",...}', failOnError => false)` and inspect `ai_response.errorMessage IS NULL`.

# COMMAND ----------

from pyspark.sql import functions as F
from graph_pipeline import AI_EXTRACT_INSTRUCTIONS, get_ai_extract_schema_json

schema_json = get_ai_extract_schema_json()
extract_options = [
    F.lit("version"),
    F.lit("2.1"),
    F.lit("enableCitations"),
    F.lit("true"),
    F.lit("enableConfidenceScores"),
    F.lit("true"),
    F.lit("instructions"),
    F.lit(AI_EXTRACT_INSTRUCTIONS),
]
if EXTRACTION_MODE == "precision":
    extract_options.extend([F.lit("mode"), F.lit("precision")])

# Use lit() to pass JSON schema and instructions safely without SQL quote-escaping issues.
# Feed raw `chunk_to_retrieve` from ai_prep_search() to ai_extract (keep `chunk_to_embed` for vector search).
extractions_df = (
    spark.table(PASSAGES_TABLE)
    .withColumn(
        "extracted",
        F.call_function(
            "ai_extract",
            F.col("chunk_to_retrieve"),
            F.lit(schema_json),
            F.create_map(*extract_options),
        ),
    )
    .selectExpr(
        "chunk_id",
        "doc_id",
        "company",
        "extracted",
        "extracted:error_message AS extract_error",
    )
)

extractions_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    RAW_EXTRACTIONS_TABLE
)

# Explode v2.1 VARIANT output: every scalar leaf carries value, confidence, and citation IDs.
spark.sql(
    f"""
CREATE OR REPLACE TABLE {RAW_MENTIONS_TABLE} AS
WITH valid_rows AS (
  SELECT
    chunk_id,
    doc_id,
    company,
    extracted:metadata:citations AS citations,
    variant_get(extracted, '$.response.triplets', 'ARRAY<VARIANT>') AS triplets
  FROM {RAW_EXTRACTIONS_TABLE}
  WHERE is_variant_null(extract_error)
)
SELECT
  chunk_id,
  doc_id,
  company,
  t:subject:value::STRING                       AS subject,
  t:subject_type:value::STRING                  AS subject_type,
  t:predicate:value::STRING                     AS predicate,
  t:object:value::STRING                        AS object,
  t:object_type:value::STRING                   AS object_type,
  t:evidence:value::STRING                      AS evidence,
  to_json(t:evidence:citation_ids)              AS citation_ids_json,
  to_json(citations)                            AS citations_json,
  COALESCE(
    t:predicate:confidence_score::DOUBLE,
    (t:subject:confidence_score::DOUBLE + t:object:confidence_score::DOUBLE) / 2.0
  )                                             AS confidence
FROM valid_rows
LATERAL VIEW explode(triplets) AS t
WHERE t:subject:value::STRING IS NOT NULL
  AND t:object:value::STRING IS NOT NULL
  AND t:predicate:value::STRING IS NOT NULL
"""
)

display(
    spark.sql(
        f"""
SELECT predicate, COUNT(*) AS mention_count, ROUND(AVG(confidence), 3) AS avg_confidence
FROM {RAW_MENTIONS_TABLE}
GROUP BY predicate
ORDER BY mention_count DESC
"""
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Entity Resolution & Materialize `kg_gold_triplets`, `kg_nodes`, `kg_edges`
# MAGIC
# MAGIC Real SEC 10-K filings refer to the same company in multiple ways across documents (`TSMC`, `Taiwan Semiconductor Manufacturing Company`, `Taiwan Semiconductor Manufacturing Company Limited`; `AMD`, `Advanced Micro Devices, Inc.`).
# MAGIC Without entity resolution, each spelling becomes a separate node and breaks multi-hop traversal right where filings should connect.
# MAGIC
# MAGIC `resolve_entities()` merges same-type surface forms via **trigram Jaccard + containment (`word_similarity`) + acronym matching + union-find**, and emits auditable `SAME_AS` edges.

# COMMAND ----------

from graph_pipeline import (
    ALLOWED_PREDICATES,
    Mention,
    assemble_nodes_and_edges,
    build_gold_triplets,
    resolve_entities,
)
import json


def cited_spans(row) -> list[dict]:
    citation_ids = {str(value) for value in json.loads(row["citation_ids_json"] or "[]")}
    citations = json.loads(row["citations_json"] or "[]")
    return [citation for citation in citations if str(citation.get("id")) in citation_ids]

raw_rows = spark.table(RAW_MENTIONS_TABLE).collect()
mentions = [
    Mention(
        subject=r["subject"],
        subject_type=r["subject_type"],
        predicate=r["predicate"],
        object=r["object"],
        object_type=r["object_type"],
        confidence=r["confidence"],
        evidence=r["evidence"] or "",
        chunk_id=r["chunk_id"],
        doc_id=r["doc_id"],
        citations=cited_spans(r),
    )
    for r in raw_rows
]

resolution = resolve_entities(mentions)
gold_triplets = build_gold_triplets(
    mentions,
    resolution,
    source_agent="ai_extract_v2.1",
    allowed_predicates=ALLOWED_PREDICATES,
    on_unknown="drop",
)
nodes, edges = assemble_nodes_and_edges(gold_triplets, resolution)

# Explicit StructTypes ensure Spark Connect (Serverless) handles nullable/all-None fields cleanly.
GOLD_TRIPLETS_SCHEMA = T.StructType(
    [
        T.StructField("subject_id", T.StringType(), False),
        T.StructField("subject_type", T.StringType(), False),
        T.StructField("predicate", T.StringType(), False),
        T.StructField("object_id", T.StringType(), False),
        T.StructField("object_type", T.StringType(), False),
        T.StructField("confidence", T.DoubleType(), True),
        T.StructField("source_method", T.StringType(), False),
        T.StructField("source_agent", T.StringType(), False),
        T.StructField("evidence", T.StringType(), True),
        T.StructField("source_chunk_id", T.StringType(), True),
        T.StructField("mention_count", T.IntegerType(), False),
        T.StructField("provenance_json", T.StringType(), False),
    ]
)

NODES_SCHEMA = T.StructType(
    [
        T.StructField("node_id", T.StringType(), False),
        T.StructField("node_type", T.StringType(), False),
        T.StructField("name", T.StringType(), False),
        T.StructField("props_json", T.StringType(), False),
        T.StructField("embedding_text", T.StringType(), False),
    ]
)

EDGES_SCHEMA = T.StructType(
    [
        T.StructField("src_id", T.StringType(), False),
        T.StructField("dst_id", T.StringType(), False),
        T.StructField("rel", T.StringType(), False),
        T.StructField("props_json", T.StringType(), False),
    ]
)

spark.createDataFrame([Row(**t) for t in gold_triplets], schema=GOLD_TRIPLETS_SCHEMA).write.format(
    "delta"
).mode("overwrite").option("overwriteSchema", "true").saveAsTable(GOLD_TRIPLETS_TABLE)

spark.createDataFrame([Row(**n) for n in nodes], schema=NODES_SCHEMA).write.format("delta").mode(
    "overwrite"
).option("overwriteSchema", "true").saveAsTable(NODES_TABLE)

spark.createDataFrame([Row(**e) for e in edges], schema=EDGES_SCHEMA).write.format("delta").mode(
    "overwrite"
).option("overwriteSchema", "true").saveAsTable(EDGES_TABLE)

print(
    f"Resolved {len(mentions)} raw mentions -> "
    f"{len(gold_triplets)} gold triplets ({len(resolution.same_as)} SAME_AS alias merges), "
    f"{len(nodes)} nodes, {len(edges)} edges"
)

# COMMAND ----------

display(
    spark.sql(
        f"""
SELECT subject_id, predicate, object_id, confidence, source_method, evidence
FROM {GOLD_TRIPLETS_TABLE}
ORDER BY source_method DESC, confidence DESC
LIMIT 25
"""
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Workspace Validation (Phase 2)
# MAGIC
# MAGIC Verifies parse completeness, pinned predicate compliance, portable 8-column `kg_gold_triplets` schema, and zero orphan edges between `kg_edges` and `kg_nodes`.

# COMMAND ----------

parse_err_cnt = spark.sql(
    f"SELECT COUNT(*) AS c FROM {RAW_PARSED_TABLE} WHERE NOT is_variant_null(parse_error)"
).first()["c"]
assert parse_err_cnt == 0, f"Found {parse_err_cnt} PDF parse failure(s) in {RAW_PARSED_TABLE}"

prep_err_cnt = spark.sql(
    f"SELECT COUNT(*) AS c FROM {PREPPED_DOCS_TABLE} WHERE NOT is_variant_null(prepped:error_status)"
).first()["c"]
assert prep_err_cnt == 0, f"Found {prep_err_cnt} ai_prep_search() failure(s) in {PREPPED_DOCS_TABLE}"

passage_cols = set(spark.table(PASSAGES_TABLE).columns)
for required_col in ("chunk_id", "chunk_position", "chunk_to_retrieve", "chunk_to_embed", "metadata"):
    assert required_col in passage_cols, f"Missing ai_prep_search() column '{required_col}' in {PASSAGES_TABLE}"

empty_embed_cnt = spark.sql(
    f"SELECT COUNT(*) AS c FROM {PASSAGES_TABLE} WHERE chunk_to_embed IS NULL OR length(trim(chunk_to_embed)) = 0"
).first()["c"]
assert empty_embed_cnt == 0, f"Found {empty_embed_cnt} passages with empty chunk_to_embed"

companies_parsed = spark.sql(f"SELECT COUNT(DISTINCT company) AS c FROM {PASSAGES_TABLE}").first()["c"]
assert companies_parsed >= 3, f"Expected passages for >=3 companies, found {companies_parsed}"

extract_err_cnt = spark.sql(
    f"SELECT COUNT(*) AS c FROM {RAW_EXTRACTIONS_TABLE} WHERE NOT is_variant_null(extract_error)"
).first()["c"]
print(f"Extraction row errors: {extract_err_cnt}")

gold_cols = set(spark.table(GOLD_TRIPLETS_TABLE).columns)
required_8_cols = {
    "subject_id",
    "subject_type",
    "predicate",
    "object_id",
    "object_type",
    "confidence",
    "source_method",
    "source_agent",
}
assert required_8_cols.issubset(gold_cols), f"Missing portable triplet columns: {required_8_cols - gold_cols}"

bad_predicates = [
    r["predicate"]
    for r in spark.sql(f"SELECT DISTINCT predicate FROM {GOLD_TRIPLETS_TABLE}").collect()
    if r["predicate"] not in (ALLOWED_PREDICATES | {"SAME_AS"})
]
assert not bad_predicates, f"Unexpected predicates outside pinned vocabulary: {bad_predicates}"

orphan_edges = spark.sql(
    f"""
SELECT COUNT(*) AS c
FROM {EDGES_TABLE} e
LEFT JOIN {NODES_TABLE} s ON e.src_id = s.node_id
LEFT JOIN {NODES_TABLE} d ON e.dst_id = d.node_id
WHERE s.node_id IS NULL OR d.node_id IS NULL
"""
).first()["c"]
assert orphan_edges == 0, f"Found {orphan_edges} orphan edge(s) violating nodes FK!"

same_as_cnt = spark.sql(
    f"SELECT COUNT(*) AS c FROM {GOLD_TRIPLETS_TABLE} WHERE predicate = 'SAME_AS'"
).first()["c"]
node_cnt = spark.table(NODES_TABLE).count()
edge_cnt = spark.table(EDGES_TABLE).count()
assert node_cnt > 0 and edge_cnt > 0, "Expected non-empty graph nodes and edges"

print(
    f"[PASS] Phase 2 validation succeeded: "
    f"nodes={node_cnt}, edges={edge_cnt}, SAME_AS_merges={same_as_cnt}, orphan_edges=0"
)

import json

dbutils.notebook.exit(
    json.dumps(
        {
            "phase": 2,
            "status": "PASS",
            "companies": int(companies_parsed),
            "passages": int(spark.table(PASSAGES_TABLE).count()),
            "nodes": int(node_cnt),
            "edges": int(edge_cnt),
            "same_as": int(same_as_cnt),
            "orphan_edges": 0,
            "extract_errors": int(extract_err_cnt),
        }
    )
)
