# Databricks notebook source

# MAGIC %md
# MAGIC # 01 — Component 1: Extract Knowledge Graph Triplets with Databricks AI Functions
# MAGIC
# MAGIC This notebook turns the SEC Form 10-K PDFs ingested in `00_setup_and_ingest.py` into a clean, governed Knowledge Graph in Unity Catalog Delta tables:
# MAGIC
# MAGIC 1. **Parse PDFs** using `ai_parse_document(content, MAP('version', '2.0', ...))` -> `kg_raw_parsed`.
# MAGIC 2. **Chunk parsed elements** from `document.elements[]` into sentence-aware overlapping passages -> `kg_passages`.
# MAGIC 3. **Extract entities & relations (triplets)** using task-specific `ai_extract(..., MAP('version', '2.1', 'mode', 'precision', 'enableConfidenceScores', 'true', ...))` with a pinned `enum` ontology -> `kg_raw_extractions` & `kg_raw_mentions`.
# MAGIC 4. **Resolve entity aliases** across filings (e.g., `TSMC` / `Taiwan Semiconductor Manufacturing Company Limited`, `AMD` / `Advanced Micro Devices, Inc.`) using trigram Jaccard + containment + acronym union-find, emitting auditable `SAME_AS` edges -> `kg_gold_triplets`, `kg_nodes`, and `kg_edges`.
# MAGIC
# MAGIC **Cost & performance discipline:** Every AI Function stage runs **once** and persists to a Delta table so downstream steps never re-invoke model inference.

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Unity Catalog")
dbutils.widgets.text("schema", "knowledge_graph", "Schema")
dbutils.widgets.text("volume", "raw_docs", "UC Volume for PDFs")
dbutils.widgets.text("max_passages_per_doc", "15", "Max passages per 10-K (cost guard)")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
VOLUME = dbutils.widgets.get("volume").strip()
MAX_PASSAGES_PER_DOC = int(dbutils.widgets.get("max_passages_per_doc") or "15")

PDF_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}/sec_10k"
RAW_PARSED_TABLE = f"{CATALOG}.{SCHEMA}.kg_raw_parsed"
PASSAGES_TABLE = f"{CATALOG}.{SCHEMA}.kg_passages"
RAW_EXTRACTIONS_TABLE = f"{CATALOG}.{SCHEMA}.kg_raw_extractions"
RAW_MENTIONS_TABLE = f"{CATALOG}.{SCHEMA}.kg_raw_mentions"
GOLD_TRIPLETS_TABLE = f"{CATALOG}.{SCHEMA}.kg_gold_triplets"
NODES_TABLE = f"{CATALOG}.{SCHEMA}.kg_nodes"
EDGES_TABLE = f"{CATALOG}.{SCHEMA}.kg_edges"

print(f"Source PDFs:         {PDF_DIR}")
print(f"Gold Triplets Table: {GOLD_TRIPLETS_TABLE}")
print(f"Nodes / Edges:       {NODES_TABLE} / {EDGES_TABLE}")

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
# MAGIC ## 2. Chunk `document.elements[]` into Overlapping Passages
# MAGIC
# MAGIC `ai_parse_document` v2.0 stores extracted text in `document.elements[]` (there is no `document.text` field).
# MAGIC Here we concatenate text elements per filing and apply sentence-aware chunking from `graph_pipeline.py`.
# MAGIC
# MAGIC > **Tip (DBR 18.2+):** On DBR 18.2+ / serverless env v3+, you can alternatively replace manual chunking with built-in `ai_prep_search(parsed)` and explode `variant_get(prep, '$.document.contents', 'ARRAY<VARIANT>')`.

# COMMAND ----------

from pyspark.sql import Row
from pyspark.sql import types as T
from graph_pipeline import chunk_document

parsed_rows = spark.sql(
    f"""
SELECT
  doc_name AS doc_id,
  company,
  concat_ws(
    concat(chr(10), chr(10)),
    transform(
      filter(
        from_json(
          to_json(parsed:document.elements),
          'ARRAY<STRUCT<id:INT,type:STRING,content:STRING>>'
        ),
        e -> e.type IN ('text', 'title', 'section_header', 'table') AND e.content IS NOT NULL
      ),
      e -> e.content
    )
  ) AS full_text
FROM {RAW_PARSED_TABLE}
WHERE is_variant_null(parse_error)
"""
).collect()

passage_rows = []
for r in parsed_rows:
    doc_passages = chunk_document(
        doc_id=r["doc_id"],
        text=r["full_text"] or "",
        company=r["company"],
        size=1400,
        overlap=180,
    )[:MAX_PASSAGES_PER_DOC]
    for p in doc_passages:
        passage_rows.append(
            Row(
                chunk_id=p.chunk_id,
                doc_id=p.doc_id,
                company=p.company,
                chunk_index=p.chunk_index,
                text=p.text,
            )
        )

PASSAGES_SCHEMA = T.StructType(
    [
        T.StructField("chunk_id", T.StringType(), False),
        T.StructField("doc_id", T.StringType(), False),
        T.StructField("company", T.StringType(), False),
        T.StructField("chunk_index", T.IntegerType(), False),
        T.StructField("text", T.StringType(), False),
    ]
)

passages_df = spark.createDataFrame(passage_rows, schema=PASSAGES_SCHEMA)
passages_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(
    PASSAGES_TABLE
)

print(f"Materialized {len(passage_rows)} passages into {PASSAGES_TABLE}")
display(spark.sql(f"SELECT company, COUNT(*) AS passages, ROUND(AVG(length(text))) AS avg_chars FROM {PASSAGES_TABLE} GROUP BY company ORDER BY company"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Extract Typed Entity-Relation Triplets with `ai_extract` v2.1
# MAGIC
# MAGIC Why `ai_extract` v2.1 instead of raw prompting?
# MAGIC - **Task-specific AI Function** — no endpoint setup, no API keys, optimized for batch SQL/PySpark pipelines.
# MAGIC - **Pinned `enum` vocabulary** — constraining both `entity_type` and `predicate` prevents predicate explosion (`IS_LOCATED_IN`, `OPERATES_IN_REGION`, etc.) that fragments graph traversal downstream.
# MAGIC - **Built-in confidence scores** — `enableConfidenceScores => 'true'` attaches per-field `confidence_score` alongside `:value` on every extracted scalar leaf.
# MAGIC
# MAGIC > **Alternative (`ai_query`):** If you need a specific Unity Gateway hosted model service (e.g., `system.ai.meta-llama-3-3-70b-instruct`), you can swap `ai_extract` for `ai_query('system.ai.<model>', prompt, responseFormat => '{"type":"json_schema",...}', failOnError => false)` and inspect `ai_response.errorMessage IS NULL`.

# COMMAND ----------

from pyspark.sql import functions as F
from graph_pipeline import AI_EXTRACT_INSTRUCTIONS, get_ai_extract_schema_json

schema_json = get_ai_extract_schema_json()

# Use lit() to pass JSON schema and instructions safely without SQL quote-escaping issues.
extractions_df = (
    spark.table(PASSAGES_TABLE)
    .withColumn(
        "extracted",
        F.call_function(
            "ai_extract",
            F.col("text"),
            F.lit(schema_json),
            F.create_map(
                F.lit("version"),
                F.lit("2.1"),
                F.lit("mode"),
                F.lit("precision"),
                F.lit("enableConfidenceScores"),
                F.lit("true"),
                F.lit("instructions"),
                F.lit(AI_EXTRACT_INSTRUCTIONS),
            ),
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

# Explode v2.1 VARIANT output: every scalar leaf carries {value, confidence_score}.
spark.sql(
    f"""
CREATE OR REPLACE TABLE {RAW_MENTIONS_TABLE} AS
WITH valid_rows AS (
  SELECT
    chunk_id,
    doc_id,
    company,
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
