# Databricks notebook source

# MAGIC %md
# MAGIC # 02 — Component 2a: Load Knowledge Graph & Embeddings into Lakebase Autoscaling
# MAGIC
# MAGIC This notebook takes the resolved Unity Catalog Delta tables (`kg_nodes`, `kg_edges`, `kg_passages`) produced in Notebook 01 and loads them into **Lakebase Autoscaling Postgres** (`graph.*`):
# MAGIC
# MAGIC 1. Reads the authoritative Unity Catalog graph snapshot and validates the configured embedding dimension (`1024` for the default `system.ai.gte-large-en`).
# MAGIC 2. Authenticates to Lakebase Autoscaling using `w.postgres.get_endpoint` + `w.postgres.generate_database_credential` (short-lived OAuth token, `sslmode="require"`).
# MAGIC 3. Applies `sql/schema.sql` (`pgvector`, `pg_trgm`, `graph.nodes`, `graph.edges`, `graph.node_embeddings`, `graph.chunks`, and HNSW / GIN indexes) and `sql/graph_functions.sql` (`graph.edges_both`, `graph.neighbors()`, `graph.shortest_path()`, `graph.follow()`).
# MAGIC 4. Synchronizes all graph and chunk rows (storing `chunk_to_retrieve` for LLM context while indexing `chunk_to_embed` vectors) so reruns replace stale data rather than accumulating it.
# MAGIC
# MAGIC > **Why direct `psycopg` synchronization?** Lakebase Synced Tables map Unity Catalog `ARRAY` columns to Postgres `JSONB` rather than a dimensioned `VECTOR` and are read-only in Postgres. Direct synchronization gives native `pgvector` HNSW indexes, foreign-key integrity, and exact snapshot parity.

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]>=3.2.0" "databricks-sdk>=0.81.0" "openai>=1.60.0"

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("catalog", "main", "Unity Catalog")
dbutils.widgets.text("schema", "knowledge_graph", "Schema")
dbutils.widgets.text("lakebase_endpoint", "", "Lakebase Endpoint Path (projects/.../endpoints/...)")
dbutils.widgets.text("lakebase_database", "databricks_postgres", "Lakebase Postgres DB")
dbutils.widgets.text("embedding_model", "system.ai.gte-large-en", "Embeddings Model")
dbutils.widgets.text("embedding_dim", "1024", "Embedding Vector Dimension")
dbutils.widgets.dropdown("reset_graph_tables", "false", ["false", "true"], "Truncate existing graph tables first?")

CATALOG = dbutils.widgets.get("catalog").strip()
SCHEMA = dbutils.widgets.get("schema").strip()
LAKEBASE_ENDPOINT = dbutils.widgets.get("lakebase_endpoint").strip()
LAKEBASE_DATABASE = dbutils.widgets.get("lakebase_database").strip() or "databricks_postgres"
EMBEDDING_MODEL = dbutils.widgets.get("embedding_model").strip()
EMBEDDING_DIM = int(dbutils.widgets.get("embedding_dim") or "1024")
RESET_GRAPH_TABLES = dbutils.widgets.get("reset_graph_tables").strip().lower() == "true"

if not 1 <= EMBEDDING_DIM <= 2000:
    raise ValueError("embedding_dim must be between 1 and 2000 for pgvector VECTOR + HNSW")

if not LAKEBASE_ENDPOINT:
    raise ValueError(
        "Set the `lakebase_endpoint` widget to your Lakebase Autoscaling endpoint path, e.g. "
        "'projects/kg-graphrag/branches/production/endpoints/primary'."
    )

NODES_TABLE = f"{CATALOG}.{SCHEMA}.kg_nodes"
EDGES_TABLE = f"{CATALOG}.{SCHEMA}.kg_edges"
PASSAGES_TABLE = f"{CATALOG}.{SCHEMA}.kg_passages"

print(f"Source UC Tables:  {NODES_TABLE}, {EDGES_TABLE}, {PASSAGES_TABLE}")
print(f"Lakebase Endpoint: {LAKEBASE_ENDPOINT} (db={LAKEBASE_DATABASE})")
print(f"Embedding Model:   {EMBEDDING_MODEL} (dim={EMBEDDING_DIM})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Read the Authoritative Graph Snapshot from Unity Catalog

# COMMAND ----------

from databricks.sdk import WorkspaceClient
from openai import OpenAI
from graph_pipeline import format_pgvector

w = WorkspaceClient()


def embed_texts(texts: list[str], model: str, batch_size: int = 32) -> list[list[float]]:
    """Generate embeddings via Unity Gateway (3-part `system.ai.*`) or Model Serving endpoint."""
    if not texts:
        return []

    vectors: list[list[float]] = []
    use_unity_gateway = len(model.split(".")) == 3

    if use_unity_gateway:
        host = w.config.host.rstrip("/")
        headers = w.config.authenticate()
        auth_val = next((v for k, v in headers.items() if k.lower() == "authorization"), "")
        token = auth_val.removeprefix("Bearer ").strip()
        assert token, "Could not resolve Databricks bearer token for Unity Gateway embeddings call"
        client = OpenAI(api_key=token, base_url=f"{host}/ai-gateway/mlflow/v1")
        for i in range(0, len(texts), batch_size):
            batch = texts[i : i + batch_size]
            resp = client.embeddings.create(model=model, input=batch)
            vectors.extend([item.embedding for item in resp.data])
    else:
        for i in range(0, len(texts), batch_size):
            batch = texts[i : i + batch_size]
            resp = w.serving_endpoints.query(name=model, input=batch)
            vectors.extend([item.embedding for item in resp.data])

    return vectors


node_rows = spark.table(NODES_TABLE).collect()
edge_rows = spark.table(EDGES_TABLE).collect()
chunk_rows = spark.table(PASSAGES_TABLE).collect()

print(f"Loaded from UC: {len(node_rows)} nodes, {len(edge_rows)} edges, {len(chunk_rows)} chunks")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Connect to Lakebase Autoscaling & Apply Dimensioned Schema DDL
# MAGIC
# MAGIC Schema compatibility is checked before billed embedding inference begins.

# COMMAND ----------

from pathlib import Path
import re
import psycopg


def connect_lakebase(endpoint_name: str, dbname: str) -> psycopg.Connection:
    """Open an OAuth-authenticated psycopg 3 connection to Lakebase Autoscaling."""
    endpoint = w.postgres.get_endpoint(name=endpoint_name)
    host = endpoint.status.hosts.host
    token = w.postgres.generate_database_credential(endpoint=endpoint.name).token
    username = w.current_user.me().user_name
    return psycopg.connect(
        host=host,
        dbname=dbname,
        user=username,
        password=token,
        sslmode="require",
    )


def split_sql_statements(raw_sql: str) -> list[str]:
    """Split a Postgres SQL script on semicolons while respecting $$ dollar-quoted bodies."""
    statements: list[str] = []
    buf: list[str] = []
    in_dollar_quote = False
    i = 0
    n = len(raw_sql)
    while i < n:
        if raw_sql[i : i + 2] == "$$":
            in_dollar_quote = not in_dollar_quote
            buf.append("$$")
            i += 2
            continue
        ch = raw_sql[i]
        if ch == ";" and not in_dollar_quote:
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def apply_sql_file(
    conn: psycopg.Connection,
    sql_path: Path,
    replacements: dict[str, str] | None = None,
) -> None:
    """Apply a Postgres SQL file statement-by-statement, tolerating pre-existing extensions (42501)."""
    raw_sql = sql_path.read_text(encoding="utf-8")
    for token, value in (replacements or {}).items():
        raw_sql = raw_sql.replace(token, value)
    if "__EMBEDDING_DIM__" in raw_sql:
        raise ValueError(f"Unresolved __EMBEDDING_DIM__ placeholder in {sql_path}")
    statements = split_sql_statements(raw_sql)
    with conn.cursor() as cur:
        for stmt in statements:
            lines = [ln for ln in stmt.splitlines() if not ln.lstrip().startswith("--")]
            if not "\n".join(lines).strip():
                continue
            try:
                cur.execute(stmt)
                conn.commit()
            except psycopg.errors.InsufficientPrivilege:
                conn.rollback()
                if "CREATE EXTENSION" in stmt.upper():
                    print(f"[info] Skipping extension statement (already installed by owner): {stmt.splitlines()[0]}")
                else:
                    raise


def existing_vector_dimensions(conn: psycopg.Connection) -> dict[str, int]:
    """Return declared dimensions for existing graph vector columns."""
    rows = conn.execute(
        """
        SELECT c.relname, format_type(a.atttypid, a.atttypmod)
        FROM pg_attribute a
        JOIN pg_class c ON c.oid = a.attrelid
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = 'graph'
          AND ((c.relname = 'node_embeddings' AND a.attname = 'embedding')
            OR (c.relname = 'chunks' AND a.attname = 'embedding'))
          AND a.attnum > 0
          AND NOT a.attisdropped
        """
    ).fetchall()
    dimensions: dict[str, int] = {}
    for table_name, type_name in rows:
        match = re.fullmatch(r"vector\((\d+)\)", type_name)
        if match:
            dimensions[table_name] = int(match.group(1))
    return dimensions


schema_path = Path("sql/schema.sql")
functions_path = Path("sql/graph_functions.sql")
assert schema_path.is_file(), f"Cannot find {schema_path.resolve()} — run from the knowledge-graph/ folder"
assert functions_path.is_file(), f"Cannot find {functions_path.resolve()} — run from the knowledge-graph/ folder"

with connect_lakebase(LAKEBASE_ENDPOINT, LAKEBASE_DATABASE) as conn:
    dimensions = existing_vector_dimensions(conn)
    mismatches = {table: dim for table, dim in dimensions.items() if dim != EMBEDDING_DIM}
    if mismatches and not RESET_GRAPH_TABLES:
        raise ValueError(
            f"Existing Lakebase vector dimensions {mismatches} do not match embedding_dim={EMBEDDING_DIM}. "
            "Rerun with reset_graph_tables=true to recreate dimension-dependent tables."
        )
    if mismatches:
        conn.execute("DROP TABLE IF EXISTS graph.node_embeddings, graph.chunks")
        conn.commit()
    apply_sql_file(conn, schema_path, {"__EMBEDDING_DIM__": str(EMBEDDING_DIM)})
    apply_sql_file(conn, functions_path)
    print(f"Applied {schema_path} and {functions_path} successfully on {LAKEBASE_DATABASE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Compute Embeddings

# COMMAND ----------

node_vectors = embed_texts([r["embedding_text"] for r in node_rows], EMBEDDING_MODEL)
# Per Databricks ai_prep_search() docs: embed context-enriched `chunk_to_embed`, retrieve raw `chunk_to_retrieve`.
chunk_embed_texts = [
    (r["chunk_to_embed"] if "chunk_to_embed" in r.asDict() and r["chunk_to_embed"] else r["text"])
    for r in chunk_rows
]
chunk_vectors = embed_texts(chunk_embed_texts, EMBEDDING_MODEL)

node_pgvectors = [format_pgvector(v, expected_dim=EMBEDDING_DIM) for v in node_vectors]
chunk_pgvectors = [format_pgvector(v, expected_dim=EMBEDDING_DIM) for v in chunk_vectors]

print(f"Computed {len(node_pgvectors)} node embeddings and {len(chunk_pgvectors)} chunk embeddings")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Synchronize Nodes, Edges, Node Embeddings, and Chunks

# COMMAND ----------

def sync_graph_to_lakebase(
    conn: psycopg.Connection,
    nodes_data: list,
    node_vecs: list[str],
    edges_data: list,
    chunks_data: list,
    chunk_vecs: list[str],
    reset_first: bool = False,
) -> None:
    """Synchronize Lakebase to the current Unity Catalog graph snapshot in one transaction."""
    if not nodes_data or not chunks_data:
        raise ValueError("Refusing to synchronize an empty nodes or chunks snapshot")
    with conn.cursor() as cur:
        if reset_first:
            cur.execute("TRUNCATE graph.edges, graph.node_embeddings, graph.nodes, graph.chunks")

        cur.executemany(
            """
            INSERT INTO graph.nodes (node_id, node_type, name, props)
            VALUES (%s, %s, %s, %s::jsonb)
            ON CONFLICT (node_id) DO UPDATE
            SET node_type = EXCLUDED.node_type,
                name      = EXCLUDED.name,
                props     = EXCLUDED.props
            """,
            [(r["node_id"], r["node_type"], r["name"], r["props_json"]) for r in nodes_data],
        )

        cur.executemany(
            """
            INSERT INTO graph.edges (src_id, dst_id, rel, props)
            VALUES (%s, %s, %s, %s::jsonb)
            ON CONFLICT (src_id, dst_id, rel) DO UPDATE
            SET props = EXCLUDED.props
            """,
            [(r["src_id"], r["dst_id"], r["rel"], r["props_json"]) for r in edges_data],
        )

        cur.executemany(
            """
            INSERT INTO graph.node_embeddings (node_id, embedding)
            VALUES (%s, %s::vector)
            ON CONFLICT (node_id) DO UPDATE
            SET embedding = EXCLUDED.embedding
            """,
            [(r["node_id"], vec) for r, vec in zip(nodes_data, node_vecs)],
        )

        cur.executemany(
            """
            INSERT INTO graph.chunks (chunk_id, doc_id, company, chunk_index, text, embedding)
            VALUES (%s, %s, %s, %s, %s, %s::vector)
            ON CONFLICT (chunk_id) DO UPDATE
            SET doc_id      = EXCLUDED.doc_id,
                company     = EXCLUDED.company,
                chunk_index = EXCLUDED.chunk_index,
                text        = EXCLUDED.text,
                embedding   = EXCLUDED.embedding
            """,
            [
                (
                    r["chunk_id"],
                    r["doc_id"],
                    r["company"],
                    int(r["chunk_index"]),
                    r["chunk_to_retrieve"] if "chunk_to_retrieve" in r.asDict() and r["chunk_to_retrieve"] else r["text"],
                    vec,
                )
                for r, vec in zip(chunks_data, chunk_vecs)
            ],
        )

        cur.execute("CREATE TEMP TABLE current_nodes (node_id TEXT PRIMARY KEY) ON COMMIT DROP")
        cur.execute(
            "CREATE TEMP TABLE current_edges (src_id TEXT, dst_id TEXT, rel TEXT, "
            "PRIMARY KEY (src_id, dst_id, rel)) ON COMMIT DROP"
        )
        cur.execute("CREATE TEMP TABLE current_chunks (chunk_id TEXT PRIMARY KEY) ON COMMIT DROP")
        cur.executemany(
            "INSERT INTO current_nodes (node_id) VALUES (%s)",
            [(r["node_id"],) for r in nodes_data],
        )
        cur.executemany(
            "INSERT INTO current_edges (src_id, dst_id, rel) VALUES (%s, %s, %s)",
            [(r["src_id"], r["dst_id"], r["rel"]) for r in edges_data],
        )
        cur.executemany(
            "INSERT INTO current_chunks (chunk_id) VALUES (%s)",
            [(r["chunk_id"],) for r in chunks_data],
        )

        cur.execute(
            "DELETE FROM graph.edges e WHERE NOT EXISTS (SELECT 1 FROM current_edges c "
            "WHERE c.src_id = e.src_id AND c.dst_id = e.dst_id AND c.rel = e.rel)"
        )
        cur.execute(
            "DELETE FROM graph.node_embeddings e WHERE NOT EXISTS "
            "(SELECT 1 FROM current_nodes c WHERE c.node_id = e.node_id)"
        )
        cur.execute(
            "DELETE FROM graph.nodes n WHERE NOT EXISTS "
            "(SELECT 1 FROM current_nodes c WHERE c.node_id = n.node_id)"
        )
        cur.execute(
            "DELETE FROM graph.chunks ch WHERE NOT EXISTS "
            "(SELECT 1 FROM current_chunks c WHERE c.chunk_id = ch.chunk_id)"
        )

        cur.execute("ANALYZE graph.nodes")
        cur.execute("ANALYZE graph.edges")
        cur.execute("ANALYZE graph.node_embeddings")
        cur.execute("ANALYZE graph.chunks")
    conn.commit()


with connect_lakebase(LAKEBASE_ENDPOINT, LAKEBASE_DATABASE) as conn:
    sync_graph_to_lakebase(
        conn,
        nodes_data=node_rows,
        node_vecs=node_pgvectors,
        edges_data=edge_rows,
        chunks_data=chunk_rows,
        chunk_vecs=chunk_pgvectors,
        reset_first=RESET_GRAPH_TABLES,
    )
    print("Upserted nodes, edges, node_embeddings, and chunks into Lakebase Postgres.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Workspace Validation (Phase 3)
# MAGIC
# MAGIC Confirms Postgres row counts exactly match Unity Catalog, `pgvector` (`<=>`) and `pg_trgm` (`similarity()`) execute cleanly, and re-running synchronization is idempotent.

# COMMAND ----------

with connect_lakebase(LAKEBASE_ENDPOINT, LAKEBASE_DATABASE) as conn:
    counts = {}
    for tbl in ("nodes", "edges", "node_embeddings", "chunks"):
        counts[tbl] = conn.execute(f"SELECT COUNT(*) FROM graph.{tbl}").fetchone()[0]

    assert counts["nodes"] == len(node_rows), f"nodes count mismatch: {counts['nodes']} != {len(node_rows)}"
    assert counts["edges"] == len(edge_rows), f"edges count mismatch: {counts['edges']} != {len(edge_rows)}"
    assert counts["node_embeddings"] == counts["nodes"], (
        f"Every node must have an embedding: nodes={counts['nodes']}, embeddings={counts['node_embeddings']}"
    )
    assert counts["chunks"] == len(chunk_rows), f"chunks count mismatch: {counts['chunks']} != {len(chunk_rows)}"

    # Smoke-test pgvector cosine distance (<=>)
    sample_vec = node_pgvectors[0]
    nearest = conn.execute(
        """
        SELECT node_id, ROUND((1 - (embedding <=> %s::vector))::numeric, 4) AS sim
        FROM graph.node_embeddings
        ORDER BY embedding <=> %s::vector
        LIMIT 3
        """,
        (sample_vec, sample_vec),
    ).fetchall()
    assert len(nearest) > 0 and float(nearest[0][1]) >= 0.99, f"Unexpected pgvector self-match: {nearest}"

    # Smoke-test pg_trgm similarity()
    trgm_hits = conn.execute(
        """
        SELECT node_id, name, ROUND(similarity(name, 'Taiwan Semiconductor')::numeric, 3) AS sim
        FROM graph.nodes
        ORDER BY sim DESC
        LIMIT 3
        """
    ).fetchall()
    assert len(trgm_hits) > 0, "pg_trgm similarity query returned no rows"

    # Smoke-test reusable graph helper functions installed by sql/graph_functions.sql
    sample_node_id = node_rows[0]["node_id"]
    neighbor_hits = conn.execute(
        "SELECT node_id, hop, via_rel FROM graph.neighbors(%s, 1) LIMIT 5",
        (sample_node_id,),
    ).fetchall()
    assert neighbor_hits is not None, "graph.neighbors() failed"

    # Idempotency check: re-synchronizing the same full snapshot keeps counts unchanged.
    sync_graph_to_lakebase(
        conn,
        nodes_data=node_rows,
        node_vecs=node_pgvectors,
        edges_data=edge_rows,
        chunks_data=chunk_rows,
        chunk_vecs=chunk_pgvectors,
        reset_first=False,
    )
    after_cnt = conn.execute("SELECT COUNT(*) FROM graph.nodes").fetchone()[0]
    assert after_cnt == counts["nodes"], f"Upsert was not idempotent: {counts['nodes']} -> {after_cnt}"

print(f"[PASS] Phase 3 validation succeeded: counts={counts}")
print(f"       pgvector top-3 self-check: {nearest}")
print(f"       pg_trgm top-3 ('Taiwan Semiconductor'): {trgm_hits}")

import json

dbutils.notebook.exit(
    json.dumps(
        {
            "phase": 3,
            "status": "PASS",
            "nodes": int(counts["nodes"]),
            "edges": int(counts["edges"]),
            "node_embeddings": int(counts["node_embeddings"]),
            "chunks": int(counts["chunks"]),
            "pgvector_self_sim": float(nearest[0][1]),
        }
    )
)
