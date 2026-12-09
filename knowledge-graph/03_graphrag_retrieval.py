# Databricks notebook source

# MAGIC %md
# MAGIC # 03 — Component 2b: Hybrid GraphRAG Retrieval on Lakebase & Flat-RAG Comparison
# MAGIC
# MAGIC This notebook queries the Knowledge Graph stored in **Lakebase Autoscaling Postgres** (`graph.*`) and demonstrates why relationship-aware GraphRAG outperforms flat chunk retrieval on multi-hop enterprise questions:
# MAGIC
# MAGIC 1. **Fuzzy Entity Lookup & Shortest Path** — Uses `pg_trgm` trigram similarity and `WITH RECURSIVE` shortest-path SQL directly on Lakebase.
# MAGIC 2. **Hybrid GraphRAG Retrieval** — Runs `sql/graphrag_retrieval.sql` (`pgvector` HNSW semantic seeding with `seed_floor` guard -> bounded 2-hop recursive-CTE expansion -> hop-decayed scoring + subgraph evidence).
# MAGIC 3. **Side-by-Side Comparison: Flat Vector RAG vs. Lakebase GraphRAG** — Evaluates both approaches across 3 multi-hop SEC 10-K questions and synthesizes grounded answers via Databricks **Unity Gateway** (`/ai-gateway/mlflow/v1/responses`).

# COMMAND ----------

# MAGIC %pip install -q "psycopg[binary]>=3.2.0" "databricks-sdk>=0.81.0" "openai>=1.60.0"

# COMMAND ----------

# MAGIC %restart_python

# COMMAND ----------

dbutils.widgets.text("lakebase_endpoint", "", "Lakebase Endpoint Path (projects/.../endpoints/...)")
dbutils.widgets.text("lakebase_database", "databricks_postgres", "Lakebase Postgres DB")
dbutils.widgets.text("embedding_model", "system.ai.gte-large-en", "Embeddings Model (1024d)")
dbutils.widgets.text("chat_model", "system.ai.claude-sonnet-4-6", "Unity Gateway Chat Model")
dbutils.widgets.text("seed_k", "4", "Semantic Seed Nodes (seed_k)")
dbutils.widgets.text("max_hops", "2", "Graph Expansion Hops (max_hops)")
dbutils.widgets.text("seed_floor", "-1.0", "Min Cosine Similarity Floor (-1.0 = keep all)")

LAKEBASE_ENDPOINT = dbutils.widgets.get("lakebase_endpoint").strip()
LAKEBASE_DATABASE = dbutils.widgets.get("lakebase_database").strip() or "databricks_postgres"
EMBEDDING_MODEL = dbutils.widgets.get("embedding_model").strip()
CHAT_MODEL = dbutils.widgets.get("chat_model").strip()
SEED_K = int(dbutils.widgets.get("seed_k") or "4")
MAX_HOPS = int(dbutils.widgets.get("max_hops") or "2")
SEED_FLOOR = float(dbutils.widgets.get("seed_floor") or "-1.0")

if not LAKEBASE_ENDPOINT:
    raise ValueError(
        "Set the `lakebase_endpoint` widget to your Lakebase Autoscaling endpoint path, e.g. "
        "'projects/kg-graphrag/branches/production/endpoints/primary'."
    )

print(f"Lakebase Endpoint: {LAKEBASE_ENDPOINT} (db={LAKEBASE_DATABASE})")
print(f"Embedding Model:   {EMBEDDING_MODEL}")
print(f"Chat Model:        {CHAT_MODEL}")
print(f"GraphRAG Params:   seed_k={SEED_K}, max_hops={MAX_HOPS}, seed_floor={SEED_FLOOR}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Lakebase Connection, Embedding, Retrieval & Unity Gateway Synthesis Helpers

# COMMAND ----------

import time
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from databricks.sdk import WorkspaceClient
from openai import BadRequestError, OpenAI

from graph_pipeline import format_pgvector
from graph_retrieve import format_graph_context

w = WorkspaceClient()
WORKSPACE_URL = w.config.host.rstrip("/")
GRAPHRAG_SQL = Path("sql/graphrag_retrieval.sql").read_text(encoding="utf-8")


def _get_databricks_token() -> str:
    headers = w.config.authenticate()
    auth_val = next((v for k, v in headers.items() if k.lower() == "authorization"), "")
    token = auth_val.removeprefix("Bearer ").strip()
    assert token, "Could not resolve Databricks bearer token from WorkspaceClient"
    return token


def connect_lakebase(endpoint_name: str, dbname: str) -> psycopg.Connection:
    """Connect to Lakebase Autoscaling using a fresh OAuth credential and SSL."""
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
        row_factory=dict_row,
    )


def embed_query(text: str) -> str:
    """Embed a single user question and serialize it as a pgvector literal."""
    if len(EMBEDDING_MODEL.split(".")) == 3:
        client = OpenAI(api_key=_get_databricks_token(), base_url=f"{WORKSPACE_URL}/ai-gateway/mlflow/v1")
        vec = client.embeddings.create(model=EMBEDDING_MODEL, input=[text]).data[0].embedding
    else:
        vec = w.serving_endpoints.query(name=EMBEDDING_MODEL, input=[text]).data[0].embedding
    return format_pgvector(vec, expected_dim=len(vec))


def graphrag_retrieve(
    conn: psycopg.Connection,
    query_vec: str,
    seed_k: int = SEED_K,
    max_hops: int = MAX_HOPS,
    seed_floor: float = SEED_FLOOR,
) -> tuple[list[dict], float, bool]:
    """Run sql/graphrag_retrieval.sql on Lakebase with safe empty-seed fallback."""
    t0 = time.perf_counter()
    params = {
        "query_embedding": query_vec,
        "seed_k": seed_k,
        "max_hops": max_hops,
        "seed_floor": seed_floor,
    }
    rows = conn.execute(GRAPHRAG_SQL, params).fetchall()
    used_fallback = False
    if not rows and seed_floor > -1.0:
        # Empty-seed guard: retry without floor rather than synthesizing from empty context.
        params["seed_floor"] = -1.0
        rows = conn.execute(GRAPHRAG_SQL, params).fetchall()
        used_fallback = True
    latency_ms = (time.perf_counter() - t0) * 1000.0
    return rows, latency_ms, used_fallback


def flat_vector_retrieve(
    conn: psycopg.Connection,
    query_vec: str,
    top_k: int = 5,
) -> tuple[list[dict], float]:
    """Plain pgvector HNSW top-k chunk retrieval over graph.chunks (baseline Flat RAG)."""
    t0 = time.perf_counter()
    rows = conn.execute(
        """
        SELECT
            chunk_id,
            company,
            text,
            ROUND((1 - (embedding <=> %(query_embedding)s::vector))::numeric, 4) AS similarity
        FROM graph.chunks
        ORDER BY embedding <=> %(query_embedding)s::vector
        LIMIT %(top_k)s::int
        """,
        {"query_embedding": query_vec, "top_k": top_k},
    ).fetchall()
    latency_ms = (time.perf_counter() - t0) * 1000.0
    return rows, latency_ms


synthesis_apis_used: set[str] = set()


def synthesize_answer(question: str, context: str, mode: str) -> str:
    """Synthesize a grounded answer via Unity Gateway Responses API (with Chat Completions fallback)."""
    client = OpenAI(
        api_key=_get_databricks_token(),
        base_url=f"{WORKSPACE_URL}/ai-gateway/mlflow/v1",
    )
    prompt = (
        f"You are an enterprise financial research analyst answering questions strictly from the "
        f"provided {mode} context extracted from SEC Form 10-K filings. Cite specific entities "
        f"and relationships from the context; do not invent facts not present below.\n\n"
        f"Context:\n{context}\n\n"
        f"Question: {question}"
    )
    try:
        response = client.responses.create(
            model=CHAT_MODEL,
            input=[{"role": "user", "content": prompt}],
            max_output_tokens=450,
        )
        synthesis_apis_used.add("responses")
        return (response.output_text or "").strip()
    except BadRequestError as exc:
        if 'unknown field "input"' not in str(exc):
            raise
        # Some legacy models only expose Chat Completions.
        completion = client.chat.completions.create(
            model=CHAT_MODEL,
            messages=[{"role": "user", "content": prompt}],
            max_tokens=450,
        )
        synthesis_apis_used.add("chat.completions")
        return (completion.choices[0].message.content or "").strip()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Deterministic Graph Queries on Lakebase (`pg_trgm` + `sql/graph_functions.sql`)
# MAGIC
# MAGIC Before running semantic GraphRAG, inspect how `pg_trgm` and the reusable Postgres functions from `sql/graph_functions.sql` (`graph.neighbors()`, `graph.shortest_path()`, `graph.follow()`) answer deterministic entity-linking and path-finding questions in one line of SQL.

# COMMAND ----------

deterministic_checks = {"fuzzy_hits": 0, "neighbor_hits": 0, "shortest_path_checked": False}

with connect_lakebase(LAKEBASE_ENDPOINT, LAKEBASE_DATABASE) as conn:
    # 1) Fuzzy entity lookup via pg_trgm (word_similarity handles partial names & legal suffixes)
    fuzzy_matches = conn.execute(
        """
        SELECT
            node_id,
            node_type,
            name,
            ROUND(GREATEST(similarity(name, %(term)s), word_similarity(%(term)s, name))::numeric, 3) AS match_score
        FROM graph.nodes
        WHERE name %% %(term)s OR %(term)s <%% name
        ORDER BY match_score DESC, node_id
        LIMIT 5
        """,
        {"term": "Taiwan Semiconductor"},
    ).fetchall()
    deterministic_checks["fuzzy_hits"] = len(fuzzy_matches)
    print("Fuzzy pg_trgm lookup for 'Taiwan Semiconductor':")
    for m in fuzzy_matches:
        print(f"  {m['node_id']} ({m['node_type']}): {m['name']} [score={m['match_score']}]")

    # 2) Bounded k-hop neighborhood via graph.neighbors(node_id, max_hops)
    if fuzzy_matches:
        anchor = fuzzy_matches[0]
        nbrs = conn.execute(
            "SELECT node_id, node_type, name, hop, via_rel FROM graph.neighbors(%(nid)s, 2) LIMIT 10",
            {"nid": anchor["node_id"]},
        ).fetchall()
        deterministic_checks["neighbor_hits"] = len(nbrs)
        print(f"\ngraph.neighbors('{anchor['node_id']}', 2) -> {len(nbrs)} connected nodes:")
        for n in nbrs:
            print(f"  hop={n['hop']} via={n['via_rel']}: {n['name']} ({n['node_type']})")

    # 3) Shortest path between two Company nodes via graph.shortest_path(src, dst, max_hops)
    company_nodes = conn.execute(
        """
        SELECT node_id, name
        FROM graph.nodes
        WHERE node_type = 'Company'
          AND (lower(name) LIKE %(p1)s OR lower(name) LIKE %(p2)s OR lower(name) = 'amd')
        ORDER BY length(name) DESC
        LIMIT 2
        """,
        {"p1": "%nvidia%", "p2": "%advanced micro%"},
    ).fetchall()

    if len(company_nodes) == 2:
        src_node, dst_node = company_nodes[0], company_nodes[1]
        paths = conn.execute(
            "SELECT hop, path_nodes, path_rels FROM graph.shortest_path(%(src_id)s, %(dst_id)s, 4)",
            {"src_id": src_node["node_id"], "dst_id": dst_node["node_id"]},
        ).fetchall()
        deterministic_checks["shortest_path_checked"] = True
        print(f"\ngraph.shortest_path('{src_node['node_id']}', '{dst_node['node_id']}', 4):")
        for p in paths:
            print(f"  hop={p['hop']} nodes={p['path_nodes']} via={p['path_rels']}")

        # 4) Typed multi-step traversal via graph.follow(start_id, rels[])
        followed = conn.execute(
            "SELECT node_id, node_type, name, path FROM graph.follow(%(src_id)s, ARRAY['MANUFACTURED_BY', 'EXPOSED_TO_RISK'])",
            {"src_id": src_node["node_id"]},
        ).fetchall()
        print(f"\ngraph.follow('{src_node['node_id']}', ['MANUFACTURED_BY', 'EXPOSED_TO_RISK']) -> {len(followed)} risk(s):")
        for f in followed[:5]:
            print(f"  {f['name']} ({f['node_type']}) via {f['path']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Side-by-Side Comparison: Flat Vector RAG vs. Lakebase GraphRAG
# MAGIC
# MAGIC Classic flat vector RAG retrieves top-k isolated text chunks by embedding similarity.
# MAGIC **Lakebase GraphRAG** seeds with `pgvector` HNSW and then walks edges across filings (`WITH RECURSIVE`), pulling in connected suppliers, partners, competitors, and shared risk factors that rarely appear together in a single chunk.

# COMMAND ----------

MULTI_HOP_QUESTIONS = [
    "Which manufacturing partners and geopolitical risks are shared between NVIDIA and AMD?",
    "How does Microsoft's cloud infrastructure connect to semiconductor suppliers and supply-chain risks?",
    "What products, competitors, and acquisitions connect the AI data-center ecosystem across these filings?",
]

benchmark_results = []

with connect_lakebase(LAKEBASE_ENDPOINT, LAKEBASE_DATABASE) as conn:
    for idx, question in enumerate(MULTI_HOP_QUESTIONS, start=1):
        print("=" * 90)
        print(f"QUESTION {idx}: {question}")
        print("=" * 90)

        q_vec = embed_query(question)

        # --- Baseline: Flat Vector RAG over graph.chunks ---
        flat_rows, flat_ms = flat_vector_retrieve(conn, q_vec, top_k=5)
        flat_context = "\n\n".join(
            f"[{r['company']} | {r['chunk_id']} | sim={r['similarity']}]\n{r['text']}"
            for r in flat_rows
        )
        flat_answer = synthesize_answer(question, flat_context, mode="Flat Vector RAG")

        # --- Hybrid Lakebase GraphRAG over graph.nodes + graph.edges ---
        graph_rows, graph_ms, used_fallback = graphrag_retrieve(conn, q_vec)
        graph_context = format_graph_context(graph_rows)
        graph_answer = synthesize_answer(question, graph_context, mode="Lakebase GraphRAG")

        hop0 = [r for r in graph_rows if r["nearest_hop"] == 0]
        expanded = [r for r in graph_rows if r["nearest_hop"] >= 1]
        edge_count = sum(len(r["connected_edges"]) for r in graph_rows)

        print(f"\n[Flat Vector RAG] {len(flat_rows)} chunks in {flat_ms:.1f} ms")
        print(flat_answer)

        print(
            f"\n[Lakebase GraphRAG] {len(graph_rows)} nodes "
            f"(hop0={len(hop0)}, expanded={len(expanded)}, edge_refs={edge_count}) "
            f"in {graph_ms:.1f} ms (fallback={used_fallback})"
        )
        print("  Top seeds:   ", [f"{r['name']} ({r['score']})" for r in hop0[:4]])
        print("  Expanded:    ", [f"{r['name']} [hop={r['nearest_hop']}, {r['score']}]" for r in expanded[:6]])
        print(graph_answer)
        print()

        benchmark_results.append(
            {
                "question": question,
                "flat_chunks": len(flat_rows),
                "flat_ms": round(flat_ms, 1),
                "flat_answer": flat_answer,
                "graph_nodes": len(graph_rows),
                "hop0_count": len(hop0),
                "expanded_count": len(expanded),
                "edge_refs": edge_count,
                "graph_ms": round(graph_ms, 1),
                "graph_answer": graph_answer,
            }
        )

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Workspace Validation (Phase 4)
# MAGIC
# MAGIC Asserts all 3 multi-hop questions returned hop-0 seeds + hop>=1 expanded neighbors with connecting edges, validates empty-seed fallback when `seed_floor=0.999`, and confirms non-empty answers for both Flat Vector RAG and Lakebase GraphRAG.

# COMMAND ----------

assert len(benchmark_results) == len(MULTI_HOP_QUESTIONS), "Not all multi-hop questions executed"

for res in benchmark_results:
    assert res["hop0_count"] > 0, f"Expected hop-0 seeds for: {res['question']}"
    assert res["expanded_count"] > 0, f"Expected hop>=1 graph expansion for: {res['question']}"
    assert res["edge_refs"] > 0, f"Expected connecting edges for: {res['question']}"
    assert res["flat_answer"], f"Empty Flat RAG answer for: {res['question']}"
    assert res["graph_answer"], f"Empty GraphRAG answer for: {res['question']}"

# Verify empty-seed fallback safely recovers when seed_floor exceeds every node's similarity.
with connect_lakebase(LAKEBASE_ENDPOINT, LAKEBASE_DATABASE) as conn:
    q_vec = embed_query(MULTI_HOP_QUESTIONS[0])
    fb_rows, fb_ms, fb_triggered = graphrag_retrieve(conn, q_vec, seed_floor=0.999)
    assert fb_triggered, "Expected empty-seed fallback to trigger at seed_floor=0.999"
    assert len(fb_rows) > 0, "Expected fallback retrieval at seed_floor=-1.0 to return rows"

print("[PASS] Phase 4 validation succeeded across all 3 multi-hop questions + empty-seed fallback!")
for r in benchmark_results:
    print(
        f"  - {r['question'][:60]}... | "
        f"Flat={r['flat_ms']}ms ({r['flat_chunks']} chunks) vs "
        f"GraphRAG={r['graph_ms']}ms ({r['graph_nodes']} nodes, hop>=1={r['expanded_count']})"
    )

import json

avg_flat_ms = round(sum(r["flat_ms"] for r in benchmark_results) / len(benchmark_results), 1)
avg_graph_ms = round(sum(r["graph_ms"] for r in benchmark_results) / len(benchmark_results), 1)
dbutils.notebook.exit(
    json.dumps(
        {
            "phase": 4,
            "status": "PASS",
            "questions": len(benchmark_results),
            "avg_flat_ms": avg_flat_ms,
            "avg_graph_ms": avg_graph_ms,
            "empty_seed_fallback_ok": bool(fb_triggered),
            "fuzzy_hits": deterministic_checks["fuzzy_hits"],
            "neighbor_hits": deterministic_checks["neighbor_hits"],
            "chat_model": CHAT_MODEL,
            "synthesis_api": ",".join(sorted(synthesis_apis_used)),
        }
    )
)
