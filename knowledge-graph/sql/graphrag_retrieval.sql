-- Hybrid GraphRAG retrieval on Databricks Lakebase (Autoscaling Postgres + pgvector)
-- ---------------------------------------------------------------------------
-- Algorithm:
--   1) Semantic seed: top seed_k nodes by pgvector HNSW cosine similarity,
--      filtered by seed_floor (expressed on cosine distance to reject NaN).
--   2) Graph expansion: bounded WITH RECURSIVE k-hop walk over bidirectional
--      adjacency with a per-path cycle guard.
--   3) Hop-decayed scoring: MAX(seed_similarity * POWER(0.5, hop)) per node.
--   4) Context assembly: return top 25 nodes plus connecting subgraph edges
--      and extracted evidence snippets in one Postgres round-trip.
--
-- Driver contract: execute with psycopg 3 passing a dict containing the four
-- named binds: query_embedding, seed_k, max_hops, seed_floor.
-- psycopg scans comments too, so never put stray percent characters here.
-- ---------------------------------------------------------------------------

WITH RECURSIVE
seed AS (
    SELECT
        e.node_id,
        1 - (e.embedding <=> %(query_embedding)s::vector) AS similarity
    FROM graph.node_embeddings e
    -- Distance form (sim >= floor iff dist <= 1 - floor) also excludes NaN
    -- cosine distance produced by degenerate zero-norm embeddings.
    WHERE (e.embedding <=> %(query_embedding)s::vector) <= (1 - %(seed_floor)s::float8)
      AND %(seed_floor)s::float8 <> 'NaN'::float8
    ORDER BY e.embedding <=> %(query_embedding)s::vector
    LIMIT %(seed_k)s::int
),

-- Undirected adjacency so symmetric predicates (COMPETES_WITH, PARTNERS_WITH)
-- and reverse questions ("which companies depend on TSMC?") walk cleanly.
adj AS (
    SELECT src_id AS from_id, dst_id AS next_id, rel FROM graph.edges
    UNION ALL
    SELECT dst_id AS from_id, src_id AS next_id, rel FROM graph.edges
),

walk AS (
    -- Hop 0: semantic seed nodes
    SELECT
        s.node_id       AS node_id,
        0               AS hop,
        s.similarity    AS seed_similarity,
        s.node_id       AS seed_id,
        ARRAY[s.node_id] AS visited,
        NULL::TEXT      AS via_rel
    FROM seed s

    UNION ALL

    -- Hop 1..max_hops: expand along edges with per-path cycle guard
    SELECT
        adj.next_id                 AS node_id,
        w.hop + 1                   AS hop,
        w.seed_similarity           AS seed_similarity,
        w.seed_id                   AS seed_id,
        w.visited || adj.next_id    AS visited,
        adj.rel                     AS via_rel
    FROM walk w
    JOIN adj ON adj.from_id = w.node_id
    WHERE w.hop < %(max_hops)s::int
      AND NOT (adj.next_id = ANY(w.visited))
),

scored AS (
    SELECT
        node_id,
        MAX(seed_similarity * POWER(0.5, hop)) AS graph_score,
        MIN(hop)                               AS nearest_hop,
        ARRAY_AGG(DISTINCT via_rel) FILTER (WHERE via_rel IS NOT NULL) AS rels
    FROM walk
    GROUP BY node_id
),

top_nodes AS (
    SELECT
        n.node_id,
        n.node_type,
        n.name,
        n.props,
        s.nearest_hop,
        s.rels,
        s.graph_score
    FROM scored s
    JOIN graph.nodes n ON n.node_id = s.node_id
    ORDER BY s.graph_score DESC, n.node_id
    LIMIT 25
),

subgraph_edges AS (
    SELECT
        e.src_id,
        sn.name                AS src_name,
        e.rel,
        e.dst_id,
        dn.name                AS dst_name,
        e.props ->> 'evidence' AS evidence,
        COALESCE(e.props -> 'evidences', '[]'::jsonb) AS evidences,
        COALESCE(e.props -> 'provenance', '[]'::jsonb) AS provenance,
        COALESCE((e.props ->> 'mention_count')::int, 1) AS mention_count,
        COALESCE((e.props ->> 'max_confidence')::float8, (e.props ->> 'confidence')::float8) AS max_confidence
    FROM graph.edges e
    JOIN top_nodes sn ON sn.node_id = e.src_id
    JOIN top_nodes dn ON dn.node_id = e.dst_id
)

SELECT
    t.node_id,
    t.node_type,
    t.name,
    t.props,
    t.nearest_hop,
    COALESCE(t.rels, ARRAY[]::TEXT[]) AS rels,
    ROUND(t.graph_score::numeric, 4)  AS score,
    COALESCE(
        (
            SELECT jsonb_agg(
                jsonb_build_object(
                    'src_id',   se.src_id,
                    'src_name', se.src_name,
                    'rel',      se.rel,
                    'dst_id',   se.dst_id,
                    'dst_name', se.dst_name,
                    'evidence', se.evidence,
                    'evidences', se.evidences,
                    'provenance', se.provenance,
                    'mention_count', se.mention_count,
                    'max_confidence', se.max_confidence
                )
                ORDER BY se.rel, se.src_id, se.dst_id
            )
            FROM subgraph_edges se
            WHERE se.src_id = t.node_id OR se.dst_id = t.node_id
        ),
        '[]'::jsonb
    ) AS connected_edges
FROM top_nodes t
ORDER BY t.graph_score DESC, t.node_id;
