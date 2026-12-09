-- Reusable Postgres graph traversal helpers for Databricks Lakebase
-- ---------------------------------------------------------------------------
-- Modeled after databricks-solutions/lakebase-cookbook/agents/graphrag:
--   - graph.edges_both         : undirected view over graph.edges
--   - graph.neighbors(...)     : bounded k-hop BFS neighborhood lookup
--   - graph.shortest_path(...) : bounded shortest path between two node_ids
--   - graph.follow(...)        : typed multi-step path along ordered predicates
--
-- Apply after sql/schema.sql. All statements are idempotent (CREATE OR REPLACE).
-- ---------------------------------------------------------------------------

CREATE OR REPLACE VIEW graph.edges_both AS
SELECT src_id, dst_id, rel, 'out'::TEXT AS direction, props
FROM graph.edges
UNION ALL
SELECT dst_id AS src_id, src_id AS dst_id, rel, 'in'::TEXT AS direction, props
FROM graph.edges;

-- Bounded k-hop neighborhood around a starting node (undirected, cycle-guarded).
-- Optional p_rel restricts traversal to a single predicate label (NULL = all).
CREATE OR REPLACE FUNCTION graph.neighbors(
    p_node_id  TEXT,
    p_max_hops INT  DEFAULT 2,
    p_rel      TEXT DEFAULT NULL
)
RETURNS TABLE (
    node_id   TEXT,
    node_type TEXT,
    name      TEXT,
    hop       INT,
    via_rel   TEXT,
    path      TEXT[]
)
LANGUAGE sql
STABLE
AS $$
    WITH RECURSIVE walk AS (
        SELECT
            e.dst_id                    AS node_id,
            1                           AS hop,
            e.rel                       AS via_rel,
            ARRAY[p_node_id, e.dst_id]  AS path
        FROM graph.edges_both e
        WHERE e.src_id = p_node_id
          AND (p_rel IS NULL OR e.rel = p_rel)
          AND p_max_hops >= 1

        UNION ALL

        SELECT
            e.dst_id,
            w.hop + 1,
            e.rel,
            w.path || e.dst_id
        FROM walk w
        JOIN graph.edges_both e ON e.src_id = w.node_id
        WHERE w.hop < p_max_hops
          AND (p_rel IS NULL OR e.rel = p_rel)
          AND NOT (e.dst_id = ANY(w.path))
    ),
    dedup AS (
        SELECT DISTINCT ON (w.node_id)
            w.node_id,
            w.hop,
            w.via_rel,
            w.path
        FROM walk w
        ORDER BY w.node_id, w.hop ASC
    )
    SELECT
        n.node_id,
        n.node_type,
        n.name,
        d.hop,
        d.via_rel,
        d.path
    FROM dedup d
    JOIN graph.nodes n ON n.node_id = d.node_id
    ORDER BY d.hop ASC, n.node_id ASC;
$$;

-- Shortest undirected path between two nodes up to p_max_hops (cycle-guarded).
CREATE OR REPLACE FUNCTION graph.shortest_path(
    p_src_id   TEXT,
    p_dst_id   TEXT,
    p_max_hops INT DEFAULT 4
)
RETURNS TABLE (
    hop        INT,
    path_nodes TEXT[],
    path_rels  TEXT[]
)
LANGUAGE sql
STABLE
AS $$
    WITH RECURSIVE walk AS (
        SELECT
            p_src_id               AS node_id,
            0                      AS hop,
            ARRAY[p_src_id]::TEXT[] AS path_nodes,
            ARRAY[]::TEXT[]        AS path_rels

        UNION ALL

        SELECT
            e.dst_id,
            w.hop + 1,
            w.path_nodes || e.dst_id,
            w.path_rels  || e.rel
        FROM walk w
        JOIN graph.edges_both e ON e.src_id = w.node_id
        WHERE w.hop < p_max_hops
          AND NOT (e.dst_id = ANY(w.path_nodes))
    )
    SELECT w.hop, w.path_nodes, w.path_rels
    FROM walk w
    WHERE w.node_id = p_dst_id
    ORDER BY w.hop ASC
    LIMIT 1;
$$;

-- Follow a fixed sequence of directed predicate labels starting from p_start_id,
-- e.g. SELECT * FROM graph.follow('company:nvidia', ARRAY['MANUFACTURED_BY', 'EXPOSED_TO_RISK']).
CREATE OR REPLACE FUNCTION graph.follow(
    p_start_id TEXT,
    p_rels     TEXT[]
)
RETURNS TABLE (
    node_id   TEXT,
    node_type TEXT,
    name      TEXT,
    step      INT,
    path      TEXT[]
)
LANGUAGE sql
STABLE
AS $$
    WITH RECURSIVE walk AS (
        SELECT
            p_start_id                AS node_id,
            0                         AS step,
            ARRAY[p_start_id]::TEXT[] AS path

        UNION ALL

        SELECT
            e.dst_id,
            w.step + 1,
            w.path || e.dst_id
        FROM walk w
        JOIN graph.edges e
          ON e.src_id = w.node_id
         AND e.rel    = p_rels[w.step + 1]
        WHERE w.step < COALESCE(array_length(p_rels, 1), 0)
          AND NOT (e.dst_id = ANY(w.path))
    )
    SELECT
        n.node_id,
        n.node_type,
        n.name,
        w.step,
        w.path
    FROM walk w
    JOIN graph.nodes n ON n.node_id = w.node_id
    WHERE w.step = COALESCE(array_length(p_rels, 1), 0)
    ORDER BY n.node_id ASC;
$$;
