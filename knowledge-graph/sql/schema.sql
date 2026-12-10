-- Knowledge Graph & GraphRAG on Databricks Lakebase (Autoscaling Postgres)
-- ---------------------------------------------------------------------------
-- Uses only extensions verified as supported on Lakebase Postgres:
--   * vector  (pgvector + HNSW cosine index for semantic seeding)
--   * pg_trgm (trigram GIN index for fuzzy entity lookup)
--
-- Lakebase has no native property-graph engine (no Apache AGE / Cypher).
-- The graph is stored as relational nodes/edges tables and traversed with
-- bounded recursive CTEs (see sql/graphrag_retrieval.sql).
-- ---------------------------------------------------------------------------

CREATE EXTENSION IF NOT EXISTS vector;
CREATE EXTENSION IF NOT EXISTS pg_trgm;

CREATE SCHEMA IF NOT EXISTS graph;

-- --------------------------------------------------------------------- nodes
CREATE TABLE IF NOT EXISTS graph.nodes (
    node_id   TEXT  PRIMARY KEY,
    node_type TEXT  NOT NULL,
    name      TEXT  NOT NULL,
    props     JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS nodes_type_idx ON graph.nodes (node_type);
CREATE INDEX IF NOT EXISTS nodes_name_idx ON graph.nodes (name);
CREATE INDEX IF NOT EXISTS nodes_name_trgm ON graph.nodes USING gin (name gin_trgm_ops);

-- --------------------------------------------------------------------- edges
-- Directed, typed relationships. Symmetric predicates (COMPETES_WITH,
-- PARTNERS_WITH) are stored once with sorted endpoints and walked in both
-- directions by the retrieval CTE.
CREATE TABLE IF NOT EXISTS graph.edges (
    src_id TEXT  NOT NULL REFERENCES graph.nodes (node_id) ON DELETE CASCADE,
    dst_id TEXT  NOT NULL REFERENCES graph.nodes (node_id) ON DELETE CASCADE,
    rel    TEXT  NOT NULL,
    props  JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (src_id, dst_id, rel)
);

CREATE INDEX IF NOT EXISTS edges_src_rel_idx ON graph.edges (src_id, rel);
CREATE INDEX IF NOT EXISTS edges_dst_rel_idx ON graph.edges (dst_id, rel);

-- ----------------------------------------------------------- node_embeddings
-- __EMBEDDING_DIM__ is replaced by Notebook 02 after validating the configured model dimension.
CREATE TABLE IF NOT EXISTS graph.node_embeddings (
    node_id   TEXT         PRIMARY KEY REFERENCES graph.nodes (node_id) ON DELETE CASCADE,
    embedding VECTOR(__EMBEDDING_DIM__) NOT NULL
);

CREATE INDEX IF NOT EXISTS node_embeddings_hnsw
    ON graph.node_embeddings
    USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);

-- -------------------------------------------------------------------- chunks
-- Passage chunks from the same SEC 10-K filings, enabling a fair side-by-side
-- comparison between Flat Vector RAG and Lakebase GraphRAG in Notebook 03.
CREATE TABLE IF NOT EXISTS graph.chunks (
    chunk_id    TEXT         PRIMARY KEY,
    doc_id      TEXT         NOT NULL,
    company     TEXT         NOT NULL,
    chunk_index INT          NOT NULL,
    text        TEXT         NOT NULL,
    embedding   VECTOR(__EMBEDDING_DIM__) NOT NULL
);

CREATE INDEX IF NOT EXISTS chunks_company_idx ON graph.chunks (company);
CREATE INDEX IF NOT EXISTS chunks_hnsw
    ON graph.chunks
    USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
