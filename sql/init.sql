-- Run once when the PostgreSQL database is created.
CREATE TABLE IF NOT EXISTS nodes (
    node_id TEXT PRIMARY KEY,
    base_url TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Blocks and manifests are stored separately for each node.
CREATE TABLE IF NOT EXISTS blocks (
    node_id TEXT NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
    cid TEXT NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (node_id, cid)
);

CREATE TABLE IF NOT EXISTS manifests (
    node_id TEXT NOT NULL REFERENCES nodes(node_id) ON DELETE CASCADE,
    cid TEXT NOT NULL,
    content JSONB NOT NULL,
    PRIMARY KEY (node_id, cid)
);

CREATE INDEX IF NOT EXISTS idx_blocks_cid ON blocks(cid);
CREATE INDEX IF NOT EXISTS idx_manifests_cid ON manifests(cid);
