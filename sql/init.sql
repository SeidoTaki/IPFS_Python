-- PostgreSQL stores file content for each node.
-- Node addresses are intentionally NOT stored in this database.
CREATE TABLE IF NOT EXISTS blocks (
    node_id TEXT NOT NULL,
    cid TEXT NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (node_id, cid)
);

CREATE TABLE IF NOT EXISTS manifests (
    node_id TEXT NOT NULL,
    cid TEXT NOT NULL,
    content JSONB NOT NULL,
    PRIMARY KEY (node_id, cid)
);

CREATE INDEX IF NOT EXISTS idx_blocks_cid ON blocks(cid);
CREATE INDEX IF NOT EXISTS idx_manifests_cid ON manifests(cid);
