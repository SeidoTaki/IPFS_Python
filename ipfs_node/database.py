"""PostgreSQL access for blocks and manifests."""

import json
import os
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row
from typing import Optional

DATABASE_URL = os.environ["DATABASE_URL"]


@contextmanager
def connection():
    """Open one database connection for a single operation."""
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        yield conn


def prepare_database() -> None:
    """Remove the old node-address table and its foreign keys when upgrading."""
    with connection() as conn:
        conn.execute(
            "ALTER TABLE blocks DROP CONSTRAINT IF EXISTS blocks_node_id_fkey"
        )
        conn.execute(
            "ALTER TABLE manifests DROP CONSTRAINT IF EXISTS manifests_node_id_fkey"
        )
        conn.execute("DROP TABLE IF EXISTS nodes")


def save_block(node_id: str, cid: str, data: bytes) -> None:
    with connection() as conn:
        conn.execute(
            "INSERT INTO blocks (node_id, cid, data) VALUES (%s, %s, %s) "
            "ON CONFLICT (node_id, cid) DO UPDATE SET data = EXCLUDED.data",
            (node_id, cid, data),
        )


def get_block(node_id: str, cid: str) -> Optional[bytes]:
    with connection() as conn:
        row = conn.execute(
            "SELECT data FROM blocks WHERE node_id = %s AND cid = %s",
            (node_id, cid),
        ).fetchone()
        return bytes(row["data"]) if row else None


def save_manifest(node_id: str, cid: str, manifest: dict) -> None:
    with connection() as conn:
        conn.execute(
            "INSERT INTO manifests (node_id, cid, content) VALUES (%s, %s, %s) "
            "ON CONFLICT (node_id, cid) DO UPDATE SET content = EXCLUDED.content",
            (node_id, cid, json.dumps(manifest)),
        )


def get_manifest(node_id: str, cid: str) -> Optional[dict]:
    with connection() as conn:
        row = conn.execute(
            "SELECT content FROM manifests WHERE node_id = %s AND cid = %s",
            (node_id, cid),
        ).fetchone()
        return row["content"] if row else None


def export_node_data(node_id: str) -> dict:
    """Return this node's stored data for initial synchronization."""
    with connection() as conn:
        manifests = conn.execute(
            "SELECT cid, content FROM manifests WHERE node_id = %s",
            (node_id,),
        ).fetchall()
        blocks = conn.execute(
            "SELECT cid, data FROM blocks WHERE node_id = %s",
            (node_id,),
        ).fetchall()

    return {
        "manifests": [
            {"cid": row["cid"], "manifest": row["content"]}
            for row in manifests
        ],
        "blocks": [
            {"cid": row["cid"], "data": bytes(row["data"]).hex()}
            for row in blocks
        ],
    }
