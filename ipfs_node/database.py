import json
import os
from contextlib import contextmanager

import psycopg
from psycopg.rows import dict_row


DATABASE_URL = os.environ["DATABASE_URL"]


@contextmanager
def connection():
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        yield conn


def register_node(node_id: str, base_url: str) -> bool:
    """Add a node once; refresh its URL if this node already exists."""
    with connection() as conn:
        row = conn.execute("SELECT node_id FROM nodes WHERE node_id = %s", (node_id,)).fetchone()
        if row:
            conn.execute("UPDATE nodes SET base_url = %s WHERE node_id = %s", (base_url, node_id))
            return False
        conn.execute("INSERT INTO nodes (node_id, base_url) VALUES (%s, %s)", (node_id, base_url))
        return True


def get_peers(node_id: str) -> list[dict]:
    with connection() as conn:
        return conn.execute(
            "SELECT node_id, base_url FROM nodes WHERE node_id <> %s ORDER BY node_id", (node_id,)
        ).fetchall()


def save_block(node_id: str, cid: str, data: bytes) -> None:
    with connection() as conn:
        conn.execute(
            "INSERT INTO blocks (node_id, cid, data) VALUES (%s, %s, %s) "
            "ON CONFLICT (node_id, cid) DO NOTHING", (node_id, cid, data)
        )


def get_block(node_id: str, cid: str) -> bytes | None:
    with connection() as conn:
        row = conn.execute(
            "SELECT data FROM blocks WHERE node_id = %s AND cid = %s", (node_id, cid)
        ).fetchone()
        return bytes(row["data"]) if row else None


def save_manifest(node_id: str, cid: str, manifest: dict) -> None:
    with connection() as conn:
        conn.execute(
            "INSERT INTO manifests (node_id, cid, content) VALUES (%s, %s, %s) "
            "ON CONFLICT (node_id, cid) DO NOTHING",
            (node_id, cid, json.dumps(manifest)),
        )


def get_manifest(node_id: str, cid: str) -> dict | None:
    with connection() as conn:
        row = conn.execute(
            "SELECT content FROM manifests WHERE node_id = %s AND cid = %s", (node_id, cid)
        ).fetchone()
        return row["content"] if row else None


def export_node_data(node_id: str) -> dict:
    with connection() as conn:
        manifests = conn.execute(
            "SELECT cid, content FROM manifests WHERE node_id = %s", (node_id,)
        ).fetchall()
        blocks = conn.execute(
            "SELECT cid, data FROM blocks WHERE node_id = %s", (node_id,)
        ).fetchall()
    return {
        "manifests": [{"cid": row["cid"], "manifest": row["content"]} for row in manifests],
        "blocks": [{"cid": row["cid"], "data": bytes(row["data"]).hex()} for row in blocks],
    }
