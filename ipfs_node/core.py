"""Small, deterministic helpers used by the mini-IPFS node."""

import hashlib
import json


def split_into_chunks(data: bytes, chunk_size: int) -> list[bytes]:
    if chunk_size <= 0:
        raise ValueError("chunk_size must be greater than zero")
    return [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]


def calculate_cid(data: bytes) -> str:
    """Educational CID: SHA-256 digest represented as a hex string."""
    return hashlib.sha256(data).hexdigest()


def make_manifest(chunks: list[bytes], filename: str, content_type: str, chunk_size: int) -> dict:
    return {
        "chunks": [calculate_cid(chunk) for chunk in chunks],
        "filename": filename,
        "content_type": content_type,
        "size": sum(len(chunk) for chunk in chunks),
        "chunk_size": chunk_size,
    }


def manifest_bytes(manifest: dict) -> bytes:
    return json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")


def manifest_cid(manifest: dict) -> str:
    return calculate_cid(manifest_bytes(manifest))


def assemble_file(manifest: dict, blocks: dict[str, bytes]) -> bytes:
    return b"".join(blocks[cid] for cid in manifest["chunks"])
