"""HTTP API for one mini-IPFS node."""

import asyncio
import base64
import logging
import os
from contextlib import asynccontextmanager
from typing import Optional

import httpx
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import Response
from pydantic import BaseModel

from ipfs_node.core import (
    assemble_file,
    calculate_cid,
    make_manifest,
    manifest_cid,
    split_into_chunks,
)
from ipfs_node.database import (
    export_node_data,
    prepare_database,
    get_block,
    get_manifest,
    save_block,
    save_manifest,
)

logger = logging.getLogger(__name__)

NODE_ID = os.environ["NODE_ID"]
NODE_URL = os.environ["NODE_URL"].rstrip("/")
IPFS_PEER = os.getenv("IPFS_PEER", "").strip().rstrip("/")
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "1048576"))
BOOTSTRAP_RETRIES = int(os.getenv("BOOTSTRAP_RETRIES", "15"))
BOOTSTRAP_RETRY_DELAY = float(os.getenv("BOOTSTRAP_RETRY_DELAY", "2"))

# Peer addresses are kept in process memory, not in PostgreSQL.
# Key: peer node ID; value: peer's internal Docker-network URL.
PEERS: dict[str, str] = {}


class PeerInfo(BaseModel):
    node_id: str
    base_url: str


class ReplicationPayload(BaseModel):
    manifest_cid: str
    manifest: dict
    blocks: dict[str, str]


def known_peers() -> list[dict[str, str]]:
    """Return a serializable snapshot of all known peers."""
    return [
        {"node_id": node_id, "base_url": base_url}
        for node_id, base_url in PEERS.items()
    ]


async def add_peer(peer: PeerInfo, announce: bool = True) -> bool:
    """
    Save a peer and flood its address to other known peers.

    A peer is announced only when it is new or its URL has changed.
    This deduplication stops announcement loops in a mesh network.
    """
    peer_url = peer.base_url.strip().rstrip("/")

    if (
        not peer.node_id
        or not peer_url
        or peer.node_id == NODE_ID
        or peer_url == NODE_URL
        or not peer_url.startswith(("http://", "https://"))
    ):
        return False

    changed = PEERS.get(peer.node_id) != peer_url

    # Remove temporary bootstrap aliases and duplicate IDs for the same URL.
    for known_id, known_url in list(PEERS.items()):
        if known_url == peer_url and known_id != peer.node_id:
            del PEERS[known_id]
            changed = True

    PEERS[peer.node_id] = peer_url

    # Do not flood an unchanged announcement.
    if not announce or not changed:
        return changed

    # Forward the new peer to every known peer except the peer being announced.
    async with httpx.AsyncClient(timeout=4.0) as client:
        for node_id, base_url in list(PEERS.items()):
            if node_id == peer.node_id or base_url == NODE_URL:
                continue
            try:
                response = await client.post(
                    f"{base_url}/internal/peers",
                    json={"node_id": peer.node_id, "base_url": peer_url},
                )
                response.raise_for_status()
            except httpx.HTTPError as error:
                # A temporarily offline peer must not prevent propagation to others.
                logger.warning("Could not announce %s to %s: %s", peer.node_id, base_url, error)

    return changed


async def discover_from_bootstrap() -> None:
    """Join through one known peer and import its current peer list."""
    if not IPFS_PEER:
        return

    # Keep a temporary address so the bootstrap node can be contacted even
    # before its real NODE_ID is known.
    PEERS["bootstrap-peer"] = IPFS_PEER
    join_payload = {"node_id": NODE_ID, "base_url": NODE_URL}

    async with httpx.AsyncClient(timeout=5.0) as client:
        for attempt in range(1, BOOTSTRAP_RETRIES + 1):
            try:
                response = await client.post(
                    f"{IPFS_PEER}/internal/join",
                    json=join_payload,
                )
                response.raise_for_status()
                result = response.json()

                # The joining node learns the real ID of its bootstrap peer.
                bootstrap_info = result.get("peer")
                if bootstrap_info:
                    PEERS.pop("bootstrap-peer", None)
                    await add_peer(PeerInfo(**bootstrap_info), announce=False)

                # The bootstrap node returns its peer list. This lets a new node
                # learn the existing network even if it joined through node 3,
                # node 7, or any other node.
                for peer_data in result.get("peers", []):
                    try:
                        await add_peer(PeerInfo(**peer_data), announce=True)
                    except (TypeError, ValueError):
                        logger.warning("Ignoring invalid peer record: %r", peer_data)

                logger.info(
                    "Joined network through %s; discovered %d peers",
                    IPFS_PEER,
                    len(PEERS),
                )
                return

            except (httpx.HTTPError, ValueError) as error:
                logger.warning(
                    "Bootstrap attempt %d/%d failed for %s: %s",
                    attempt,
                    BOOTSTRAP_RETRIES,
                    IPFS_PEER,
                    error,
                )
                if attempt < BOOTSTRAP_RETRIES:
                    await asyncio.sleep(BOOTSTRAP_RETRY_DELAY)

    logger.error("Could not join the network through bootstrap peer %s", IPFS_PEER)


async def sync_from_peers() -> None:
    """Copy available data from known peers when this node joins the network."""
    async with httpx.AsyncClient(timeout=30.0) as client:
        for base_url in list(dict.fromkeys(PEERS.values())):
            try:
                response = await client.get(f"{base_url}/internal/export")
                response.raise_for_status()
                data = response.json()

                for item in data["manifests"]:
                    manifest = item["manifest"]
                    if manifest_cid(manifest) == item["cid"]:
                        save_manifest(NODE_ID, item["cid"], manifest)

                for item in data["blocks"]:
                    block = bytes.fromhex(item["data"])
                    if calculate_cid(block) == item["cid"]:
                        save_block(NODE_ID, item["cid"], block)
            except (httpx.HTTPError, KeyError, ValueError) as error:
                logger.warning("Could not sync data from %s: %s", base_url, error)


@asynccontextmanager
async def lifespan(app: FastAPI):
    prepare_database()
    await discover_from_bootstrap()
    await sync_from_peers()
    yield


app = FastAPI(
    title=f"IPFS_Python Node ({NODE_ID})",
    version="1.1.0",
    lifespan=lifespan,
)


@app.get("/health")
def health():
    peers = known_peers()
    return {
        "status": "ok",
        "node_id": NODE_ID,
        "node_url": NODE_URL,
        "peer_count": len(peers),
        "peers": peers,
        "peer_addresses": [peer["base_url"] for peer in peers],
    }


@app.put("/files")
async def upload_file(file: UploadFile = File(...)):
    data = await file.read()
    chunks = split_into_chunks(data, CHUNK_SIZE)
    manifest = make_manifest(
        chunks,
        file.filename or "file.bin",
        file.content_type or "application/octet-stream",
        CHUNK_SIZE,
    )
    root_cid = manifest_cid(manifest)

    for chunk in chunks:
        save_block(NODE_ID, calculate_cid(chunk), chunk)
    save_manifest(NODE_ID, root_cid, manifest)

    encoded_blocks = {
        calculate_cid(chunk): base64.b64encode(chunk).decode("ascii")
        for chunk in chunks
    }
    payload = {
        "manifest_cid": root_cid,
        "manifest": manifest,
        "blocks": encoded_blocks,
    }

    async with httpx.AsyncClient(timeout=60.0) as client:
        for base_url in list(dict.fromkeys(PEERS.values())):
            try:
                response = await client.post(
                    f"{base_url}/internal/replicate",
                    json=payload,
                )
                response.raise_for_status()
            except httpx.HTTPError:
                continue

    return {
        "cid": root_cid,
        "filename": file.filename,
        "chunks": len(chunks),
        "size": len(data),
    }


@app.get("/files/{cid}")
async def download_file(cid: str):
    manifest = await find_manifest(cid)
    if manifest is None:
        raise HTTPException(status_code=404, detail="File manifest not found")

    blocks = {}
    for block_cid in manifest["chunks"]:
        block = await find_block(block_cid)
        if block is None:
            raise HTTPException(
                status_code=404,
                detail=f"Block {block_cid} not found on available nodes",
            )
        blocks[block_cid] = block

    content = assemble_file(manifest, blocks)
    return Response(
        content=content,
        media_type=manifest.get("content_type", "application/octet-stream"),
        headers={
            "Content-Disposition":
                f'attachment; filename="{manifest.get("filename", "download.bin")}"'
        },
    )


@app.get("/manifests/{cid}")
async def get_manifest_route(cid: str):
    manifest = await find_manifest(cid)
    if manifest is None:
        raise HTTPException(status_code=404, detail="Manifest not found")
    return manifest


@app.get("/blocks/{cid}")
def get_block_route(cid: str):
    block = get_block(NODE_ID, cid)
    if block is None:
        raise HTTPException(status_code=404, detail="Block not found on this node")
    return Response(content=block, media_type="application/octet-stream")


async def find_manifest(cid: str) -> Optional[dict]:
    manifest = get_manifest(NODE_ID, cid)
    if manifest is not None:
        return manifest

    async with httpx.AsyncClient(timeout=10.0) as client:
        for base_url in list(dict.fromkeys(PEERS.values())):
            try:
                response = await client.get(f"{base_url}/manifests/{cid}")
                if response.status_code == 200:
                    manifest = response.json()
                    if manifest_cid(manifest) == cid:
                        save_manifest(NODE_ID, cid, manifest)
                        return manifest
            except httpx.HTTPError:
                continue
    return None


async def find_block(cid: str) -> Optional[bytes]:
    block = get_block(NODE_ID, cid)
    if block is not None:
        return block

    async with httpx.AsyncClient(timeout=15.0) as client:
        for base_url in list(dict.fromkeys(PEERS.values())):
            try:
                response = await client.get(f"{base_url}/blocks/{cid}")
                if response.status_code == 200:
                    block = response.content
                    if calculate_cid(block) == cid:
                        save_block(NODE_ID, cid, block)
                        return block
            except httpx.HTTPError:
                continue
    return None


@app.post("/internal/join")
async def join_network(peer: PeerInfo):
    """Register a joining node and return this node's current peer list."""
    await add_peer(peer, announce=True)
    return {
        "status": "peer_added",
        "peer": {"node_id": NODE_ID, "base_url": NODE_URL},
        "peers": known_peers(),
    }


@app.get("/internal/peers")
def list_peers():
    """Return this node's known peers."""
    return {"node_id": NODE_ID, "peers": known_peers()}


@app.post("/internal/peers")
async def receive_peer(peer: PeerInfo):
    """Remember and forward a peer announcement through the network."""
    changed = await add_peer(peer, announce=True)
    return {
        "status": "peer_added" if changed else "peer_already_known",
        "node_id": peer.node_id,
        "peer_count": len(PEERS),
    }


@app.post("/internal/replicate")
def replicate(payload: ReplicationPayload):
    if manifest_cid(payload.manifest) != payload.manifest_cid:
        raise HTTPException(status_code=400, detail="Manifest CID mismatch")

    save_manifest(NODE_ID, payload.manifest_cid, payload.manifest)
    for cid, encoded in payload.blocks.items():
        try:
            block = base64.b64decode(encoded, validate=True)
        except ValueError as error:
            raise HTTPException(status_code=400, detail="Invalid block encoding") from error
        if calculate_cid(block) != cid:
            raise HTTPException(status_code=400, detail=f"Block CID mismatch: {cid}")
        save_block(NODE_ID, cid, block)

    return {"status": "replicated", "node_id": NODE_ID}


@app.get("/internal/export")
def internal_export():
    return export_node_data(NODE_ID)
