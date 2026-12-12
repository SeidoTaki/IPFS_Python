import base64
import os
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, File, HTTPException, UploadFile
from fastapi.responses import Response
from pydantic import BaseModel

from ipfs_node.core import (
    assemble_file, calculate_cid, make_manifest, manifest_cid, split_into_chunks,
)
from ipfs_node.database import (
    export_node_data, get_block, get_manifest, get_peers, register_node,
    save_block, save_manifest,
)

NODE_ID = os.environ["NODE_ID"]
NODE_URL = os.environ["NODE_URL"].rstrip("/")
CHUNK_SIZE = int(os.getenv("CHUNK_SIZE", "1048576"))


class ReplicationPayload(BaseModel):
    manifest_cid: str
    manifest: dict
    blocks: dict[str, str]  # CID -> base64 data


class ImportPayload(BaseModel):
    manifests: list[dict]
    blocks: list[dict]


async def sync_from_peers() -> None:
    """When a new node starts, copy the data already known by registered peers."""
    async with httpx.AsyncClient(timeout=30.0) as client:
        for peer in get_peers(NODE_ID):
            try:
                response = await client.get(f"{peer['base_url']}/internal/export")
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
            except httpx.HTTPError:
                continue


@asynccontextmanager
async def lifespan(app: FastAPI):
    register_node(NODE_ID, NODE_URL)
    await sync_from_peers()
    yield


app = FastAPI(title=f"Mini IPFS Node ({NODE_ID})", version="1.0.0", lifespan=lifespan)


@app.get("/health")
def health():
    return {"status": "ok", "node_id": NODE_ID}


@app.put("/files")
async def upload_file(file: UploadFile = File(...)):
    data = await file.read()
    chunks = split_into_chunks(data, CHUNK_SIZE)
    manifest = make_manifest(chunks, file.filename or "file.bin", file.content_type or "application/octet-stream", CHUNK_SIZE)
    root_cid = manifest_cid(manifest)

    for chunk in chunks:
        cid = calculate_cid(chunk)
        save_block(NODE_ID, cid, chunk)
    save_manifest(NODE_ID, root_cid, manifest)

    # Replicate the complete object to every node currently registered in PostgreSQL.
    encoded_blocks = {calculate_cid(chunk): base64.b64encode(chunk).decode("ascii") for chunk in chunks}
    payload = {"manifest_cid": root_cid, "manifest": manifest, "blocks": encoded_blocks}
    async with httpx.AsyncClient(timeout=60.0) as client:
        for peer in get_peers(NODE_ID):
            try:
                response = await client.post(f"{peer['base_url']}/internal/replicate", json=payload)
                response.raise_for_status()
            except httpx.HTTPError:
                # The node can still retrieve missing data from a peer later.
                continue

    return {"cid": root_cid, "filename": file.filename, "chunks": len(chunks), "size": len(data)}


@app.get("/files/{cid}")
async def download_file(cid: str):
    manifest = await find_manifest(cid)
    if manifest is None:
        raise HTTPException(status_code=404, detail="File manifest not found")

    blocks = {}
    for block_cid in manifest["chunks"]:
        block = await find_block(block_cid)
        if block is None:
            raise HTTPException(status_code=404, detail=f"Block {block_cid} not found on available nodes")
        blocks[block_cid] = block

    content = assemble_file(manifest, blocks)
    return Response(
        content=content,
        media_type=manifest.get("content_type", "application/octet-stream"),
        headers={"Content-Disposition": f'attachment; filename="{manifest.get("filename", "download.bin")}"'},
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


async def find_manifest(cid: str) -> dict | None:
    manifest = get_manifest(NODE_ID, cid)
    if manifest is not None:
        return manifest
    async with httpx.AsyncClient(timeout=10.0) as client:
        for peer in get_peers(NODE_ID):
            try:
                response = await client.get(f"{peer['base_url']}/manifests/{cid}")
                if response.status_code == 200:
                    manifest = response.json()
                    save_manifest(NODE_ID, cid, manifest)
                    return manifest
            except httpx.HTTPError:
                continue
    return None


async def find_block(cid: str) -> bytes | None:
    block = get_block(NODE_ID, cid)
    if block is not None:
        return block
    async with httpx.AsyncClient(timeout=15.0) as client:
        for peer in get_peers(NODE_ID):
            try:
                response = await client.get(f"{peer['base_url']}/blocks/{cid}")
                if response.status_code == 200:
                    block = response.content
                    if calculate_cid(block) == cid:
                        save_block(NODE_ID, cid, block)
                        return block
            except httpx.HTTPError:
                continue
    return None


@app.post("/internal/replicate")
def replicate(payload: ReplicationPayload):
    if manifest_cid(payload.manifest) != payload.manifest_cid:
        raise HTTPException(status_code=400, detail="Manifest CID mismatch")
    save_manifest(NODE_ID, payload.manifest_cid, payload.manifest)
    for cid, encoded in payload.blocks.items():
        block = base64.b64decode(encoded)
        if calculate_cid(block) != cid:
            raise HTTPException(status_code=400, detail=f"Block CID mismatch: {cid}")
        save_block(NODE_ID, cid, block)
    return {"status": "replicated", "node_id": NODE_ID}


@app.get("/internal/export")
def internal_export():
    return export_node_data(NODE_ID)


@app.post("/internal/import")
def internal_import(payload: ImportPayload):
    for item in payload["manifests"] if isinstance(payload, dict) else payload.manifests:
        manifest = item["manifest"]
        if manifest_cid(manifest) == item["cid"]:
            save_manifest(NODE_ID, item["cid"], manifest)
    for item in payload["blocks"] if isinstance(payload, dict) else payload.blocks:
        block = bytes.fromhex(item["data"])
        if calculate_cid(block) == item["cid"]:
            save_block(NODE_ID, item["cid"], block)
    return {"status": "imported", "node_id": NODE_ID}
