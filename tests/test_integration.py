"""Run with the Compose project already running: pytest -q tests/test_integration.py"""

import subprocess
import time

import httpx

NODE_1 = "http://localhost:8000"
NODE_2 = "http://localhost:8002"
CONTAINER_1 = "ipfs-python-node-1"


def wait_for_node(url: str, timeout: int = 30):
    end = time.time() + timeout
    while time.time() < end:
        try:
            if httpx.get(f"{url}/health", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(1)
    raise AssertionError(f"Node did not become available: {url}")


def test_replication_after_first_node_stops():
    original = (b"Mini IPFS replication integration test. " * 1000) + b"END"
    stopped = False
    try:
        wait_for_node(NODE_1)
        wait_for_node(NODE_2)
        upload = httpx.put(
            f"{NODE_1}/files",
            files={"file": ("integration-test.bin", original, "application/octet-stream")},
            timeout=30,
        )
        upload.raise_for_status()
        cid = upload.json()["cid"]

        subprocess.run(["docker", "stop", CONTAINER_1], check=True, capture_output=True, text=True)
        stopped = True

        download = httpx.get(f"{NODE_2}/files/{cid}", timeout=30)
        download.raise_for_status()
        assert download.content == original
    finally:
        if stopped:
            subprocess.run(["docker", "start", CONTAINER_1], check=False, capture_output=True, text=True)
            wait_for_node(NODE_1)
