import pytest

from ipfs_node.core import (
    assemble_file, calculate_cid, make_manifest, manifest_cid, split_into_chunks,
)


def test_split_into_chunks():
    assert split_into_chunks(b"abcdefg", 3) == [b"abc", b"def", b"g"]
    assert split_into_chunks(b"", 3) == []


def test_split_rejects_zero_chunk_size():
    with pytest.raises(ValueError):
        split_into_chunks(b"abc", 0)


def test_cid_is_sha256_and_content_based():
    assert calculate_cid(b"hello") == calculate_cid(b"hello")
    assert calculate_cid(b"hello") != calculate_cid(b"Hello")
    assert len(calculate_cid(b"hello")) == 64


def test_manifest_cid_is_deterministic():
    manifest = {"chunks": ["abc"], "filename": "a.bin", "size": 3}
    assert manifest_cid(manifest) == manifest_cid(dict(manifest))


def test_assemble_file_in_manifest_order():
    chunks = [b"first", b"second", b"third"]
    manifest = make_manifest(chunks, "sample.bin", "application/octet-stream", 5)
    blocks = {calculate_cid(chunk): chunk for chunk in chunks}
    assert assemble_file(manifest, blocks) == b"firstsecondthird"
