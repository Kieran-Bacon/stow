"""Tests for the async transfer API (aget/aput/acp/amv/arm) on the filesystem and S3 managers"""

import asyncio
import os
import tempfile
import unittest

import boto3
import pytest
from moto import mock_aws

import stow
import stow.exceptions
from stow.managers.amazon import Amazon


def _write(path: str, content: bytes = b"content"):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as handle:
        handle.write(content)


def _tree(root: str) -> dict[str, bytes | None]:
    """Map every file (to its bytes) and empty directory (to None) under root, keyed by forward-slash relpath"""
    found = {}
    for dirpath, dirnames, filenames in os.walk(root):
        rel = os.path.relpath(dirpath, root).replace(os.sep, "/")
        if not dirnames and not filenames and rel != ".":
            found[rel] = None
        for name in filenames:
            with open(os.path.join(dirpath, name), "rb") as handle:
                found[(name if rel == "." else f"{rel}/{name}")] = handle.read()
    return found


class Test_FilesystemAsync(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.directory = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()

    def path(self, *parts):
        return os.path.join(self.directory, *parts)

    def test_aput_directory(self):
        _write(self.path("source", "a.txt"), b"a")
        _write(self.path("source", "sub", "b.txt"), b"b")

        result = asyncio.run(stow.aput(self.path("source"), self.path("destination")))

        self.assertIsInstance(result, stow.Directory)
        self.assertEqual(
            _tree(self.path("destination")), {"a.txt": b"a", "sub/b.txt": b"b"}
        )

    def test_aput_bytes(self):
        asyncio.run(stow.aput(b"bytes", self.path("file.txt")))
        self.assertEqual(stow.artefact(self.path("file.txt")).content(), b"bytes")

    def test_aget_bytes(self):
        _write(self.path("file.txt"), b"hello")
        self.assertEqual(asyncio.run(stow.aget(self.path("file.txt"))), b"hello")

    def test_aget_bytes_of_directory_raises(self):
        os.makedirs(self.path("dir"))
        with pytest.raises(stow.exceptions.ArtefactTypeError):
            asyncio.run(stow.aget(self.path("dir")))

    def test_acp_and_amv(self):
        _write(self.path("source", "a.txt"), b"a")

        asyncio.run(stow.acp(self.path("source"), self.path("copy")))
        self.assertEqual(_tree(self.path("copy")), {"a.txt": b"a"})
        self.assertTrue(os.path.exists(self.path("source")))

        asyncio.run(stow.amv(self.path("source"), self.path("moved")))
        self.assertEqual(_tree(self.path("moved")), {"a.txt": b"a"})
        self.assertFalse(os.path.exists(self.path("source")))

    def test_aput_overwrite_protection(self):
        _write(self.path("source", "a.txt"))
        _write(self.path("destination", "existing.txt"))

        with pytest.raises(stow.exceptions.OperationNotPermitted):
            asyncio.run(stow.aput(self.path("source"), self.path("destination")))

        asyncio.run(
            stow.aput(self.path("source"), self.path("destination"), overwrite=True)
        )
        self.assertEqual(_tree(self.path("destination")), {"a.txt": b"content"})

    def test_arm(self):
        _write(self.path("dir", "a.txt"))
        _write(self.path("file.txt"))

        with pytest.raises(stow.exceptions.OperationNotPermitted):
            asyncio.run(stow.arm(self.path("dir")))

        asyncio.run(stow.arm(self.path("dir"), self.path("file.txt"), recursive=True))
        self.assertEqual(os.listdir(self.directory), [])

    def test_max_concurrency_validated(self):
        _write(self.path("file.txt"))
        with pytest.raises(ValueError):
            asyncio.run(
                stow.acp(self.path("file.txt"), self.path("b.txt"), max_concurrency=0)
            )


@mock_aws
class Test_AmazonAsync(unittest.TestCase):
    def setUp(self):
        self.s3 = boto3.client("s3")
        self.s3.create_bucket(
            Bucket="bucket_name",
            CreateBucketConfiguration={"LocationConstraint": "eu-west-2"},
        )
        self._tmp = tempfile.TemporaryDirectory()
        self.directory = self._tmp.name

    def tearDown(self):
        self._tmp.cleanup()

    def path(self, *parts):
        return os.path.join(self.directory, *parts)

    def keys(self, prefix: str = "") -> set[str]:
        response = self.s3.list_objects_v2(Bucket="bucket_name", Prefix=prefix)
        return {item["Key"] for item in response.get("Contents", [])}

    def body(self, key: str) -> bytes:
        return self.s3.get_object(Bucket="bucket_name", Key=key)["Body"].read()

    def seed(self, *keys: str):
        for key in keys:
            self.s3.put_object(Bucket="bucket_name", Key=key, Body=key.encode())

    def test_aput_file(self):
        _write(self.path("file.txt"), b"hello")
        manager = Amazon("bucket_name")

        asyncio.run(manager.aput(self.path("file.txt"), "/file.txt"))

        self.assertEqual(self.body("file.txt"), b"hello")

    def test_aput_directory(self):
        for i in range(25):
            _write(
                self.path("source", f"sub-{i % 3}", f"file-{i}.txt"), str(i).encode()
            )
        os.makedirs(self.path("source", "empty"))

        manager = Amazon("bucket_name")
        asyncio.run(
            manager.aput(
                self.path("source"),
                "/destination",
                metadata={"origin": "local"},
                max_concurrency=4,
            )
        )

        expected = {f"destination/sub-{i % 3}/file-{i}.txt" for i in range(25)} | {
            "destination/empty/"
        }
        self.assertEqual(self.keys("destination"), expected)
        self.assertEqual(self.body("destination/sub-1/file-7.txt"), b"7")

        head = self.s3.head_object(
            Bucket="bucket_name", Key="destination/sub-0/file-0.txt"
        )
        self.assertEqual(head["Metadata"], {"origin": "local"})

    def test_aput_per_file_metadata(self):
        """Callable metadata is evaluated per file - each upload must get its own values"""
        for name in ("a", "b", "c"):
            _write(self.path("source", f"{name}.txt"))

        manager = Amazon("bucket_name")
        asyncio.run(
            manager.aput(
                self.path("source"),
                "/destination",
                metadata={"name": lambda artefact: artefact.name},
            )
        )

        for name in ("a", "b", "c"):
            head = self.s3.head_object(
                Bucket="bucket_name", Key=f"destination/{name}.txt"
            )
            self.assertEqual(head["Metadata"], {"name": name})

    def test_aget_directory(self):
        self.seed("source/a.txt", "source/sub/b.txt", "source/empty/")
        manager = Amazon("bucket_name")

        asyncio.run(manager.aget("/source", self.path("local")))

        self.assertEqual(
            _tree(self.path("local")),
            {"a.txt": b"source/a.txt", "sub/b.txt": b"source/sub/b.txt", "empty": None},
        )

    def test_aget_bytes(self):
        self.seed("file.txt")
        manager = Amazon("bucket_name")
        self.assertEqual(asyncio.run(manager.aget("/file.txt")), b"file.txt")

    def test_aget_missing(self):
        manager = Amazon("bucket_name")
        with pytest.raises(stow.exceptions.ArtefactNotFound):
            asyncio.run(manager.aget("/missing.txt", self.path("missing.txt")))

    def test_acp_directory(self):
        self.seed("source/a.txt", "source/sub/b.txt")
        manager = Amazon("bucket_name")

        asyncio.run(manager.acp("/source", "/copy"))

        self.assertEqual(self.keys("copy"), {"copy/a.txt", "copy/sub/b.txt"})
        self.assertEqual(self.keys("source"), {"source/a.txt", "source/sub/b.txt"})

    def test_amv_directory_within_s3(self):
        self.seed("source/a.txt", "source/sub/b.txt", "source/empty/")
        manager = Amazon("bucket_name")

        asyncio.run(manager.amv("/source", "/destination"))

        self.assertEqual(
            self.keys("destination"),
            {"destination/a.txt", "destination/sub/b.txt", "destination/empty/"},
        )
        self.assertEqual(self.keys("source"), set())

    def test_amv_local_directory_to_s3(self):
        for i in range(10):
            _write(self.path("source", "sub", f"{i}.txt"))
        asyncio.run(stow.amv(self.path("source"), "s3://bucket_name/moved"))

        self.assertEqual(len(self.keys("moved")), 10)
        self.assertFalse(os.path.exists(self.path("source")))

    def test_amv_local_file_to_s3(self):
        _write(self.path("file.txt"), b"moving")

        asyncio.run(stow.amv(self.path("file.txt"), "s3://bucket_name/file.txt"))

        self.assertEqual(self.body("file.txt"), b"moving")
        self.assertFalse(os.path.exists(self.path("file.txt")))

    def test_amv_s3_directory_to_local(self):
        self.seed(*(f"source/{i}.txt" for i in range(10)))

        asyncio.run(stow.amv("s3://bucket_name/source", self.path("local")))

        self.assertEqual(len(_tree(self.path("local"))), 10)
        self.assertEqual(self.keys("source"), set())

    def test_arm_directory(self):
        self.seed("dir/a.txt", "dir/sub/b.txt", "keep.txt")
        manager = Amazon("bucket_name")

        with pytest.raises(stow.exceptions.OperationNotPermitted):
            asyncio.run(manager.arm("/dir"))

        asyncio.run(manager.arm("/dir", recursive=True))
        self.assertEqual(self.keys(), {"keep.txt"})

    def test_sync_mv_s3_to_local(self):
        """The sync API drives the same implementation - the source goes only after every download has finished"""
        self.seed(*(f"source/{i}.txt" for i in range(20)))

        stow.mv("s3://bucket_name/source", self.path("local"), max_concurrency=2)

        self.assertEqual(len(_tree(self.path("local"))), 20)
        self.assertEqual(self.keys("source"), set())

    def test_recursive_ls(self):
        self.seed("a/1.txt", "a/b/2.txt", "a/b/c/3.txt", "a/d/4.txt", "top.txt")
        manager = Amazon("bucket_name")

        expected = {
            "/a",
            "/a/1.txt",
            "/a/b",
            "/a/b/2.txt",
            "/a/b/c",
            "/a/b/c/3.txt",
            "/a/d",
            "/a/d/4.txt",
            "/top.txt",
        }

        self.assertEqual({a.path for a in manager.ls("/", recursive=True)}, expected)
        self.assertEqual(
            {a.path for a in asyncio.run(manager.als("/", recursive=True))}, expected
        )

    def test_recursive_ls_paginates(self):
        self.seed(*(f"dir/{i:03}.txt" for i in range(25)))
        manager = Amazon("bucket_name")
        manager.s3_max_keys = 10

        listed = {a.path for a in manager.ls("/dir", recursive=True)}
        self.assertEqual(len(listed), 25)

    def test_async_sync(self):
        _write(self.path("source", "a.txt"), b"a")
        _write(self.path("source", "sub", "b.txt"), b"b")
        self.seed("destination/stale.txt")

        asyncio.run(
            stow.async_sync(
                self.path("source"), "s3://bucket_name/destination", delete=True
            )
        )

        self.assertEqual(
            self.keys("destination"), {"destination/a.txt", "destination/sub/b.txt"}
        )
