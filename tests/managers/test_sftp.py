"""Test the SFTP manager - and the SSH manager built on it, which must behave the same - against an in-process server"""

import asyncio
import datetime
import hashlib
import os
import pickle
import sys

import paramiko
import pytest

import stow
import stow.exceptions
from stow.managers.sftp import SFTP
from stow.managers.ssh import SSH

from .sftp_server import HOME, PASSWORD, USERNAME, LocalSFTPServer, host_key


# The manager class under test - every test here runs for both
MANAGER: type[SFTP] = SFTP


@pytest.fixture(autouse=True, params=[SFTP, SSH], ids=["sftp", "ssh"])
def manager_class(request, monkeypatch):
    monkeypatch.setattr(sys.modules[__name__], "MANAGER", request.param)
    return request.param


@pytest.fixture
def server(tmp_path):
    server = LocalSFTPServer(str(tmp_path / "remote"))
    yield server
    server.close()


def connect(server: LocalSFTPServer, **kwargs) -> SFTP:
    """Connect the manager under test to the server"""
    options = {
        "port": server.port,
        "username": USERNAME,
        "password": PASSWORD,
        "allow_agent": False,
        "look_for_keys": False,
        "host_key_policy": "auto_add",
        "ssh_config": False,
    }
    options.update(kwargs)
    return MANAGER("127.0.0.1", **options)


@pytest.fixture
def sftp(server):
    manager = connect(server)
    yield manager
    manager.close()


@pytest.fixture
def local(tmp_path):
    """A local directory tree to upload"""
    root = tmp_path / "local"
    (root / "sub" / "deeper").mkdir(parents=True)
    (root / "empty").mkdir()
    (root / "a.txt").write_bytes(b"a" * 10)
    (root / "sub" / "b.txt").write_bytes(b"b" * 20)
    (root / "sub" / "deeper" / "c.txt").write_bytes(b"c" * 30)
    for i in range(10):
        (root / "sub" / f"many-{i}.bin").write_bytes(os.urandom(1024 * (i + 1)))
    return root


def tree(path) -> dict[str, bytes | None]:
    """Snapshot a local directory - relative path to contents (None for directories)"""
    out = {}
    for dirpath, dirnames, filenames in os.walk(path):
        for name in dirnames:
            out[os.path.relpath(os.path.join(dirpath, name), path)] = None
        for name in filenames:
            full = os.path.join(dirpath, name)
            with open(full, "rb") as handle:
                out[os.path.relpath(full, path)] = handle.read()
    return out


# -------------------------------------------------------------------------------------------------------- connection


def test_identity(sftp, server):
    protocol = MANAGER.__name__.lower()
    assert sftp.protocol == protocol
    assert sftp.root == "/"
    assert repr(sftp) == f"<Manager({MANAGER.__name__}): stow@127.0.0.1:{server.port}>"
    assert (
        sftp.abspath("/home/stow/a b.txt")
        == f"{protocol}://stow@127.0.0.1:{server.port}/home/stow/a%20b.txt"
    )
    assert sftp.config == {
        "host": "127.0.0.1",
        "port": server.port,
        "username": USERNAME,
        "password": PASSWORD,
        "allow_agent": False,
        "look_for_keys": False,
        "host_key_policy": "auto_add",
        "ssh_config": False,
    }


def test_unknown_host_rejected_by_default(server):
    with pytest.raises(paramiko.SSHException):
        connect(server, host_key_policy="reject")


def test_known_hosts_accepted(server, tmp_path):
    known = tmp_path / "known_hosts"
    key = host_key()
    known.write_text(f"[127.0.0.1]:{server.port} {key.get_name()} {key.get_base64()}\n")

    manager = connect(server, host_key_policy="reject", known_hosts=str(known))
    assert manager.exists(HOME)


def test_invalid_arguments(server):
    with pytest.raises(ValueError):
        connect(server, host_key_policy="trust-me")
    with pytest.raises(ValueError):
        connect(server, max_sessions=0)


def test_bad_password(server):
    with pytest.raises(paramiko.AuthenticationException):
        connect(server, password="wrong")


def test_reconnects_after_connection_drops(sftp, server):
    sftp.put(b"before", "/home/stow/file.txt")

    server.drop_connections()

    assert sftp.get("/home/stow/file.txt") == b"before"


def test_ssh_config_alias(server, tmp_path):
    config = tmp_path / "ssh_config"
    config.write_text(
        f"Host remote-alias\n    HostName 127.0.0.1\n    Port {server.port}\n    User {USERNAME}\n"
    )

    manager = MANAGER(
        "remote-alias",
        password=PASSWORD,
        allow_agent=False,
        look_for_keys=False,
        host_key_policy="auto_add",
        ssh_config=str(config),
    )
    assert (
        repr(manager) == f"<Manager({MANAGER.__name__}): stow@127.0.0.1:{server.port}>"
    )
    assert manager.exists(HOME)


def test_pickle(sftp):
    sftp.put(b"pickled", "/home/stow/file.txt")

    clone = pickle.loads(pickle.dumps(sftp))
    assert clone.get("/home/stow/file.txt") == b"pickled"


# ------------------------------------------------------------------------------------------------------------- paths


def test_cwd_is_home(sftp):
    sftp.put(b"x", "/home/stow/file.txt")
    assert {a.path for a in sftp.ls()} == {"/home/stow/file.txt"}


def test_root_path(server):
    manager = connect(server, path=HOME + "/project")
    manager.put(b"inside", "/file.txt")

    assert manager.root == "/home/stow/project"
    assert os.path.exists(server.local("/home/stow/project/file.txt"))
    assert {a.path for a in manager.ls("/")} == {"/file.txt"}
    assert manager["/file.txt"].path == "/file.txt"
    assert manager.abspath("/file.txt").endswith("/home/stow/project/file.txt")


def test_root_path_cannot_be_escaped(server):
    manager = connect(server, path=HOME + "/project")
    manager.put(b"inside", "/../../escape.txt")

    assert os.path.exists(server.local("/home/stow/project/escape.txt"))
    assert not os.path.exists(server.local("/home/escape.txt"))


# ------------------------------------------------------------------------------------------------------- artefacts


def test_put_bytes_and_identify(sftp, server):
    file = sftp.put(b"hello world", "/home/stow/nested/dir/file.txt")

    assert isinstance(file, stow.File)
    assert file.size == 11
    assert sftp.get("/home/stow/nested/dir/file.txt") == b"hello world"
    assert isinstance(sftp["/home/stow/nested/dir"], stow.Directory)
    assert sftp.exists("/home/stow/nested/dir/file.txt")
    assert not sftp.exists("/home/stow/missing.txt")
    assert "/home/stow/nested" in sftp

    with open(server.local("/home/stow/nested/dir/file.txt"), "rb") as handle:
        assert handle.read() == b"hello world"


def test_put_bytes_overwrites(sftp):
    sftp.put(b"original content", "/home/stow/file.txt")
    sftp.put(b"new", "/home/stow/file.txt")
    assert sftp.get("/home/stow/file.txt") == b"new"


def test_put_bytes_onto_file_path_fails(sftp):
    sftp.put(b"file", "/home/stow/file.txt")
    with pytest.raises(stow.exceptions.ArtefactTypeError):
        sftp.put(b"child", "/home/stow/file.txt/child.txt")


def test_missing_artefact(sftp):
    with pytest.raises(stow.exceptions.ArtefactNotFound):
        sftp["/home/stow/missing.txt"]


def test_touch_and_times(sftp):
    modified = datetime.datetime(2020, 1, 2, 3, 4, 5, tzinfo=datetime.UTC)
    accessed = datetime.datetime(2021, 1, 2, 3, 4, 5, tzinfo=datetime.UTC)

    file = sftp.touch("/home/stow/touched.txt", modified, accessed)
    assert file.modifiedTime == modified
    assert file.accessedTime == accessed
    assert file.size == 0

    newer = datetime.datetime(2022, 1, 1, tzinfo=datetime.UTC)
    sftp.set_artefact_time("/home/stow/touched.txt", newer)
    refreshed = sftp["/home/stow/touched.txt"]
    assert refreshed.modifiedTime == newer
    assert refreshed.accessedTime == accessed


def test_mkdir(sftp):
    directory = sftp.mkdir("/home/stow/made/here")
    assert isinstance(directory, stow.Directory)
    assert sftp["/home/stow/made/here"].isEmpty()


def test_digest(sftp):
    content = os.urandom(3 * 1024 * 1024 + 7)
    sftp.put(content, "/home/stow/file.bin")
    file = sftp["/home/stow/file.bin"]

    assert file.digest(stow.HashingAlgorithm.MD5) == hashlib.md5(content).hexdigest()
    assert file.digest(stow.HashingAlgorithm.SHA1) == hashlib.sha1(content).hexdigest()
    assert (
        file.digest(stow.HashingAlgorithm.SHA256) == hashlib.sha256(content).hexdigest()
    )


def test_tags_and_metadata_unsupported(sftp):
    sftp.put(b"x", "/home/stow/file.txt")
    with pytest.raises(NotImplementedError):
        sftp.get_metadata("/home/stow/file.txt")
    with pytest.raises(NotImplementedError):
        sftp.get_tags("/home/stow/file.txt")


def test_symlinks(sftp, server):
    sftp.put(b"target", "/home/stow/target.txt")
    try:
        sftp.mklink("/home/stow/target.txt", "/home/stow/link.txt")
    except stow.exceptions.OperationNotPermitted:
        pytest.skip("Server can't create symlinks (Windows without developer mode)")
    except OSError:
        pytest.skip("Server can't create symlinks (Windows without developer mode)")

    assert sftp.islink("/home/stow/link.txt")
    assert not sftp.islink("/home/stow/target.txt")
    assert sftp.get("/home/stow/link.txt") == b"target"

    sftp.rm("/home/stow/link.txt")
    assert sftp.exists("/home/stow/target.txt")


# ------------------------------------------------------------------------------------------------------------ listing


def test_ls(sftp, local):
    sftp.put(str(local), "/home/stow/data")

    assert {a.path for a in sftp.ls("/home/stow/data")} == {
        "/home/stow/data/a.txt",
        "/home/stow/data/sub",
        "/home/stow/data/empty",
    }

    recursive = {a.path: a for a in sftp.ls("/home/stow/data", recursive=True)}
    assert len(recursive) == 3 + 12 + 1
    assert isinstance(recursive["/home/stow/data/sub/deeper"], stow.Directory)
    assert recursive["/home/stow/data/sub/deeper/c.txt"].size == 30


def test_ls_file_fails(sftp):
    sftp.put(b"x", "/home/stow/file.txt")
    with pytest.raises(TypeError):
        sftp.ls("/home/stow/file.txt")


# ---------------------------------------------------------------------------------------------------------- transfers


def test_put_and_get_file(sftp, local, tmp_path):
    os.utime(local / "a.txt", (1_600_000_000, 1_500_000_000))

    remote = sftp.put(str(local / "a.txt"), "/home/stow/upload/a.txt")
    assert remote.size == 10
    assert remote.modifiedTime.timestamp() == 1_500_000_000

    destination = tmp_path / "download" / "a.txt"
    sftp.get("/home/stow/upload/a.txt", str(destination))
    assert destination.read_bytes() == b"a" * 10
    assert os.stat(destination).st_mtime == 1_500_000_000


def test_put_and_get_directory(sftp, local, tmp_path, server):
    sftp.put(str(local), "/home/stow/data")
    assert tree(server.local("/home/stow/data")) == tree(local)

    destination = tmp_path / "download"
    sftp.get("/home/stow/data", str(destination))
    assert tree(destination) == tree(local)


def test_put_directory_overwrite(sftp, local, server):
    sftp.put(b"stale", "/home/stow/data/stale.txt")

    with pytest.raises(stow.exceptions.OperationNotPermitted):
        sftp.put(str(local), "/home/stow/data")

    sftp.put(str(local), "/home/stow/data", overwrite=True)
    assert tree(server.local("/home/stow/data")) == tree(local)


def test_async_transfers_with_few_sessions(server, local, tmp_path):
    """Transfers fan out over a bounded session pool - more files than sessions must not deadlock"""
    manager = connect(server, max_sessions=2)

    async def run():
        await manager.aput(str(local), "/home/stow/data")
        await manager.aget("/home/stow/data", str(tmp_path / "download"))
        await manager.acp("/home/stow/data", "/home/stow/copy")

    asyncio.run(asyncio.wait_for(run(), 60))

    assert tree(tmp_path / "download") == tree(local)
    assert tree(server.local("/home/stow/copy")) == tree(local)


def test_cp_single_session(server, local):
    """A copy within one manager reads and writes on one session - this deadlocked with a pool of one"""
    manager = connect(server, max_sessions=1)
    manager.put(str(local), "/home/stow/data")

    manager.cp("/home/stow/data", "/home/stow/copy")
    manager.cp("/home/stow/data/a.txt", "/home/stow/a-copy.txt")

    assert tree(server.local("/home/stow/copy")) == tree(local)
    assert manager.get("/home/stow/a-copy.txt") == b"a" * 10


def test_cp_between_hosts(sftp, local, tmp_path):
    other_server = LocalSFTPServer(str(tmp_path / "other"))
    try:
        other = connect(other_server)
        sftp.put(str(local), "/home/stow/data")

        other.cp(sftp["/home/stow/data"], "/home/stow/received")
        assert tree(other_server.local("/home/stow/received")) == tree(local)

        other.mv(sftp["/home/stow/data/a.txt"], "/home/stow/moved.txt")
        assert other.get("/home/stow/moved.txt") == b"a" * 10
        assert not sftp.exists("/home/stow/data/a.txt")

    finally:
        other_server.close()


@pytest.mark.parametrize("posix_rename", [True, False])
def test_mv(tmp_path, local, posix_rename):
    server = LocalSFTPServer(str(tmp_path / "remote"), posix_rename=posix_rename)
    try:
        sftp = connect(server)
        sftp.put(str(local), "/home/stow/data")
        sftp.put(b"existing", "/home/stow/existing.txt")

        # Directory into a new parent
        sftp.mv("/home/stow/data", "/home/stow/moved/data")
        assert not sftp.exists("/home/stow/data")
        assert tree(server.local("/home/stow/moved/data")) == tree(local)

        # File onto an existing file
        sftp.mv("/home/stow/moved/data/a.txt", "/home/stow/existing.txt")
        assert sftp.get("/home/stow/existing.txt") == b"a" * 10
        assert not sftp.exists("/home/stow/moved/data/a.txt")

    finally:
        server.close()


def test_mv_from_local(sftp, local):
    sftp.mv(stow.artefact(str(local / "a.txt")), "/home/stow/a.txt")
    assert sftp.get("/home/stow/a.txt") == b"a" * 10
    assert not (local / "a.txt").exists()


def test_rm(sftp, local, server):
    sftp.put(str(local), "/home/stow/data")
    sftp.rm("/home/stow/data/a.txt")
    assert not sftp.exists("/home/stow/data/a.txt")

    with pytest.raises(stow.exceptions.OperationNotPermitted):
        sftp.rm("/home/stow/data")

    sftp.rm("/home/stow/data/empty")
    sftp.rm("/home/stow/data", recursive=True)
    assert not os.path.exists(server.local("/home/stow/data"))


def test_rm_root_refused(server):
    manager = connect(server)
    with pytest.raises(stow.exceptions.OperationNotPermitted):
        manager.rm("/", recursive=True)


def test_open_and_localise(sftp):
    with sftp.open("/home/stow/opened.txt", "w") as handle:
        handle.write("written remotely")

    with sftp.open("/home/stow/opened.txt") as handle:
        assert handle.read() == "written remotely"

    with sftp.localise("/home/stow/opened.txt") as path, open(path, "a") as handle:
        handle.write(" and appended")

    assert sftp.get("/home/stow/opened.txt") == b"written remotely and appended"


def test_sync(sftp, local, server):
    # A plain path destination is on this manager - it doesn't exist yet so the whole source is put
    sftp.sync(stow.artefact(str(local)), "/home/stow/data")
    destination = "/home/stow/data"

    def files(path):
        return {k: v for k, v in tree(path).items() if v is not None}

    assert files(server.local("/home/stow/data")) == files(local)

    (local / "a.txt").write_bytes(b"changed")
    os.utime(local / "a.txt", (2_000_000_000, 2_000_000_000))
    sftp.sync(stow.artefact(str(local)), destination)
    assert sftp.get("/home/stow/data/a.txt") == b"changed"


# ---------------------------------------------------------------------------------------------------------- stateless


def test_stateless_url(server, local):
    url = (
        f"{MANAGER.__name__.lower()}://{USERNAME}:{PASSWORD}@127.0.0.1:{server.port}/home/stow/data"
        "?host_key_policy=auto_add&allow_agent=false&look_for_keys=false"
    )

    stow.put(str(local), url)
    assert tree(server.local("/home/stow/data")) == tree(local)

    file_url = url.replace("/home/stow/data", "/home/stow/data/sub/b.txt")
    assert stow.get(file_url) == b"b" * 20

    parsed = stow.parseURL(file_url)
    assert type(parsed.manager) is MANAGER
    assert parsed.relpath == "/home/stow/data/sub/b.txt"
