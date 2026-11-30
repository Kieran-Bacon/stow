"""Test what the SSH manager adds over SFTP - server side commands, quoting and falling back to SFTP.

Behaviour shared with the SFTP manager is tested for both in test_sftp.py.
"""

import asyncio
import binascii
import hashlib
import logging
import os

import pytest

import stow
from stow.managers.ssh import SSH

from .sftp_server import HOME, PASSWORD, USERNAME, LocalSFTPServer

# Shell metacharacters that would run commands if a path weren't quoted (all valid in Windows filenames too, as the
# test server is backed by the local disk)
NASTY = "it's a; touch PWNED $(touch PWNED) `touch PWNED` & ~ -rf {x}.txt"


def connect(server: LocalSFTPServer, **kwargs) -> SSH:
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
    return SSH("127.0.0.1", **options)


@pytest.fixture
def server(tmp_path):
    server = LocalSFTPServer(str(tmp_path / "remote"))
    yield server
    server.close()


@pytest.fixture
def ssh(server):
    return connect(server)


def tools(server: LocalSFTPServer) -> list[str]:
    return [command[0] for command in server.commands]


def populate(ssh: SSH, root: str):
    ssh.put(b"a" * 10, f"{root}/a.txt")
    ssh.put(b"b" * 20, f"{root}/sub/b.txt")
    ssh.put(b"c" * 30, f"{root}/sub/deeper/{NASTY}")


def test_protocol(ssh, server):
    assert ssh.protocol == "ssh"
    assert repr(ssh) == f"<Manager(SSH): stow@127.0.0.1:{server.port}>"
    assert ssh.abspath("/x").startswith("ssh://")


def test_cp_runs_on_server(ssh, server):
    populate(ssh, f"{HOME}/data")
    server.commands.clear()

    ssh.cp(f"{HOME}/data", f"{HOME}/copy/of/data")
    ssh.cp(f"{HOME}/data/sub/deeper/{NASTY}", f"{HOME}/{NASTY}")

    assert server.commands == [
        ["cp", "-pR", "--", f"{HOME}/data", f"{HOME}/copy/of/data"],
        ["cp", "-pR", "--", f"{HOME}/data/sub/deeper/{NASTY}", f"{HOME}/{NASTY}"],
    ]
    assert ssh.get(f"{HOME}/copy/of/data/sub/deeper/{NASTY}") == b"c" * 30
    assert ssh.get(f"{HOME}/{NASTY}") == b"c" * 30
    assert not os.path.exists(server.local(f"{HOME}/PWNED"))


def test_acp_runs_on_server(ssh, server):
    populate(ssh, f"{HOME}/data")
    server.commands.clear()

    asyncio.run(ssh.acp(f"{HOME}/data", f"{HOME}/copy"))

    assert tools(server) == ["cp"]
    assert ssh.get(f"{HOME}/copy/sub/b.txt") == b"b" * 20


def test_cp_with_new_times_streams(ssh, server):
    """cp can't set new times on every copied file - so the copy is streamed over SFTP"""
    populate(ssh, f"{HOME}/data")
    server.commands.clear()

    ssh.cp(f"{HOME}/data", f"{HOME}/copy", modified_time=1_500_000_000)

    assert "cp" not in tools(server)
    assert ssh[f"{HOME}/copy/sub/b.txt"].modifiedTime.timestamp() == 1_500_000_000


def test_cp_overwrites_file(ssh):
    ssh.put(b"new", f"{HOME}/new.txt")
    ssh.put(b"old content", f"{HOME}/existing.txt")

    ssh.cp(f"{HOME}/new.txt", f"{HOME}/existing.txt")
    assert ssh.get(f"{HOME}/existing.txt") == b"new"


def test_rm_runs_on_server_in_batches(ssh, server, monkeypatch):
    monkeypatch.setattr(SSH, "_RM_BATCH_SIZE", 2)
    populate(ssh, f"{HOME}/data")
    for i in range(3):
        ssh.put(b"x", f"{HOME}/file-{i}.txt")
    server.commands.clear()

    ssh.rm(f"{HOME}/data", recursive=True)
    ssh.rm([f"{HOME}/file-{i}.txt" for i in range(3)])

    assert server.commands == [
        ["rm", "-rf", "--", f"{HOME}/data"],
        ["rm", "-rf", "--", f"{HOME}/file-0.txt", f"{HOME}/file-1.txt"],
        ["rm", "-rf", "--", f"{HOME}/file-2.txt"],
    ]
    assert ssh.ls(HOME) == set()


def test_rm_quotes_paths(ssh, server):
    ssh.put(b"keep", f"{HOME}/keep.txt")
    ssh.put(b"nasty", f"{HOME}/{NASTY}")

    ssh.rm(f"{HOME}/{NASTY}")

    assert {a.basename for a in ssh.ls(HOME)} == {"keep.txt"}
    assert not os.path.exists(server.local(f"{HOME}/PWNED"))


def test_digest_runs_on_server(ssh, server):
    content = os.urandom(4096)
    ssh.put(content, f"{HOME}/{NASTY}")
    file = ssh[f"{HOME}/{NASTY}"]
    server.commands.clear()

    assert file.digest(stow.HashingAlgorithm.MD5) == hashlib.md5(content).hexdigest()
    assert (
        file.digest(stow.HashingAlgorithm.SHA256) == hashlib.sha256(content).hexdigest()
    )
    assert tools(server) == ["md5sum", "sha256sum"]

    # No standard tool for CRC32 - computed over SFTP
    crc = hex(binascii.crc32(content) & 0xFFFFFFFF)
    assert file.digest(stow.HashingAlgorithm.CRC32) == crc
    assert tools(server) == ["md5sum", "sha256sum"]


def test_commands_not_permitted_falls_back(tmp_path, caplog):
    """An SFTP-only account can't run commands - everything still works over SFTP"""
    server = LocalSFTPServer(str(tmp_path / "remote"), allow_exec=False)
    try:
        ssh = connect(server)
        populate(ssh, f"{HOME}/data")

        with caplog.at_level(logging.WARNING, logger="stow.managers.ssh"):
            ssh.cp(f"{HOME}/data", f"{HOME}/copy")
            ssh.cp(f"{HOME}/data/a.txt", f"{HOME}/a.txt")

        assert ssh.get(f"{HOME}/copy/sub/deeper/{NASTY}") == b"c" * 30
        assert ssh.get(f"{HOME}/a.txt") == b"a" * 10
        assert (
            ssh[f"{HOME}/a.txt"].digest(stow.HashingAlgorithm.MD5)
            == hashlib.md5(b"a" * 10).hexdigest()
        )

        ssh.rm(f"{HOME}/copy", recursive=True)
        assert not ssh.exists(f"{HOME}/copy")

        # Only discovered (and warned about) once
        assert len([r for r in caplog.records if "does not permit" in r.message]) == 1
        assert server.commands == []

    finally:
        server.close()


def test_missing_tool_falls_back(tmp_path):
    server = LocalSFTPServer(str(tmp_path / "remote"), tools={"rm"})
    try:
        ssh = connect(server)
        populate(ssh, f"{HOME}/data")

        ssh.cp(f"{HOME}/data", f"{HOME}/copy")
        ssh.cp(f"{HOME}/data", f"{HOME}/copy-again")
        ssh.rm(f"{HOME}/data", recursive=True)

        assert ssh.get(f"{HOME}/copy-again/sub/b.txt") == b"b" * 20
        assert not ssh.exists(f"{HOME}/data")
        # cp was tried once, then remembered as missing - rm still ran on the server
        assert tools(server) == ["cp", "rm"]

    finally:
        server.close()


def test_shell_commands_disabled(server):
    ssh = connect(server, shell_commands=False)
    populate(ssh, f"{HOME}/data")

    ssh.cp(f"{HOME}/data", f"{HOME}/copy")
    ssh.rm(f"{HOME}/data", recursive=True)

    assert server.commands == []
    assert ssh.config["shell_commands"] is False
    assert ssh.get(f"{HOME}/copy/a.txt") == b"a" * 10


def test_url(server):
    url = (
        f"ssh://{USERNAME}:{PASSWORD}@127.0.0.1:{server.port}{HOME}/file.txt"
        "?host_key_policy=auto_add&allow_agent=false&look_for_keys=false&shell_commands=false"
    )
    stow.put(b"over ssh", url)

    parsed = stow.parseURL(url)
    assert type(parsed.manager) is SSH
    assert parsed.manager.config["shell_commands"] is False
    assert stow.get(url) == b"over ssh"


def test_cli_options_dont_clash():
    from click.testing import CliRunner

    from stow.cli import cli

    result = CliRunner().invoke(cli, ["--help"])
    assert result.exit_code == 0, result.output
    assert "--ssh-host" in result.output
    assert "--sftp-host" in result.output
