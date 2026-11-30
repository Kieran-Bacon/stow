"""A minimal in-process SFTP server for testing the SFTP manager - serves a local directory over paramiko"""

from __future__ import annotations

import hashlib
import os
import posixpath
import shlex
import shutil
import socket
import threading

import paramiko
from paramiko.sftp import SFTP_OK, SFTP_OP_UNSUPPORTED
from paramiko.sftp_server import SFTPServer

USERNAME = "stow"
PASSWORD = "password"
HOME = "/home/stow"

_HOST_KEY: paramiko.RSAKey | None = None


def host_key() -> paramiko.RSAKey:
    global _HOST_KEY
    if _HOST_KEY is None:
        _HOST_KEY = paramiko.RSAKey.generate(2048)
    return _HOST_KEY


class _Server(paramiko.ServerInterface):
    def __init__(self, server: LocalSFTPServer):
        self._server = server

    def check_channel_exec_request(self, channel, command):
        if not self._server.allow_exec:
            return False
        # paramiko acknowledges the request after this returns - run the command just after, or the channel can close
        # before the client sees the acknowledgement
        timer = threading.Timer(
            0.05, self._server.execute, args=(channel, command.decode())
        )
        timer.daemon = True
        timer.start()
        return True

    def check_auth_password(self, username, password):
        if username == USERNAME and password == PASSWORD:
            return paramiko.AUTH_SUCCESSFUL
        return paramiko.AUTH_FAILED

    def get_allowed_auths(self, username):
        return "password"

    def check_channel_request(self, kind, chanid):
        if kind == "session":
            return paramiko.OPEN_SUCCEEDED
        return paramiko.OPEN_FAILED_ADMINISTRATIVELY_PROHIBITED


class _Handle(paramiko.SFTPHandle):
    def stat(self):
        try:
            return paramiko.SFTPAttributes.from_stat(os.fstat(self.readfile.fileno()))
        except OSError as e:
            return SFTPServer.convert_errno(e.errno)

    def chattr(self, attr):
        try:
            SFTPServer.set_file_attr(self.filename, attr)
            return SFTP_OK
        except OSError as e:
            return SFTPServer.convert_errno(e.errno)


def _sftpInterface(server: LocalSFTPServer) -> type[paramiko.SFTPServerInterface]:
    class Interface(paramiko.SFTPServerInterface):
        def _local(self, path: str) -> str:
            path = posixpath.normpath(posixpath.join(HOME, path))
            return os.path.join(server.root, *[p for p in path.split("/") if p])

        def canonicalize(self, path):
            return posixpath.normpath(posixpath.join(HOME, path))

        def list_folder(self, path):
            local = self._local(path)
            try:
                out = []
                for name in os.listdir(local):
                    attr = paramiko.SFTPAttributes.from_stat(
                        os.lstat(os.path.join(local, name))
                    )
                    attr.filename = name
                    out.append(attr)
                return out
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)

        def stat(self, path):
            try:
                return paramiko.SFTPAttributes.from_stat(os.stat(self._local(path)))
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)

        def lstat(self, path):
            try:
                return paramiko.SFTPAttributes.from_stat(os.lstat(self._local(path)))
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)

        def open(self, path, flags, attr):
            local = self._local(path)
            try:
                flags |= getattr(os, "O_BINARY", 0)
                mode = getattr(attr, "st_mode", None)
                fd = os.open(local, flags, mode if mode is not None else 0o666)
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)

            if (flags & os.O_CREAT) and (attr is not None):
                attr._flags &= ~attr.FLAG_PERMISSIONS
                SFTPServer.set_file_attr(local, attr)

            if flags & os.O_WRONLY:
                fstr = "ab" if flags & os.O_APPEND else "wb"
            elif flags & os.O_RDWR:
                fstr = "a+b" if flags & os.O_APPEND else "r+b"
            else:
                fstr = "rb"

            handle = _Handle(flags)
            handle.filename = local
            handle.readfile = handle.writefile = os.fdopen(fd, fstr)
            return handle

        def remove(self, path):
            try:
                os.remove(self._local(path))
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)
            return SFTP_OK

        def rename(self, oldpath, newpath):
            new = self._local(newpath)
            if os.path.exists(new):
                return paramiko.sftp.SFTP_FAILURE
            try:
                os.rename(self._local(oldpath), new)
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)
            return SFTP_OK

        def posix_rename(self, oldpath, newpath):
            if not server.posix_rename:
                return SFTP_OP_UNSUPPORTED
            try:
                os.replace(self._local(oldpath), self._local(newpath))
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)
            return SFTP_OK

        def mkdir(self, path, attr):
            local = self._local(path)
            try:
                os.mkdir(local)
                if attr is not None:
                    SFTPServer.set_file_attr(local, attr)
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)
            return SFTP_OK

        def rmdir(self, path):
            try:
                os.rmdir(self._local(path))
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)
            return SFTP_OK

        def chattr(self, path, attr):
            try:
                SFTPServer.set_file_attr(self._local(path), attr)
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)
            return SFTP_OK

        def symlink(self, target_path, path):
            try:
                os.symlink(self._local(target_path), self._local(path))
            except OSError as e:
                return SFTPServer.convert_errno(e.errno)
            return SFTP_OK

    return Interface


class LocalSFTPServer:
    """Serve `root` over SFTP on a localhost port - the remote path "/x" is `root/x`"""

    def __init__(
        self,
        root: str,
        *,
        posix_rename: bool = True,
        allow_exec: bool = True,
        tools: set[str] | None = None,
    ):
        self.root = root
        self.posix_rename = posix_rename
        self.allow_exec = allow_exec
        self.tools = tools if tools is not None else set(self._TOOLS)
        self.commands: list[list[str]] = []
        os.makedirs(os.path.join(root, *HOME.strip("/").split("/")), exist_ok=True)

        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._socket.bind(("127.0.0.1", 0))
        self._socket.listen(16)
        self.port = self._socket.getsockname()[1]

        self.transports: list[paramiko.Transport] = []
        self._closed = False
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def local(self, remotePath: str) -> str:
        return os.path.join(self.root, *[p for p in remotePath.split("/") if p])

    def _serve(self):
        while not self._closed:
            try:
                connection, _ = self._socket.accept()
            except OSError:
                return

            transport = paramiko.Transport(connection)
            transport.add_server_key(host_key())
            transport.set_subsystem_handler("sftp", SFTPServer, _sftpInterface(self))
            transport.start_server(server=_Server(self))
            self.transports.append(transport)

    # ---------------------------------------------------------------------------- a tiny emulated POSIX shell

    _TOOLS = {"cp", "rm", "md5sum", "sha1sum", "sha256sum"}

    def execute(self, channel: paramiko.Channel, command: str):
        """Run an exec request - emulating the few commands the SSH manager uses, with real shell word splitting"""
        try:
            args = shlex.split(command)
            self.commands.append(args)
            status, out, err = self._shell(args)
        except Exception as error:  # noqa: BLE001
            status, out, err = 1, b"", f"sh: {error}\n".encode()

        if out:
            channel.sendall(out)
        if err:
            channel.sendall_stderr(err)
        channel.send_exit_status(status)
        channel.close()

    def _shell(self, args: list[str]) -> tuple[int, bytes, bytes]:
        tool, *rest = args
        if tool not in self.tools:
            return 127, b"", f"sh: {tool}: not found\n".encode()

        # Options come before "--" - everything after is an operand
        options, operands = rest[: rest.index("--")], rest[rest.index("--") + 1 :]
        paths = [self.local(operand) for operand in operands]

        if tool == "cp":
            assert options == ["-pR"], options
            source, destination = paths
            if not os.path.exists(source):
                return 1, b"", f"cp: cannot stat '{operands[0]}'\n".encode()
            if os.path.isdir(source):
                shutil.copytree(source, destination, copy_function=shutil.copy2)
            else:
                shutil.copy2(source, destination)
            return 0, b"", b""

        if tool == "rm":
            assert options == ["-rf"], options
            for path in paths:
                if os.path.isdir(path) and not os.path.islink(path):
                    shutil.rmtree(path)
                elif os.path.lexists(path):
                    os.remove(path)
            return 0, b"", b""

        algorithm = tool.removesuffix("sum")
        (path,) = paths
        if not os.path.exists(path):
            return (
                1,
                b"",
                f"{tool}: {operands[0]}: No such file or directory\n".encode(),
            )
        with open(path, "rb") as handle:
            digest = hashlib.new(algorithm, handle.read()).hexdigest()
        return 0, f"{digest}  {operands[0]}\n".encode(), b""

    def drop_connections(self):
        """Simulate the network dropping every open connection"""
        for transport in self.transports:
            transport.close()

    def close(self):
        self._closed = True
        self._socket.close()
        self.drop_connections()
