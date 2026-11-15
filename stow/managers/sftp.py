"""Manage the filesystem of a remote machine over SFTP (the SSH file transfer protocol)"""

from __future__ import annotations

import binascii
import contextlib
import datetime
import hashlib
import logging
import os
import posixpath
import queue
import stat
import threading
import urllib.parse
from collections.abc import Callable, Generator, Iterator
from typing import Any, Literal

import paramiko

from .. import exceptions
from ..artefacts import Artefact, ArtefactType, Directory, File, PartialArtefact
from ..callbacks import AbstractCallback
from ..manager import AbstractCommandLineConfig, LocalManager, RemoteManager
from ..runtime import TaskPool, get_runtime
from ..types import HashingAlgorithm, TimestampLike

log = logging.getLogger(__name__)

HostKeyPolicy = Literal["reject", "warn", "auto_add"]

_HOST_KEY_POLICIES: dict[str, type[paramiko.MissingHostKeyPolicy]] = {
    "reject": paramiko.RejectPolicy,
    "warn": paramiko.WarningPolicy,
    "auto_add": paramiko.AutoAddPolicy,
}

_DEFAULT_PORT = 22
_CHUNK_SIZE = 1024 * 1024


def _toDatetime(timestamp: float | None) -> datetime.datetime | None:
    if timestamp is None:
        return None
    return datetime.datetime.fromtimestamp(timestamp, tz=datetime.UTC)


def _progress(
    callback: AbstractCallback, path: str, size: int | None
) -> Callable[[int, int], None]:
    """Adapt a stow byte transfer callback (bytes since last call) to paramiko's (bytes so far, total)"""
    transfer = callback.get_bytes_transfer(path, size)
    sent = 0

    def progress(transferred: int, _total: int):
        nonlocal sent
        transfer(transferred - sent)
        sent = transferred

    return progress


class SFTP(RemoteManager):
    """Manage the filesystem of a remote machine over SFTP, the file transfer subsystem of SSH.

    Connection details not given are read from your OpenSSH config (`~/.ssh/config`) for the host, so a configured
    host alias can be used as the `host`. Authentication tries, in order: `pkey`, `key_filename`, the SSH agent, keys
    found in `~/.ssh`, then `password`.

    Host keys are checked against your `known_hosts` file. By default an unknown host is rejected - pass
    `host_key_policy="auto_add"` to trust it on first use (for the life of the manager).

    Args:
        host: The hostname, IP address or ssh config alias of the remote machine
        path: A directory on the remote machine that manager paths are relative to. By default manager paths are the
            remote machine's absolute paths
        port: The port the SSH server listens on (default 22)
        username: The user to log in as (defaults to the ssh config user, then the local user)
        password: The user's password - also used to unlock `key_filename` if `passphrase` isn't given
        key_filename: Path, or list of paths, to private keys to authenticate with
        passphrase: The passphrase for the private key
        pkey: A loaded `paramiko.PKey` to authenticate with (not included in the manager's config)
        allow_agent: Whether to try keys held by a running SSH agent
        look_for_keys: Whether to try the default keys in `~/.ssh`
        known_hosts: An additional known hosts file to verify the server's host key against
        host_key_policy: What to do when the server's host key is unknown: "reject", "warn" or "auto_add"
        timeout: Seconds to wait when connecting and for each SFTP request
        max_sessions: The most SFTP sessions to open at once over the connection. Transfers run in parallel across
            them. OpenSSH allows 10 sessions per connection by default (`MaxSessions`)
        ssh_config: Path to an ssh config file to read instead of `~/.ssh/config`. Pass `False` to not read one
    """

    SEPARATOR = "/"
    SAFE_FILE_OVERWRITE = True
    SAFE_DIRECTORY_OVERWRITE = False

    def __init__(
        self,
        host: str,
        path: str = "",
        *,
        port: int | None = None,
        username: str | None = None,
        password: str | None = None,
        key_filename: str | list[str] | None = None,
        passphrase: str | None = None,
        pkey: paramiko.PKey | None = None,
        allow_agent: bool = True,
        look_for_keys: bool = True,
        known_hosts: str | None = None,
        host_key_policy: HostKeyPolicy = "reject",
        timeout: float = 30.0,
        max_sessions: int = 8,
        ssh_config: str | Literal[False] | None = None,
    ):
        if host_key_policy not in _HOST_KEY_POLICIES:
            raise ValueError(
                f"host_key_policy must be one of {list(_HOST_KEY_POLICIES)} not {host_key_policy!r}"
            )
        if max_sessions < 1:
            raise ValueError(f"max_sessions must be >= 1, got {max_sessions}")

        # The config records how the manager was created so it can be recreated (connect cache, pickling)
        self._config: dict[str, Any] = {"host": host}
        for key, value, default in (
            ("path", path, ""),
            ("port", port, None),
            ("username", username, None),
            ("password", password, None),
            ("key_filename", key_filename, None),
            ("passphrase", passphrase, None),
            ("allow_agent", allow_agent, True),
            ("look_for_keys", look_for_keys, True),
            ("known_hosts", known_hosts, None),
            ("host_key_policy", host_key_policy, "reject"),
            ("timeout", timeout, 30.0),
            ("max_sessions", max_sessions, 8),
            ("ssh_config", ssh_config, None),
        ):
            if value != default:
                self._config[key] = value

        # Fill in what wasn't given from the user's ssh config
        hostConfig = self._lookupSSHConfig(host, ssh_config)
        proxyCommand = hostConfig.get("proxycommand")

        self._host = hostConfig.get("hostname", host)
        self._port = int(port or hostConfig.get("port") or _DEFAULT_PORT)
        self._username = username or hostConfig.get("user")
        self._password = password
        self._keyFilename = key_filename or hostConfig.get("identityfile")
        self._passphrase = passphrase
        self._pkey = pkey
        self._allowAgent = allow_agent
        self._lookForKeys = look_for_keys
        self._knownHosts = known_hosts or hostConfig.get("userknownhostsfile")
        self._hostKeyPolicy = host_key_policy
        self._timeout = timeout
        self._proxyCommand = proxyCommand
        self._maxSessions = max_sessions

        # Normalise the root - "" means manager paths are the remote absolute paths
        self._path = (
            posixpath.normpath("/" + path.replace("\\", "/").lstrip("/")).rstrip("/")
            if path.strip("/\\")
            else ""
        )

        # Connection state - a single SSH connection carrying a bounded pool of SFTP sessions
        self._lock = threading.Lock()
        self._client: paramiko.SSHClient | None = None
        self._sessions: queue.LifoQueue[paramiko.SFTPClient] = queue.LifoQueue()
        self._sessionSlots = threading.BoundedSemaphore(max_sessions)
        self._home: str | None = None

        self._connect()

        super().__init__()

    def __repr__(self):
        return f"<Manager({type(self).__name__}): {self._netloc()}{self._path}>"

    # ---------------------------------------------------------------------------------------------------- connection

    @staticmethod
    def _lookupSSHConfig(
        host: str, ssh_config: str | Literal[False] | None
    ) -> dict[str, Any]:
        if ssh_config is False:
            return {}

        path = ssh_config or os.path.expanduser(os.path.join("~", ".ssh", "config"))
        if not os.path.exists(path):
            if ssh_config:
                raise FileNotFoundError(f"ssh config not found: {ssh_config}")
            return {}

        config = paramiko.SSHConfig.from_path(path).lookup(host)
        if "userknownhostsfile" in config:
            config["userknownhostsfile"] = os.path.expanduser(
                config["userknownhostsfile"].split()[0]
            )
        return config

    def _connect(self) -> paramiko.SSHClient:
        """Open the SSH connection - discarding any previous connection and its sessions"""

        client = paramiko.SSHClient()
        client.load_system_host_keys()
        if self._knownHosts and os.path.exists(self._knownHosts):
            client.load_host_keys(self._knownHosts)
        client.set_missing_host_key_policy(_HOST_KEY_POLICIES[self._hostKeyPolicy]())

        log.debug("connecting to %s", self._netloc())
        client.connect(
            hostname=self._host,
            port=self._port,
            username=self._username,
            password=self._password,
            pkey=self._pkey,
            key_filename=self._keyFilename,
            passphrase=self._passphrase,
            allow_agent=self._allowAgent,
            look_for_keys=self._lookForKeys,
            timeout=self._timeout,
            banner_timeout=self._timeout,
            auth_timeout=self._timeout,
            sock=paramiko.ProxyCommand(self._proxyCommand)
            if self._proxyCommand
            else None,
        )

        transport = client.get_transport()
        if transport is not None:
            transport.set_keepalive(30)

        previous, self._client = self._client, client
        self._drainSessions()
        if previous is not None:
            previous.close()

        return client

    def _drainSessions(self):
        while True:
            try:
                self._sessions.get_nowait().close()
            except queue.Empty:
                break

    def _transport(self) -> paramiko.Transport:
        """The active transport - reconnecting if the connection has dropped"""
        with self._lock:
            transport = self._client.get_transport() if self._client else None
            if transport is None or not transport.is_active():
                log.info("connection to %s was lost - reconnecting", self._netloc())
                transport = self._connect().get_transport()
                assert transport is not None
            return transport

    @contextlib.contextmanager
    def _sessionPair(
        self, sourceManager: SFTP
    ) -> Iterator[tuple[paramiko.SFTPClient, paramiko.SFTPClient]]:
        """Borrow a (source, destination) session pair for a copy from `sourceManager` onto this manager"""

        if sourceManager is self:
            # One session can hold both handles - borrowing two from one pool could deadlock it
            with self._session() as sftp:
                yield sftp, sftp
            return

        # Always borrow in the same order so opposing copies between two hosts can't deadlock
        first, second = sorted((sourceManager, self), key=id)
        with first._session() as firstSftp, second._session() as secondSftp:
            yield (
                (firstSftp, secondSftp)
                if first is sourceManager
                else (secondSftp, firstSftp)
            )

    @contextlib.contextmanager
    def _session(self) -> Iterator[paramiko.SFTPClient]:
        """Borrow an SFTP session. Never borrow a second session while holding one - it can deadlock the pool."""

        self._sessionSlots.acquire()
        try:
            transport = self._transport()

            sftp = None
            while sftp is None:
                try:
                    candidate = self._sessions.get_nowait()
                except queue.Empty:
                    sftp = paramiko.SFTPClient.from_transport(transport)
                    if sftp is None:  # pragma: no cover
                        raise exceptions.OperationNotPermitted(
                            f"Could not open an SFTP session on {self._netloc()}"
                        ) from None
                    sftp.get_channel().settimeout(self._timeout)
                    break

                channel = candidate.get_channel()
                if channel.get_transport() is transport and not channel.closed:
                    sftp = candidate
                else:
                    candidate.close()

            healthy = True
            try:
                yield sftp
            except BaseException as error:
                # A failed request leaves the session usable - a broken or stalled connection does not
                healthy = not isinstance(
                    error, (EOFError, TimeoutError, paramiko.SSHException)
                )
                raise
            finally:
                if healthy and not sftp.get_channel().closed:
                    self._sessions.put(sftp)
                else:
                    sftp.close()

        finally:
            self._sessionSlots.release()

    def close(self):
        """Close the connection to the remote machine. It will reopen if the manager is used again."""
        with self._lock:
            self._drainSessions()
            if self._client is not None:
                self._client.close()
                self._client = None

    # ---------------------------------------------------------------------------------------------------------- paths

    def _netloc(self) -> str:
        netloc = self._host if ":" not in self._host else f"[{self._host}]"
        if self._username:
            netloc = f"{urllib.parse.quote(self._username, safe='')}@{netloc}"
        if self._port != _DEFAULT_PORT:
            netloc += f":{self._port}"
        return netloc

    def _remotePath(self, managerPath: str) -> str:
        """Convert a manager path into the absolute path on the remote machine"""
        # Normalise against "/" first so ".." can't climb out of the manager's root
        path = posixpath.normpath("/" + managerPath.replace("\\", "/").lstrip("/"))
        return self._path + path if self._path and path != "/" else (self._path or path)

    def _managerPath(self, remotePath: str) -> str:
        """Convert an absolute remote path into a manager path"""
        if not self._path:
            return remotePath
        return remotePath.removeprefix(self._path) or "/"

    def _abspath(self, managerPath: str) -> str:
        return urllib.parse.urlunparse(
            (
                self.protocol,
                self._netloc(),
                urllib.parse.quote(self._remotePath(managerPath)),
                "",
                "",
                "",
            )
        )

    def _cwd(self) -> str:
        if self._path:
            return "/"

        if self._home is None:
            with self._session() as sftp:
                self._home = sftp.normalize(".")
        return self._home

    # ---------------------------------------------------------------------------------------------------- artefacts

    def _statToArtefact(
        self,
        attributes: paramiko.SFTPAttributes,
        managerPath: str,
        *,
        isLink: bool | None = None,
    ) -> ArtefactType:

        modifiedTime = _toDatetime(attributes.st_mtime)
        accessedTime = _toDatetime(attributes.st_atime)

        if stat.S_ISDIR(attributes.st_mode or 0):
            return Directory(
                self,
                managerPath,
                modifiedTime=modifiedTime,
                accessedTime=accessedTime,
                isMount=False,
            )

        return File(
            self,
            managerPath,
            attributes.st_size or 0,
            modifiedTime,  # type: ignore[arg-type]
            accessedTime=accessedTime,
            isLink=isLink,
        )

    @staticmethod
    def _stat(
        sftp: paramiko.SFTPClient, remotePath: str
    ) -> paramiko.SFTPAttributes | None:
        try:
            return sftp.stat(remotePath)
        except FileNotFoundError:
            return None

    def _identifyPath(self, managerPath: str) -> ArtefactType | None:
        remotePath = self._remotePath(managerPath)

        with self._session() as sftp:
            try:
                linkStat = sftp.lstat(remotePath)
            except FileNotFoundError:
                return None

            isLink = stat.S_ISLNK(linkStat.st_mode or 0)
            attributes = (
                (self._stat(sftp, remotePath) or linkStat) if isLink else linkStat
            )

        return self._statToArtefact(
            attributes, self._managerPath(remotePath), isLink=isLink
        )

    def _exists(self, managerPath: str) -> bool:
        with self._session() as sftp:
            return self._stat(sftp, self._remotePath(managerPath)) is not None

    def _isLink(self, file: str) -> bool:
        with self._session() as sftp:
            try:
                return stat.S_ISLNK(sftp.lstat(self._remotePath(file)).st_mode or 0)
            except FileNotFoundError:
                return False

    def _isMount(self, directory: str) -> bool:
        return False

    def _mklink(self, source: str, destination: str, soft: bool = True):
        if not soft:
            raise NotImplementedError("SFTP does not support creating hard links")

        with self._session() as sftp:
            sftp.symlink(self._remotePath(source), self._remotePath(destination))

        return PartialArtefact(self, destination)

    def _set_artefact_time(
        self,
        artefact: Artefact,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
    ) -> tuple[datetime.datetime, datetime.datetime]:

        remotePath = self._remotePath(artefact.path)
        with self._session() as sftp:
            self._setTimes(
                sftp, remotePath, modified_time, accessed_time, default_now=True
            )
            attributes = sftp.stat(remotePath)

        modified, accessed = (
            _toDatetime(attributes.st_mtime),
            _toDatetime(attributes.st_atime),
        )
        artefact._modifiedTime = modified
        artefact._accessedTime = accessed
        return modified, accessed  # type: ignore[return-value]

    @staticmethod
    def _setTimes(
        sftp: paramiko.SFTPClient,
        remotePath: str,
        modified_time: TimestampLike | None,
        accessed_time: TimestampLike | None,
        default_now: bool = False,
    ):
        """Set the times of a remote artefact - a time not given is preserved (or set to now with `default_now`)"""
        if modified_time is None and accessed_time is None:
            if default_now:
                sftp.utime(remotePath, None)
            return

        def toFloat(value):
            return value.timestamp() if hasattr(value, "timestamp") else float(value)

        if modified_time is None or accessed_time is None:
            current = sftp.stat(remotePath)
            modified_time = current.st_mtime if modified_time is None else modified_time
            accessed_time = current.st_atime if accessed_time is None else accessed_time

        sftp.utime(remotePath, (toFloat(accessed_time), toFloat(modified_time)))

    def _get_tags(self, artefact: ArtefactType) -> dict[str, str]:
        raise NotImplementedError("SFTP does not support tags")

    def _set_tags(self, artefact, metadata):
        raise NotImplementedError("SFTP does not support tags")

    def _get_metadata(self, artefact: ArtefactType) -> dict[str, str]:
        raise NotImplementedError("SFTP does not support metadata")

    def _set_metadata(self, artefact, metadata):
        raise NotImplementedError("SFTP does not support metadata")

    def _digest(self, file: File, algorithm: HashingAlgorithm) -> str:

        if algorithm is HashingAlgorithm.CRC32:
            crc = 0
            for chunk in self._iterFile(file.path):
                crc = binascii.crc32(chunk, crc)
            return hex(crc & 0xFFFFFFFF)

        hashers = {
            HashingAlgorithm.MD5: hashlib.md5,
            HashingAlgorithm.SHA1: hashlib.sha1,
            HashingAlgorithm.SHA256: hashlib.sha256,
        }
        if algorithm not in hashers:
            raise NotImplementedError(
                f"{algorithm} hashing is not implemented for SFTP"
            )

        hasher = hashers[algorithm]()
        for chunk in self._iterFile(file.path):
            hasher.update(chunk)
        return hasher.hexdigest()

    def _iterFile(self, managerPath: str) -> Generator[bytes]:
        with self._session() as sftp:
            with sftp.open(self._remotePath(managerPath), "rb") as handle:
                handle.prefetch()
                while chunk := handle.read(_CHUNK_SIZE):
                    yield chunk

    # --------------------------------------------------------------------------------------------------------- listing

    def _listdir(
        self, remoteDirectory: str
    ) -> list[tuple[str, paramiko.SFTPAttributes, bool]]:
        """List a remote directory - resolving symlinks to what they point at"""

        entries = []
        with self._session() as sftp:
            for attributes in sftp.listdir_attr(remoteDirectory):
                remotePath = posixpath.join(remoteDirectory, attributes.filename)
                isLink = stat.S_ISLNK(attributes.st_mode or 0)
                if isLink:
                    attributes = self._stat(sftp, remotePath) or attributes
                entries.append((remotePath, attributes, isLink))

        return entries

    def _ls(
        self, directory: str, recursive: bool = False, **kwargs
    ) -> Generator[ArtefactType]:

        pending = [self._remotePath(directory)]
        while pending:
            for remotePath, attributes, isLink in self._listdir(pending.pop()):
                artefact = self._statToArtefact(
                    attributes, self._managerPath(remotePath), isLink=isLink
                )
                yield artefact

                # Don't follow links into directories when recursing - they can loop
                if recursive and isinstance(artefact, Directory) and not isLink:
                    pending.append(remotePath)

    def _walk(self, remoteDirectory: str) -> tuple[list[str], list[tuple[str, int]]]:
        """Recursively list a remote directory - returning its directories (parents first) and files with their size"""

        directories, files = [], []
        for artefact in self._ls(self._managerPath(remoteDirectory), recursive=True):
            remotePath = self._remotePath(artefact.path)
            if isinstance(artefact, Directory):
                directories.append(remotePath)
            else:
                files.append((remotePath, artefact.size))

        directories.sort(key=lambda path: path.count("/"))
        return directories, files

    # -------------------------------------------------------------------------------------------------------- get

    def _getFile(
        self,
        remotePath: str,
        size: int | None,
        destination: str,
        callback: AbstractCallback,
        modified_time: float | None,
        accessed_time: float | None,
    ):
        callback.writing(1)

        with self._session() as sftp:
            sftp.get(
                remotePath,
                destination,
                callback=_progress(callback, destination, size),
                prefetch=True,
            )

            # Carry over the remote times unless told otherwise
            if modified_time is None or accessed_time is None:
                attributes = sftp.stat(remotePath)
                modified_time = (
                    attributes.st_mtime if modified_time is None else modified_time
                )
                accessed_time = (
                    attributes.st_atime if accessed_time is None else accessed_time
                )

        os.utime(destination, (accessed_time, modified_time))  # type: ignore[arg-type]
        callback.written(destination)

    def _getPlan(
        self, source: Artefact, destination: str
    ) -> tuple[list[str], list[tuple[str, int | None, str]]]:
        """The local directories to create and the files to download for a get"""

        sourcePath = self._remotePath(source.path)

        if not isinstance(source, Directory):
            return [], [(sourcePath, getattr(source, "size", None), destination)]

        def local(remotePath: str) -> str:
            relative = posixpath.relpath(remotePath, sourcePath)
            return os.path.join(destination, *relative.split("/"))

        remoteDirectories, remoteFiles = self._walk(sourcePath)
        return (
            [destination] + [local(path) for path in remoteDirectories],
            [(path, size, local(path)) for path, size in remoteFiles],
        )

    def _get(
        self,
        source: Artefact,
        destination: str,
        /,
        callback: AbstractCallback,
        modified_time: float | None = None,
        accessed_time: float | None = None,
        **kwargs,
    ):
        directories, files = self._getPlan(source, destination)
        for directory in directories:
            os.makedirs(directory, exist_ok=True)
        for remotePath, size, localPath in files:
            self._getFile(
                remotePath, size, localPath, callback, modified_time, accessed_time
            )

    async def _aget(
        self,
        source: Artefact,
        destination: str,
        /,
        *,
        callback: AbstractCallback,
        modified_time: float | None,
        accessed_time: float | None,
    ) -> None:
        runtime = get_runtime()

        directories, files = await runtime.to_thread(self._getPlan, source, destination)
        for directory in directories:
            os.makedirs(directory, exist_ok=True)

        async with TaskPool(self._maxSessions) as pool:
            for remotePath, size, localPath in files:
                await pool.spawn_thread(
                    self._getFile,
                    remotePath,
                    size,
                    localPath,
                    callback,
                    modified_time,
                    accessed_time,
                )

    def _getBytes(
        self, source: Artefact, /, callback: AbstractCallback, **kwargs
    ) -> bytes:
        remotePath = self._remotePath(source.path)
        transfer = callback.get_bytes_transfer(
            remotePath, getattr(source, "size", None)
        )

        content = bytearray()
        for chunk in self._iterFile(source.path):
            content += chunk
            transfer(len(chunk))
        return bytes(content)

    # -------------------------------------------------------------------------------------------------------- put

    def _makedirs(self, sftp: paramiko.SFTPClient, remoteDirectory: str):
        """Make the remote directory and any missing parents"""

        missing = []
        path = remoteDirectory
        while path not in ("/", ""):
            attributes = self._stat(sftp, path)
            if attributes is not None:
                if not stat.S_ISDIR(attributes.st_mode or 0):
                    raise exceptions.ArtefactTypeError(
                        f"Cannot create directory {remoteDirectory} as {path} is a file"
                    )
                break
            missing.append(path)
            path = posixpath.dirname(path)

        for path in reversed(missing):
            try:
                sftp.mkdir(path)
            except OSError:
                # Another transfer may have created it in the meantime
                attributes = self._stat(sftp, path)
                if attributes is None or not stat.S_ISDIR(attributes.st_mode or 0):
                    raise

    def _ensureDirectories(self, remoteDirectories: list[str]):
        with self._session() as sftp:
            for directory in remoteDirectories:
                self._makedirs(sftp, directory)

    def _putFile(
        self,
        localPath: str,
        remotePath: str,
        callback: AbstractCallback,
        modified_time: TimestampLike | None,
        accessed_time: TimestampLike | None,
        ensure_parent: bool = False,
    ):
        callback.writing(1)

        localStat = os.stat(localPath)
        with self._session() as sftp:
            if ensure_parent:
                self._makedirs(sftp, posixpath.dirname(remotePath))

            sftp.put(
                localPath,
                remotePath,
                callback=_progress(callback, remotePath, localStat.st_size),
                confirm=True,
            )
            self._setTimes(
                sftp,
                remotePath,
                localStat.st_mtime if modified_time is None else modified_time,
                localStat.st_atime if accessed_time is None else accessed_time,
            )

        callback.written(remotePath)

    @staticmethod
    def _putPlan(
        localSource: str, remoteDestination: str
    ) -> tuple[list[str], list[tuple[str, str]]]:
        """The remote directories to create and the files to upload to put a local artefact"""

        if not os.path.isdir(localSource):
            return [posixpath.dirname(remoteDestination)], [
                (localSource, remoteDestination)
            ]

        directories, files = [remoteDestination], []
        for root, dirnames, filenames in os.walk(localSource):
            relative = os.path.relpath(root, localSource)
            remoteRoot = (
                remoteDestination
                if relative == "."
                else posixpath.join(remoteDestination, *relative.split(os.sep))
            )

            directories.extend(posixpath.join(remoteRoot, name) for name in dirnames)
            files.extend(
                (os.path.join(root, name), posixpath.join(remoteRoot, name))
                for name in filenames
            )

        return directories, files

    def _put(
        self,
        source: Artefact,
        destination: str,
        /,
        callback: AbstractCallback,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        **kwargs,
    ) -> ArtefactType:

        remoteDestination = self._remotePath(destination)

        with source.localise() as localSource:
            directories, files = self._putPlan(localSource, remoteDestination)
            self._ensureDirectories(directories)
            for localPath, remotePath in files:
                self._putFile(
                    localPath, remotePath, callback, modified_time, accessed_time
                )

        return PartialArtefact(self, destination)

    async def _aput(
        self,
        source: Artefact,
        destination: str,
        /,
        *,
        callback: AbstractCallback,
        modified_time: TimestampLike | None,
        accessed_time: TimestampLike | None,
        delete_source: bool = False,
        **kwargs,
    ) -> ArtefactType:

        if not isinstance(source._manager, LocalManager):
            # A remote source has to be downloaded first - let the sync implementation localise it
            return await super()._aput(
                source,
                destination,
                callback=callback,
                modified_time=modified_time,
                accessed_time=accessed_time,
                delete_source=delete_source,
                **kwargs,
            )

        runtime = get_runtime()
        directories, files = await runtime.to_thread(
            self._putPlan, source.abspath, self._remotePath(destination)
        )
        await runtime.to_thread(self._ensureDirectories, directories)

        async with TaskPool(self._maxSessions) as pool:
            for localPath, remotePath in files:
                await pool.spawn_thread(
                    self._putFile,
                    localPath,
                    remotePath,
                    callback,
                    modified_time,
                    accessed_time,
                )

        if delete_source:
            await source._manager._arm(source.path, callback=callback)

        return PartialArtefact(self, destination)

    def _putBytes(
        self,
        fileBytes: bytes,
        destination: str,
        *,
        callback: AbstractCallback,
        modified_time: float | None = None,
        accessed_time: float | None = None,
        **kwargs,
    ) -> File:
        callback.writing(1)
        remotePath = self._remotePath(destination)

        with self._session() as sftp:
            self._makedirs(sftp, posixpath.dirname(remotePath))
            with sftp.open(remotePath, "wb") as handle:
                handle.set_pipelined(True)
                data = bytes(fileBytes)
                transfer = callback.get_bytes_transfer(remotePath, len(data))
                for offset in range(0, len(data), _CHUNK_SIZE):
                    chunk = data[offset : offset + _CHUNK_SIZE]
                    handle.write(chunk)
                    transfer(len(chunk))

            self._setTimes(sftp, remotePath, modified_time, accessed_time)

        callback.written(remotePath)
        return PartialArtefact(self, destination)

    # ------------------------------------------------------------------------------------------------------ cp / mv

    def _copyFile(
        self,
        sourceManager: SFTP,
        sourcePath: str,
        remotePath: str,
        callback: AbstractCallback,
        modified_time: float | None,
        accessed_time: float | None,
    ):
        """Stream a file from (possibly another) SFTP manager onto this one - SFTP has no server side copy"""
        callback.writing(1)

        with self._sessionPair(sourceManager) as (sourceSftp, sftp):
            sourceStat = sourceSftp.stat(sourcePath)
            transfer = callback.get_bytes_transfer(remotePath, sourceStat.st_size)

            with (
                sourceSftp.open(sourcePath, "rb") as reader,
                sftp.open(remotePath, "wb") as writer,
            ):
                reader.prefetch(sourceStat.st_size)
                writer.set_pipelined(True)
                while chunk := reader.read(_CHUNK_SIZE):
                    writer.write(chunk)
                    transfer(len(chunk))

            self._setTimes(
                sftp,
                remotePath,
                sourceStat.st_mtime if modified_time is None else modified_time,
                sourceStat.st_atime if accessed_time is None else accessed_time,
            )

        callback.written(remotePath)

    def _copyPlan(
        self, source: Artefact, destination: str
    ) -> tuple[list[str], list[tuple[str, str]]]:
        sourceManager: SFTP = source._manager  # type: ignore[assignment]
        sourcePath = sourceManager._remotePath(source.path)
        remoteDestination = self._remotePath(destination)

        if not isinstance(source, Directory):
            return [posixpath.dirname(remoteDestination)], [
                (sourcePath, remoteDestination)
            ]

        def target(remotePath: str) -> str:
            return posixpath.join(
                remoteDestination, posixpath.relpath(remotePath, sourcePath)
            )

        directories, files = sourceManager._walk(sourcePath)
        return [remoteDestination] + [target(path) for path in directories], [
            (path, target(path)) for path, _ in files
        ]

    def _cp(
        self,
        source: Artefact,
        destination: str,
        /,
        callback: AbstractCallback,
        modified_time: float | None = None,
        accessed_time: float | None = None,
        **kwargs,
    ) -> ArtefactType:
        directories, files = self._copyPlan(source, destination)
        self._ensureDirectories(directories)
        for sourcePath, remotePath in files:
            self._copyFile(
                source._manager,
                sourcePath,
                remotePath,
                callback,
                modified_time,
                accessed_time,
            )  # type: ignore[arg-type]
        return PartialArtefact(self, destination)

    async def _acp(
        self,
        source: Artefact,
        destination: str,
        /,
        *,
        callback: AbstractCallback,
        modified_time: float | None,
        accessed_time: float | None,
        **kwargs,
    ) -> ArtefactType:
        runtime = get_runtime()
        directories, files = await runtime.to_thread(
            self._copyPlan, source, destination
        )
        await runtime.to_thread(self._ensureDirectories, directories)

        # Each copy holds a session on both managers
        limit = min(self._maxSessions, source._manager._maxSessions)  # type: ignore[attr-defined]
        async with TaskPool(limit) as pool:
            for sourcePath, remotePath in files:
                await pool.spawn_thread(
                    self._copyFile,
                    source._manager,
                    sourcePath,
                    remotePath,
                    callback,
                    modified_time,
                    accessed_time,
                )

        return PartialArtefact(self, destination)

    def _rename(self, sourcePath: str, remotePath: str):
        with self._session() as sftp:
            self._makedirs(sftp, posixpath.dirname(remotePath))
            try:
                # Atomically replaces an existing file (OpenSSH extension)
                sftp.posix_rename(sourcePath, remotePath)
            except OSError as error:
                # paramiko gives an errno for real failures (missing source, permissions) but not "unsupported"
                if error.errno is not None:
                    raise
                # Server doesn't support posix-rename - plain rename refuses to replace a file
                if self._stat(sftp, remotePath) is not None:
                    sftp.remove(remotePath)
                sftp.rename(sourcePath, remotePath)

    def _mv(
        self,
        source: Artefact,
        destination: str,
        /,
        callback: AbstractCallback,
        modified_time: float | None = None,
        accessed_time: float | None = None,
        **kwargs,
    ) -> ArtefactType:
        if source._manager is self:
            callback.writing(1)
            remotePath = self._remotePath(destination)
            self._rename(self._remotePath(source.path), remotePath)
            if modified_time is not None or accessed_time is not None:
                self._setRemoteTimes(remotePath, modified_time, accessed_time)
            callback.written(remotePath)

        else:
            self._cp(
                source,
                destination,
                callback=callback,
                modified_time=modified_time,
                accessed_time=accessed_time,
            )
            source._manager._rm(source.path, callback=callback)

        return PartialArtefact(self, destination)

    async def _amv(
        self,
        source: Artefact,
        destination: str,
        /,
        *,
        callback: AbstractCallback,
        modified_time: float | None = None,
        accessed_time: float | None = None,
        **kwargs,
    ) -> ArtefactType:
        runtime = get_runtime()

        if source._manager is self:
            # Same machine - rename in place
            callback.writing(1)
            remotePath = self._remotePath(destination)
            await runtime.to_thread(
                self._rename, self._remotePath(source.path), remotePath
            )
            if modified_time is not None or accessed_time is not None:
                await runtime.to_thread(
                    self._setRemoteTimes, remotePath, modified_time, accessed_time
                )
            callback.written(remotePath)

        else:
            # Another machine - copy everything across before removing the source
            await self._acp(
                source,
                destination,
                callback=callback,
                modified_time=modified_time,
                accessed_time=accessed_time,
            )
            await source._manager._arm(source.path, callback=callback)

        return PartialArtefact(self, destination)

    def _setRemoteTimes(self, remotePath: str, modified_time, accessed_time):
        with self._session() as sftp:
            self._setTimes(sftp, remotePath, modified_time, accessed_time)

    # -------------------------------------------------------------------------------------------------------------- rm

    def _rmtree(
        self,
        sftp: paramiko.SFTPClient,
        remoteDirectory: str,
        callback: AbstractCallback,
    ):

        entries = sftp.listdir_attr(remoteDirectory)
        callback.deleting(len(entries))

        for attributes in entries:
            remotePath = posixpath.join(remoteDirectory, attributes.filename)

            # lstat semantics - a link to a directory is removed, not followed
            if stat.S_ISDIR(attributes.st_mode or 0):
                self._rmtree(sftp, remotePath, callback)
            else:
                sftp.remove(remotePath)
                callback.deleted(remotePath)

        sftp.rmdir(remoteDirectory)
        callback.deleted(remoteDirectory)

    def _rm(self, *artefacts: str, callback: AbstractCallback, **kwargs):

        callback.deleting(len(artefacts))

        with self._session() as sftp:
            for artefact in artefacts:
                remotePath = self._remotePath(artefact)
                if remotePath == "/":
                    raise exceptions.OperationNotPermitted(
                        "Refusing to delete the root of the remote filesystem"
                    )

                try:
                    attributes = sftp.lstat(remotePath)
                except FileNotFoundError:
                    callback.deleted(remotePath)
                    continue

                if stat.S_ISDIR(attributes.st_mode or 0):
                    self._rmtree(sftp, remotePath, callback)
                else:
                    sftp.remove(remotePath)
                    callback.deleted(remotePath)

    # ------------------------------------------------------------------------------------------------- configuration

    @classmethod
    def _signatureFromURL(
        cls, url: urllib.parse.ParseResult
    ) -> tuple[dict[str, Any], str]:

        if not url.hostname:
            raise ValueError(f"No host given in url: {url.geturl()}")

        query = urllib.parse.parse_qs(url.query)

        def single(key: str) -> str | None:
            values = query.get(key)
            return values[-1] if values else None

        def boolean(key: str) -> bool | None:
            value = single(key)
            return (
                None if value is None else value.lower() in ("1", "true", "yes", "on")
            )

        signature = {
            "host": url.hostname,
            "port": url.port,
            "username": urllib.parse.unquote(url.username) if url.username else None,
            "password": urllib.parse.unquote(url.password) if url.password else None,
            "key_filename": single("key_filename"),
            "known_hosts": single("known_hosts"),
            "host_key_policy": single("host_key_policy"),
            "timeout": float(timeout) if (timeout := single("timeout")) else None,
            "max_sessions": int(sessions)
            if (sessions := single("max_sessions"))
            else None,
            "allow_agent": boolean("allow_agent"),
            "look_for_keys": boolean("look_for_keys"),
        }

        signature.update(cls._signatureFromQuery(single, boolean))

        return {
            k: v for k, v in signature.items() if v is not None
        }, urllib.parse.unquote(url.path) or "/"

    @classmethod
    def _signatureFromQuery(
        cls,
        single: Callable[[str], str | None],
        boolean: Callable[[str], bool | None],
    ) -> dict[str, Any]:
        """Extra manager arguments read from a url's query - for subclasses"""
        return {}

    @property
    def protocol(self) -> str:
        return "sftp"

    @property
    def root(self) -> str:
        return self._path or "/"

    @property
    def config(self) -> dict[str, Any]:
        return dict(self._config)

    class CommandLineConfig(AbstractCommandLineConfig):
        """CLI options - prefixed with the manager's name (--sftp-host, --ssh-host, ...) so subclasses don't clash"""

        def __init__(self, manager: type[SFTP]):
            self._manager = manager
            self._prefix = manager.__name__.lower()

        def arguments(self) -> list[tuple[tuple[str, ...], dict[str, Any]]]:
            p = self._prefix
            return [
                (
                    (f"--{p}-host",),
                    {"help": f"The host to connect to over {p.upper()}"},
                ),
                ((f"--{p}-port",), {"type": int, "help": "The SSH port (default 22)"}),
                ((f"--{p}-username",), {"help": "The user to log in as"}),
                ((f"--{p}-password",), {"help": "The user's password"}),
                (
                    (f"--{p}-key",),
                    {"help": "Path to a private key to authenticate with"},
                ),
                (
                    (f"--{p}-host-key-policy",),
                    {
                        "help": "How to treat an unknown host key: reject (default), warn or auto_add"
                    },
                ),
            ]

        def initialise(self, kwargs: dict[str, Any]):
            p = self._prefix
            if not kwargs.get(f"{p}_host"):
                raise ValueError(
                    f"--{p}-host is required to use the {p} manager without a url"
                )

            return self._manager(
                kwargs[f"{p}_host"],
                port=kwargs.get(f"{p}_port"),
                username=kwargs.get(f"{p}_username"),
                password=kwargs.get(f"{p}_password"),
                key_filename=kwargs.get(f"{p}_key"),
                host_key_policy=kwargs.get(f"{p}_host_key_policy") or "reject",
            )
