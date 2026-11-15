"""Manage the filesystem of a remote machine over SSH - SFTP for transfers, shell commands for server side work"""

from __future__ import annotations

import logging
import shlex
import threading
from typing import Any

import paramiko

from .. import exceptions
from ..artefacts import Artefact, ArtefactType, File, PartialArtefact
from ..callbacks import AbstractCallback
from ..runtime import get_runtime
from ..types import HashingAlgorithm
from .sftp import SFTP

log = logging.getLogger(__name__)

_DIGEST_COMMANDS = {
    HashingAlgorithm.MD5: "md5sum",
    HashingAlgorithm.SHA1: "sha1sum",
    HashingAlgorithm.SHA256: "sha256sum",
}

# Exit statuses meaning the command couldn't be run at all (not found / not executable)
_UNAVAILABLE_STATUSES = {126, 127}


class CommandError(OSError):
    """A command run on the remote machine failed"""

    def __init__(self, command: str, status: int, stderr: str):
        super().__init__(f"`{command}` exited with status {status}: {stderr.strip()}")
        self.command = command
        self.status = status
        self.stderr = stderr


class SSH(SFTP):
    """Manage the filesystem of a remote machine over SSH.

    Files are transferred over SFTP exactly as the [SFTP][stow.managers.sftp.SFTP] manager does, which this takes all
    the arguments of. On top of that, work that SFTP would have to stream through the client is done on the remote
    machine with POSIX shell commands:

    - copies within the machine run `cp`,
    - deletes run `rm -rf` (in batches, rather than a request per file),
    - MD5, SHA1 and SHA256 digests run `md5sum`, `sha1sum` and `sha256sum`.

    If the server doesn't allow commands (e.g. an SFTP-only account) or lacks a tool, the manager falls back to doing
    the work over SFTP.

    Args:
        shell_commands: Set False to never run commands - behaving exactly like the SFTP manager
        *args, **kwargs: Passed to [SFTP][stow.managers.sftp.SFTP]
    """

    _RM_BATCH_SIZE = 100

    def __init__(self, *args, shell_commands: bool = True, **kwargs):
        super().__init__(*args, **kwargs)

        self._shell = shell_commands
        self._missingTools: set[str] = set()
        if not shell_commands:
            self._config["shell_commands"] = False

    @property
    def protocol(self) -> str:
        return "ssh"

    @classmethod
    def _signatureFromQuery(cls, single, boolean) -> dict[str, Any]:
        return {"shell_commands": boolean("shell_commands")}

    # -------------------------------------------------------------------------------------------------------- commands

    def _canRun(self, tool: str) -> bool:
        return self._shell and tool not in self._missingTools

    def _run(self, *args: str) -> str | None:
        """Run a command on the remote machine and return its stdout.

        Every argument is shell quoted. Returns None when the command can't be run there (commands aren't permitted,
        or the tool doesn't exist) - the caller should fall back to SFTP. Raises `CommandError` if it ran and failed.
        """
        tool = args[0]
        if not self._canRun(tool):
            return None

        command = shlex.join(args)
        log.debug("running on %s: %s", self._netloc(), command)

        # An exec channel is a session like an SFTP one - it counts against the server's MaxSessions
        with self._sessionSlots:
            # Failing to open a session is a connection problem - let it raise
            channel = self._transport().open_session(timeout=self._timeout)
            try:
                channel.exec_command(command)
            except paramiko.SSHException as error:
                # The server refused the exec request
                channel.close()
                log.warning(
                    "%s does not permit running commands (%s) - using SFTP only",
                    self._netloc(),
                    error,
                )
                self._shell = False
                return None

            with channel:
                # Drain stderr alongside stdout - a full stderr window would otherwise stall the command
                stderr = bytearray()
                drain = threading.Thread(
                    target=lambda: stderr.extend(channel.makefile_stderr("rb").read()),
                    daemon=True,
                )
                drain.start()
                stdout = channel.makefile("rb").read()
                drain.join()
                status = channel.recv_exit_status()

        error = stderr.decode(errors="replace")

        if status in _UNAVAILABLE_STATUSES:
            log.warning(
                "`%s` is not available on %s (%s) - using SFTP instead",
                tool,
                self._netloc(),
                error.strip(),
            )
            self._missingTools.add(tool)
            return None

        if status != 0:
            raise CommandError(command, status, error)

        return stdout.decode(errors="surrogateescape")

    # ------------------------------------------------------------------------------------------------------------- cp

    def _serverCopy(
        self,
        source: Artefact,
        destination: str,
        callback: AbstractCallback,
        modified_time: float | None,
        accessed_time: float | None,
    ) -> bool:
        """Copy on the remote machine with `cp` - returns False if that isn't possible"""

        if (
            source._manager is not self
            or modified_time is not None
            or accessed_time is not None
            or not self._canRun("cp")
        ):
            # Different machine, or new times to set on every copied file - stream with SFTP instead
            return False

        remoteSource = self._remotePath(source.path)
        remoteDestination = self._remotePath(destination)

        callback.writing(1)
        with self._session() as sftp:
            self._makedirs(sftp, self._parent(remoteDestination))

        # -p keeps times and modes like the SFTP copy does, -R for directories (harmless for files)
        if self._run("cp", "-pR", "--", remoteSource, remoteDestination) is None:
            return False

        callback.written(remoteDestination)
        return True

    @staticmethod
    def _parent(remotePath: str) -> str:
        return remotePath.rsplit("/", 1)[0] or "/"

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
        if self._serverCopy(
            source, destination, callback, modified_time, accessed_time
        ):
            return PartialArtefact(self, destination)

        return super()._cp(
            source,
            destination,
            callback=callback,
            modified_time=modified_time,
            accessed_time=accessed_time,
            **kwargs,
        )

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
        if await get_runtime().to_thread(
            self._serverCopy,
            source,
            destination,
            callback,
            modified_time,
            accessed_time,
        ):
            return PartialArtefact(self, destination)

        return await super()._acp(
            source,
            destination,
            callback=callback,
            modified_time=modified_time,
            accessed_time=accessed_time,
            **kwargs,
        )

    # ------------------------------------------------------------------------------------------------------------- rm

    def _rm(self, *artefacts: str, callback: AbstractCallback, **kwargs):

        remotePaths = [self._remotePath(artefact) for artefact in artefacts]
        if "/" in remotePaths:
            raise exceptions.OperationNotPermitted(
                "Refusing to delete the root of the remote filesystem"
            )

        if not self._canRun("rm"):
            return super()._rm(*artefacts, callback=callback, **kwargs)

        for start in range(0, len(remotePaths), self._RM_BATCH_SIZE):
            batch = remotePaths[start : start + self._RM_BATCH_SIZE]

            if self._run("rm", "-rf", "--", *batch) is None:
                # Commands became unavailable - delete what's left over SFTP
                return super()._rm(*artefacts[start:], callback=callback, **kwargs)

            callback.deleting(len(batch))
            for remotePath in batch:
                callback.deleted(remotePath)

    # --------------------------------------------------------------------------------------------------------- digest

    def _digest(self, file: File, algorithm: HashingAlgorithm) -> str:

        tool = _DIGEST_COMMANDS.get(algorithm)
        if tool is not None:
            output = self._run(tool, "--", self._remotePath(file.path))
            if output is not None:
                # Lines for names containing a backslash or newline are prefixed with "\"
                return output.split()[0].lstrip("\\")

        # No tool for it (e.g. CRC32) or commands unavailable - hash over SFTP
        return super()._digest(file, algorithm)
