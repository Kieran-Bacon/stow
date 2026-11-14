from __future__ import annotations

import abc
import datetime
import os
import typing
from typing import (
    IO,
    Any,
    Generator,
    overload,
)

from ..callbacks import AbstractCallback, DefaultCallback
from ..localiser import Localiser
from ..storage_classes import StorageClassInterface
from ..types import HashingAlgorithm, StrOrPathLike, TimestampLike
from ..worker_config import WorkerPoolConfig

Artefact = typing.TypeVar("Artefact", bound=os.PathLike)


class ManagerInterface:
    @abc.abstractmethod
    def __getitem__(self, key: StrOrPathLike) -> Any:
        pass

    @abc.abstractmethod
    def _abspath(self, path: StrOrPathLike) -> str:
        pass

    def _get_content_type(self, path: str) -> str: ...

    def _set_content_type(self, path: str, content_type: str): ...

    def _isMount(self, artefact) -> bool: ...

    def _isLink(self, artefact) -> bool: ...

    def _rm(
        self,
        path: StrOrPathLike,
        *,
        callback: AbstractCallback = DefaultCallback(),
        worker_config: WorkerPoolConfig | None = None,
    ): ...

    def get_tags(self, artefact: os.PathLike) -> dict[str, Any]: ...

    def set_tags(self, artefact: os.PathLike, metadata: dict[str, str]): ...

    def get_metadata(self, artefact: os.PathLike) -> dict[str, Any]: ...

    def set_metadata(self, artefact: os.PathLike, metadata: dict[str, str]): ...

    def artefact(self, artefact: StrOrPathLike, type: type[Artefact]) -> Artefact: ...

    def exists(self, artefact) -> bool: ...

    @abc.abstractmethod
    def basename(self, path: StrOrPathLike) -> str:
        pass

    @abc.abstractmethod
    def dirname(self, path: StrOrPathLike) -> str:
        pass

    def relpath(self, path: str, path2: str, separator: str) -> str: ...

    @abc.abstractmethod
    def join(
        self,
        *paths: StrOrPathLike,
        separator: str | None = None,
        joinAbsolutes: bool = False,
    ) -> str:
        pass

    def mkdir(self, path: str): ...

    def touch(self, path: str): ...

    @overload
    @abc.abstractmethod
    def get(
        self,
        source: Artefact,
        destination: str,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        worker_config: WorkerPoolConfig | None = None,
    ) -> Artefact: ...
    @overload
    @abc.abstractmethod
    def get(
        self,
        source: os.PathLike[str],
        destination: None = None,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        worker_config: WorkerPoolConfig | None = None,
    ) -> bytes: ...
    @abc.abstractmethod
    def get(
        self,
        source: Artefact,
        destination: str | None = None,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        worker_config: WorkerPoolConfig | None = None,
    ) -> Artefact | bytes: ...

    def put(
        self,
        source: Artefact,
        path: StrOrPathLike,
        *,
        metadata: dict[str, str] | None,
        content_type: str | None,
        storage_class: StorageClassInterface,
    ) -> Artefact: ...

    @abc.abstractmethod
    def mv(self, src, dest) -> None:
        pass

    @abc.abstractmethod
    def rm(
        self,
        *path: StrOrPathLike,
        recursive: bool,
        callback: AbstractCallback,
        worker_config: WorkerPoolConfig | None,
        ignore_missing: bool = False,
    ) -> None:
        pass

    def iterls(
        self, artefact, recursive: bool, ignore_missing: bool
    ) -> Generator[os.PathLike, None, None]: ...

    def open(self, artefact, mode: str) -> IO[Any]: ...

    @abc.abstractmethod
    def localise(self, path: StrOrPathLike) -> Localiser: ...

    @abc.abstractmethod
    def setmtime(
        self, path: StrOrPathLike, modifiedTime: TimestampLike
    ) -> datetime.datetime: ...

    @abc.abstractmethod
    def setatime(
        self, path: StrOrPathLike, modifiedTime: TimestampLike
    ) -> datetime.datetime: ...

    def set_artefact_time(
        self,
        artefact,
        modified_time: TimestampLike | None,
        accessed_time: TimestampLike | None,
    ) -> tuple[float, float]: ...

    def digest(self, artefact, algo: HashingAlgorithm) -> str: ...

    @property
    @abc.abstractmethod
    def config(self) -> dict[str, str]:
        pass


# class ArtefactInterface:


#     @property
#     @abc.abstractmethod
#     def manager(self) -> typing.Any:
#         raise NotImplementedError()

#     @property
#     @abc.abstractmethod
#     def path(self) -> str:
#         raise NotImplementedError()

# class FileInterface(ArtefactInterface):
#     pass

# class DirectoryInterface(ArtefactInterface):
#     pass
