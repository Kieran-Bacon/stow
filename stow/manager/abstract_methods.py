from __future__ import annotations

import urllib.parse
from abc import abstractmethod
from collections.abc import AsyncIterator, Generator
from typing import Any, Self

from ..artefacts import Artefact, ArtefactOrPathLike, ArtefactType, File, Metadata
from ..callbacks import AbstractCallback
from ..runtime import get_runtime, iterate_in_thread
from ..storage_classes import StorageClass
from ..types import HashingAlgorithm, TimestampLike


class AbstractManager:
    """The abstract manager interface - outlines and details the methods that should be implemented
    by developers that want to extend the stow manager library
    """

    @abstractmethod
    def _cwd(self) -> str:
        """Return the default working directory for the manager - used to default the artefact path if no path provided

        Returns:
            str: The default path of the manager, the current working directory
        """

    @abstractmethod
    def _abspath(self, managerPath: str) -> str:
        """Return the absolute path for a manager path, including the managers protocol, hostname, and parameters.

        Args:
            managerPath: The manager relative path which is to be converted to an absolute path

        Returns:
            str: The manager absolute path

        Examples:
            For the filesystem, this will be the full absolute path to the object. For s3 this is the key of the object.

            >>> stow.connect(manager_name='FS', path='/home/ubuntu')._abspath('/hello/there')
            '/home/ubuntu/hello/there'
            >>> stow.connect(manager_name='s3', bucket='bucket-example')._abspath('/hello/there')
            'hello/there'

        """

    @abstractmethod
    def _exists(self, managerPath: str) -> bool:
        """Return whether a artefact exists at the path given

        Args:
            managerPath (str): The path to the artefact

        Returns:
            bool: True if it exists else False
        """

    @abstractmethod
    def _identifyPath(self, managerPath: str) -> ArtefactType | None:
        """For the path given, create an `Artefact` for the object at the location on the manager but do not add it
        into the manager. If no object exists - return None

        Args:
            abspath: The path for artefact on disk

        Returns:
            typing.Union[Artefact, None]: The artefact object that represents the item on disk or None if nothing exists
        """

    @abstractmethod
    def _get_tags(self, artefact: ArtefactType) -> dict[str, str]:
        """Fetch artefact tags

        Args:
            artefact (ArtefactType): The artefact to fetch the tags from

        Returns:
            Dict[str, str]: A dict of the artefact tags
        """
        raise NotImplementedError(f"Manager {self.__class__} does not support tags")

    @abstractmethod
    def _set_tags(self, artefact: ArtefactType, metadata: Metadata) -> dict[str, str]:
        """Write the metadata provided as tags to the artefact specified

        Args:
            artefact (ArtefactType): The artefact the metadata is to be written onto as tags - must exist
            metadata (Metadata): The metadata being written

        Returns:
            Dict[str, str]: Returns the metadata that is now set on the artefact - equal to value returned from `get_metadata`
                it may differ from the metadata provided as managers have required and self managered metadata fields
        """
        raise NotImplementedError(
            f"Manager {self.__class__} does not support setting metadata"
        )

    @abstractmethod
    def _get_metadata(self, artefact: ArtefactType) -> dict[str, str]:
        """Fetch artefact metadata

        Args:
            path (str): The manager relative path to the artefact

        Returns:
            Dict[str, str]: A dict of the metadata key values
        """
        raise NotImplementedError(f"Manager {self.__class__} does not support metadata")

    @abstractmethod
    def _set_metadata(
        self, artefact: ArtefactType, metadata: Metadata
    ) -> dict[str, str]:
        """Write the metadata provided to the artefact specified

        Args:
            artefact (ArtefactType): The artefact the metadata is to be written onto - must exist
            metadata (Metadata): The metadata being written

        Returns:
            Dict[str, str]: Returns the metadata that is now set on the artefact - equal to value returned from _get_metadata
                it may differ from the metadata provided as managers have required and self managered metadata fields
        """
        raise NotImplementedError(
            f"Manager {self.__class__} does not support setting metadata"
        )

    @abstractmethod
    def _isLink(self, file: str) -> bool:
        """Check if the file object given is a link/shortcut to another file"""

    @abstractmethod
    def _isMount(self, directory: str) -> bool:
        """Check if the file object given is a mount point"""

    @abstractmethod
    def _get(
        self,
        source: Artefact,
        destination: str,
        /,
        callback: AbstractCallback,
        modified_time: float | None,
        accessed_time: float | None,
    ):
        """Fetch the artefact and downloads its data to the local destination path provided

        The existence of the file to collect has already been checked so this function can be written to assume its
        existence

        Args:
            source: The source object and context that is to be downloaded
            destination: The local path to where the source is to be written
            *,
            Callback (AbstractCallback) = None: A callback class to be initialised by the
                downloaded method, and passed bytes transfered counts.
        """

    @abstractmethod
    def _getBytes(self, source: Artefact, /, callback: AbstractCallback) -> bytes:
        """Fetch the file artefact contents directly. This is to avoid having to write the contents of files to discs
        for some of the other operations.

        The existence of the file to collect has already been checked so this function can be written to assume its
        existence

        Args:
            source: The source object and context that is to be downloaded

        Returns:
            bytes: The bytes content of the disk
        """

    @abstractmethod
    def _put(
        self,
        source: Artefact,
        destination: str,
        /,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: TimestampLike | None,
        accessed_time: TimestampLike | None,
        content_type: str | None,
        storage_class: StorageClass | None,
        delete_source: bool = False,
    ) -> ArtefactType:
        """Put the local filesystem object onto the underlying manager implementation using the absolute paths given.

        To avoid user error - an artefact cannot be placed onto a Directory unless an overwrite toggle has been passed
        which is False by default. This should protect them from accidentally deleting a directory.

        In the event that they want to do so - the deletion of the directory will be handled before operating this
        function. Therefore there is no need to check/protect against it. (famous last words)

        Args:
            source: A local absolute path to an artefact (File or Directory)
            destination: A manager abspath path for the artefact
        """

    @abstractmethod
    def _putBytes(
        self,
        fileBytes: bytes,
        destination: str,
        *,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: float | None,
        accessed_time: float | None,
        content_type: str | None,
        storage_class: StorageClass | None,
    ) -> File:
        """Put the bytes of a file object onto the underlying manager implementation using the absolute path given.

        This function allows processes to avoid writing files to disc for speedier transfers.

        If it's not possible to transmit bytes - I'd recommend writing the bytes to a tempfile and then operating the
        put method.

        Args:
            fileBytes (bytes): files bytes
            destinationAbsPath (str): Remote absolute path
            TODO
        """

    @abstractmethod
    def _cp(
        self,
        source: Artefact,
        destination: str,
        /,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: float | None,
        accessed_time: float | None,
        content_type: str | None,
        storage_class: StorageClass | None,
    ) -> ArtefactType:
        """Method for copying an artefact local to the manager to another location on the manager. Implementation
        would avoid having to download data from a manager to re-upload that data.

        If there isn't a method of duplicating the data on the manager, you can call
            self._put(self._abspath(source.path), destination)

        Which will mean the behaviour defaults to the put action.

        Args:
            source: the manager local source artefact
            destination: a manager abspath path for destination
        """

    @abstractmethod
    def _mv(
        self,
        source: Artefact,
        destination: str,
        /,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: float | None,
        accessed_time: float | None,
        storage_class: StorageClass | None,
        content_type: str | None,
    ) -> ArtefactType:
        """Move an artefact from its location to another location managed by the same manager class. This method should
        attempt exploit manager implementation to have transfer done remotely, and avoid having data downloaded to be
        pushed.

        An example of this could be the s3 mv feature - though an artefact and its destination maybe in different
        buckets, it is possible to transfer artefacts inside s3.

        As such, it is important that the method can handle destinations that would be managed by other manager
        instances. If this is not possible, the static final variable cls.ISOLATED should be set TRUE. Which will mean
        the behaviour defaults to the put action and then a delete of the original file. Achieving the same goal.

        Args:
            source (str): An absolute path to the source object (from _abspath) to be moved
            destination (str): An absolute path to the destination (from _abspath of the destination manager)
        """

    @abstractmethod
    def _ls(
        self,
        directory: str,
        recursive: bool = False,
        *,
        include_metadata: bool = False,
    ) -> Generator[ArtefactType, None, None]:
        """List all artefacts that are present at the directory objects location and add them into the manager.

        Args:
            managerPath: the manager path to the directory whose content is to be indexed
        """

    @abstractmethod
    def _overwrite(
        self,
        manager: Self,
        artefact: ArtefactType | None,
        overwrite: bool,
        callback: AbstractCallback,
    ):
        """Signals that the provided argument is about to be overwritten - take any actions necessary to permit that to
        happen or raise error if not acceptable.

        Default manager behaviour is governed by environment variables
        - SAFE_FILE_OVERWRITE
        - SAFE_DIRECTORY_OVERWRITE
        If not safe then they will be deleted via `rm` before writing

        Args:
            artefact: The artefact to be overwritten
            overwrite (bool): The flag to indicate whether the user is agrees to overwrite
            callback (AbstractCallback): A callback that could track the consequences
        """

    @abstractmethod
    def _rm(
        self,
        *artefact: str,
        callback: AbstractCallback,
    ):
        """Delete the underlying artefact data on the manager.

        To avoid possible user error in deleting directories, the user must have already indicated that they want to
        delete everything

        Args:
            artefact: The artefact on the manager to be deleted
        """

    # ------------------------------------------------------------------------------------------------------ async API
    # stow calls these async methods. Their defaults run the synchronous methods above on stow's I/O thread pool, so a
    # simple backend only needs to implement the sync methods. Override them with native implementations (fanning out
    # with `stow.runtime.TaskPool`) where the backend can do better. An override must not return until every piece of
    # work it started has finished.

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
        """Async `_get`"""
        await get_runtime().to_thread(
            self._get,
            source,
            destination,
            callback=callback,
            modified_time=modified_time,
            accessed_time=accessed_time,
        )

    async def _agetBytes(self, source: File, /, *, callback: AbstractCallback) -> bytes:
        """Async `_getBytes`"""
        return await get_runtime().to_thread(self._getBytes, source, callback=callback)

    async def _aput(
        self,
        source: Artefact,
        destination: str,
        /,
        *,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: TimestampLike | None,
        accessed_time: TimestampLike | None,
        content_type: str | None,
        storage_class: StorageClass | None,
        delete_source: bool = False,
    ) -> ArtefactType:
        """Async `_put`. With `delete_source`, the source is removed once all of it has been written."""
        artefact = await get_runtime().to_thread(
            self._put,
            source,
            destination,
            callback=callback,
            tags=tags,
            metadata=metadata,
            modified_time=modified_time,
            accessed_time=accessed_time,
            content_type=content_type,
            storage_class=storage_class,
        )

        if delete_source:
            await source._manager._arm(source.path, callback=callback)

        return artefact

    async def _aputBytes(
        self,
        fileBytes: bytes,
        destination: str,
        *,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: float | None,
        accessed_time: float | None,
        content_type: str | None,
        storage_class: StorageClass | None,
    ) -> File:
        """Async `_putBytes`"""
        return await get_runtime().to_thread(
            self._putBytes,
            fileBytes,
            destination,
            callback=callback,
            tags=tags,
            metadata=metadata,
            modified_time=modified_time,
            accessed_time=accessed_time,
            content_type=content_type,
            storage_class=storage_class,
        )

    async def _acp(
        self,
        source: Artefact,
        destination: str,
        /,
        *,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: float | None,
        accessed_time: float | None,
        content_type: str | None,
        storage_class: StorageClass | None,
    ) -> ArtefactType:
        """Async `_cp`"""
        return await get_runtime().to_thread(
            self._cp,
            source,
            destination,
            callback=callback,
            tags=tags,
            metadata=metadata,
            modified_time=modified_time,
            accessed_time=accessed_time,
            content_type=content_type,
            storage_class=storage_class,
        )

    async def _amv(
        self,
        source: Artefact,
        destination: str,
        /,
        *,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: float | None,
        accessed_time: float | None,
        content_type: str | None,
        storage_class: StorageClass | None,
    ) -> ArtefactType:
        """Async `_mv`"""
        return await get_runtime().to_thread(
            self._mv,
            source,
            destination,
            callback=callback,
            tags=tags,
            metadata=metadata,
            modified_time=modified_time,
            accessed_time=accessed_time,
            content_type=content_type,
            storage_class=storage_class,
        )

    async def _arm(self, *artefacts: str, callback: AbstractCallback) -> None:
        """Async `_rm`"""
        await get_runtime().to_thread(self._rm, *artefacts, callback=callback)

    async def _als(
        self,
        directory: str,
        recursive: bool = False,
        *,
        include_metadata: bool = False,
    ) -> AsyncIterator[ArtefactType]:
        """Async `_ls`"""
        async for artefact in iterate_in_thread(
            self._ls(directory, recursive, include_metadata=include_metadata), 256
        ):
            yield artefact

    @abstractmethod
    def _digest(self, file: File, algorithm: HashingAlgorithm):
        pass

    @classmethod
    @abstractmethod
    def _signatureFromURL(
        cls, url: urllib.parse.ParseResult
    ) -> tuple[dict[str, Any], str]:
        """Create the signature that can be passed to the init of the manager to create a new instance using the
        information passed via the url ParseResult object that will have been created via the stateless interface

        Args:
            url: The result of passing the stateless path through urllib.parse.urlparse

        Returns:
            Manager: A manager of this type loaded with information from the url
            Relpath: The manager relative path for the artefact that may have been referenced

        Raises:
            Error: Errors due to missing information and so on
        """

    @property
    @abstractmethod
    def protocol(self) -> str:
        """The protocol for the manager e.g. fs/s3/k8s"""

    @property
    @abstractmethod
    def root(self) -> str:
        """Returns the root information for the manager (name or path)"""

    @abstractmethod
    def localise(self, artefact: ArtefactOrPathLike) -> str:
        """Localise an artefact, ensure that there is an absolute path that reaches this artefact. For local artefacts
        this will be the direct abspath. Remote managers will get the artefact, and pass back the path to this local
        version.

        A path is still returned even if the artefact doesn't exist. It will be the responsibility of the calling method
        to handle what is localised.

        Args:
            artefact: The artefact path or artefact object

        Yields:
            str: The abspath for the artefact
        """

    @property
    @abstractmethod
    def config(self) -> dict[str, str]:
        """Generate a config which can be unpacked into the `connect` interface to initialise this
        manager. To be used to seralise and de-seralise a manager object.

        NOTE Defaulted values or environment variables are not guaranteed to be saved

        Returns:
            dict: A dictionary of the kwargs of the init of the manager
        """
