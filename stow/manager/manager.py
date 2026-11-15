import datetime
import functools
import logging
import mimetypes
import os
import re
import tempfile
import typing
import urllib
import urllib.parse
from importlib.metadata import entry_points
from typing import Self, overload

from .. import exceptions, utils
from ..artefacts import (
    Artefact,
    ArtefactOrPathLike,
    ArtefactType,
    Callable,
    Directory,
    File,
    FrozenMetadata,
    Metadata,
    PartialArtefact,
)
from ..callbacks import AbstractCallback, DefaultCallback
from ..localiser import Localiser
from ..runtime import TaskPool, concurrency_limit, get_runtime
from ..storage_classes import StorageClass
from ..types import HashingAlgorithm, StrOrPathLike, TimestampLike
from .abstract_methods import AbstractManager

log = logging.getLogger(__name__)


class ParsedURL[M]:
    def __init__(self, manager: M, relpath: str):
        self.manager = manager
        self.relpath = relpath

    def __iter__(self) -> tuple[M, str]:
        return (self.manager, self.relpath)


class ManagerReloader:
    """Class to manage the reloading of a reduced Manager"""

    def __new__(cls, protocol: str, config):
        # This will create a new manager if it doesn't exist of fetch the one globally created
        return Manager.connect(protocol, **config)


class Manager(AbstractManager):
    """Manager Abstract base class - expressed the interface of a Manager which governs a storage
    option and allows extraction and placement of files in that storage container

    """

    SEPARATOR = os.sep
    SEPARATORS = ["\\", "/"]
    ISOLATED = False
    SAFE_FILE_OVERWRITE = False
    SAFE_DIRECTORY_OVERWRITE = False
    SUPPORTS_METADATA: bool = False

    _READ_ONLY_MODES = ["r", "rb"]
    _MULTI_SEP_REGEX = re.compile(r"(\\{2,})|(\/{2,})")
    _RELPATH_REGEX = re.compile(r"^([a-zA-Z0-9]+:)?([/\\\w\.!-_*'() ]*)$")

    # Parsed URL tuple definition

    __MANAGERS = {}
    __INITIALISED_MANAGERS = {}  # TODO replace with weaklink dict

    @classmethod
    def _clearManagerCache(cls):
        cls.__MANAGERS = {}
        cls.__INITIALISED_MANAGERS = {}

    @classmethod
    def find(cls, manager_name: str) -> type[Self]:
        """Fetch the `Manager` class hosted on the 'stow_managers' entrypoint with
        the given name `manager` entry name.

        Args:
            manager_name: The name of the `Manager` class to be returned

        Returns:
            Manager: The `Manager` class for the manager name provided

        Raises:
            ValueError: In the event that a manager with the provided name couldn't be found
        """

        # Get the manager class for the manager type given - load the manager type if not already loaded
        lower_manager_name = manager_name.lower()

        if lower_manager_name in cls.__MANAGERS:
            mClass = cls.__MANAGERS[lower_manager_name]

        else:
            foundManagerNames = []

            for entry_point in entry_points().select(group="stow_managers"):
                foundManagerNames.append(entry_point.name)

                if entry_point.name == lower_manager_name:
                    mClass = cls.__MANAGERS[lower_manager_name] = entry_point.load()
                    break

            else:
                raise ValueError(
                    f"Couldn't find a manager called '{manager_name}'"
                    f" - found {len(foundManagerNames)} managers: {foundManagerNames}"
                )

        return mClass

    @staticmethod
    def _managerIdentifierCalculator(manager_key: str, arguments: dict) -> int:
        identifier = hash(
            (
                manager_key,
                "-".join(
                    [
                        f"{k}-{v}"
                        for k, v in sorted(arguments.items(), key=lambda x: x[0])
                    ]
                ),
            )
        )
        return identifier

    @classmethod
    def connect(cls, manager_name: str, **kwargs) -> Self:
        """Find and connect to a `Manager` using its name (entrypoint name) and return an instance of that `Manager`
        initialised with the kwargs provided. A path can be provided as the location on the manager for a sub manager to be
        created which will be returned instead.

        Args:
            manager_name: The name of the manager class
            **kwargs: Keyworded arguments to be passed to the Manager init

        Returns:
            Manager: A storage manager or sub manager which can be used to put and get artefacts

        Note:
            References to `Manager` created by this method are stored to avoid multiple definitions of managers on similar
            locations.

            The stateless interface uses this method as the backend for its functions and as such you can fetch any active
            session by using this function rather than initalising a `Manager` directly
        """

        identifier = cls._managerIdentifierCalculator(manager_name, kwargs)
        if identifier in cls.__INITIALISED_MANAGERS:
            return cls.__INITIALISED_MANAGERS[identifier]

        # Find the class for the manager and initialise it with the arguments
        managerObj = cls.find(manager_name)(**kwargs)

        # Get the config for the manager given the defaults
        config = managerObj.config

        # Record against the identifier the mananger object for
        cls.__INITIALISED_MANAGERS[identifier] = managerObj
        cls.__INITIALISED_MANAGERS[
            cls._managerIdentifierCalculator(manager_name, config)
        ] = managerObj

        return managerObj

    @classmethod
    @functools.lru_cache
    def parseURL(cls, stowURL: str, default_manager=None) -> ParsedURL:
        """Parse the passed stow URL and return a ParsedURL a named tuple of manager and relpath

        Example:
            manager, relpath = stow.parseURL("s3://example-bucket/path/to/file)

            result = stow.parseURL("s3://example-bucket/path/to/file)
            result.manager
            result.relpath

        Args:
            stowURL: The path to be parsed and manager identified

        Returns:
            typing.NamedTuple: Holding the manager and relative path of
        """

        # Parse the url provided
        parsedURL = urllib.parse.urlparse(stowURL)

        # Handle protocol managers vs local file system
        if len(parsedURL.scheme) > 1:
            manager = cls.find(parsedURL.scheme)
            scheme = parsedURL.scheme

        elif default_manager is not None:
            return ParsedURL(default_manager, stowURL)

        else:
            manager = cls.find("FS")
            scheme = "FS"

        # Get the signature for the manager from the url
        signature, relpath = manager._signatureFromURL(parsedURL)

        # Has to use connect otherwise it will just create lots and lots of new managers
        return ParsedURL(cls.connect(scheme, **signature), relpath)

    def __contains__(self, artefact: ArtefactOrPathLike) -> bool:
        return self.exists(artefact)

    def __getitem__(self, path: str) -> ArtefactType:
        """Fetch an artefact from the manager. In the event that it hasn't been cached, look it up on the underlying
        implementation and return a newly created object. If it doesn't exist raise an error

        Args:
            managerPath: The manager relative path to fine the artefact with

        Returns:
            artefact: The artefact at the provided location path

        Raises:
            ArtefactNotFound: In the event that the path does not exist
        """

        log.debug("fetching stat data for %s", path)
        artefact = self._identifyPath(path)
        if artefact is None:
            raise exceptions.ArtefactNotFound(f"No artefact exists at: {path}")
        return artefact

    def __reduce__(self):
        return (
            ManagerReloader,
            (
                self.protocol,
                self.config,
            ),
        )

    def _ensurePath(self, artefact: ArtefactOrPathLike) -> str:
        """Collapse artefact into path - Convert an artefact into a path or return. This returns
        the manager relative path instead. To be used when the response is to be in turns of the
        manager. For simple checks, artefacts can be used directly (which uses the abspath)

        Args:
            artefact: The artefact to be ensured is a path str
        """
        return artefact.__fspath__() if isinstance(artefact, os.PathLike) else artefact

    @staticmethod
    def _freezeMetadata(metadata: Metadata, artefact: ArtefactType) -> FrozenMetadata:

        frozenMetadata = {}

        for key, value in metadata.items():
            if callable(value):
                val = value(artefact)
                if isinstance(val, str):
                    frozenMetadata[key] = val

            else:
                frozenMetadata[key] = str(value)

        return frozenMetadata

    @overload
    def _splitArtefactForm(
        self,
        artefact: ArtefactType,
        load: bool = ...,
        require: bool = ...,
        external: bool = ...,
    ) -> tuple[Self, File | Directory, str]: ...
    @overload
    def _splitArtefactForm(
        self,
        artefact: StrOrPathLike | None,
        load: bool = ...,
        require: typing.Literal[True] = ...,
        external: bool = ...,
    ) -> tuple[Self, File | Directory, str]: ...
    @overload
    def _splitArtefactForm(
        self,
        artefact: StrOrPathLike | None,
        load: bool = ...,
        require: bool = ...,
        external: bool = ...,
    ) -> tuple[Self, File | Directory | None, str]: ...
    def _splitArtefactForm(
        self,
        artefact: ArtefactOrPathLike | str | None,
        load: bool = True,
        require: bool = True,
        external: bool = True,
    ) -> tuple[Self, File | Directory | None, str]:
        """Convert the incoming object which could be either an artefact or relative path into a standardised form for
        both such that functions can be easily convert and use what they require

        Args:
            artObj (ArtefactOrPathLike): Either the artefact object or it's relative path to be standardised
            load (bool): Whether to load the object if it exists
            require (bool): Require that the object exists. If False then None when object doesn't exist

        Returns:
            Artefact or None: the artefact object or None if it doesn't exists and require is False
            str: The relative path of the object/the passed value
        """

        if isinstance(artefact, (File, Directory)):
            return artefact._manager, artefact, artefact.path  # type: ignore

        else:
            if self.__class__ == Manager:
                external = True

            obj = None
            default_manager = None if external else self

            if artefact is None:
                if external:
                    manager = self.connect("FS")
                else:
                    manager = self
                path = manager._cwd()

            elif isinstance(artefact, (os.PathLike, str)):
                parsedUrl = self.parseURL(
                    os.fspath(artefact), default_manager=default_manager
                )
                manager, path = parsedUrl.manager, parsedUrl.relpath

            else:
                t = type(artefact)
                raise TypeError(
                    f"Artefact reference must be either `stow.Artefact` or string not type {t}"
                )

            if load or require:
                try:
                    obj = manager[path]

                except exceptions.ArtefactNotFound:
                    if require:
                        raise

            return manager, obj, path

    def _get_content_type(self, path: str) -> str:
        """Get the content type for the path given"""
        contentType, _ = mimetypes.guess_type(path)
        contentType = contentType or "application/octet-stream"
        return contentType

    def _set_content_type(self, path: str, content_type: str) -> str:
        """Set the content type of the file"""
        raise NotImplementedError(
            "Manager does not have an method for changing the content-type for the path given"
        )

    def manager(self, artefact: ArtefactOrPathLike) -> Self:
        """Fetch the manager object for the artefact

        Params:
            artefact: The artefact whose manager is to be returned

        Returns:
            Manager: The Manager that produced the artefact
        """
        return self._splitArtefactForm(artefact, external=False)[0]

    @overload
    def artefact(self, path: ArtefactOrPathLike, *, type: type[File]) -> File: ...
    @overload
    def artefact(
        self, path: ArtefactOrPathLike, *, type: type[Directory]
    ) -> Directory: ...
    @overload
    def artefact(self, path: ArtefactOrPathLike) -> ArtefactType: ...
    def artefact(
        self, path: ArtefactOrPathLike, *, type: type[ArtefactType] | None = None
    ) -> ArtefactType:
        """Fetch an artefact object for the given path

        Args:
            path: Path (or URL) to the artefact
            type: Require the artefact to be of this type

        Returns:
            Arefact: The artefact object

        Raises:
            ArtefactNotFound: In the event that no artefact exists at the location given
        """
        return self._splitArtefactForm(path, external=False)[1]

    def abspath(self, artefact: ArtefactOrPathLike) -> str:
        """Return a normalized absolute version of the path or artefact given.

        Args:
            artefact: The path or object whose path is to be made absolute and returned

        Returns:
            str: the absolute path of the artefact provided

        Raises:
            ValueError: Cannot make a remote artefact object's path absolute
        """
        manager, _, path = self._splitArtefactForm(
            artefact, load=False, require=False, external=False
        )
        return manager._abspath(path)

    def basename(self, artefact: ArtefactOrPathLike) -> str:
        """Return the base name of an artefact or path. This is the second element of the pair returned by passing path
        to the function `split()`.

        Args:
            artefact: The path or object whose path is to have its base name extracted

        Returns:
            str: the basename
        """
        return os.path.basename(self._ensurePath(artefact))

    def name(self, artefact: ArtefactOrPathLike) -> str:
        """Return the name of an artefact or path (basename without extension).

        Args:
            artefact: The path or object whose path is to have its base name extracted

        Returns:
            str: the name e.g. /hello/there.txt => there
        """
        basename = os.path.basename(self._ensurePath(artefact))
        index = basename.rfind(".")
        if index != -1:
            return basename[:index]
        return basename

    def extension(self, artefact: ArtefactOrPathLike) -> str:
        """Return the extension of an artefact or path.

        Args:
            artefact: The path or object whose path is to have its base name extracted

        Returns:
            str: the extension e.g. /hello/there.txt => txt
        """

        basename = os.path.basename(self._ensurePath(artefact))
        index = basename.rfind(".")
        if index != -1:
            return basename[index + 1 :]
        return ""

    def commonpath(self, paths: Iterable[ArtefactOrPathLike]) -> str:
        """Return the longest common sub-path of each pathname in the sequence paths

        Examples:
            commonpath(["/foo/bar", "/foo/ban/pip"]) == "/foo"

        Args:
            paths: Artefact/paths who will have their paths comparied to find a common path

        Returns:
            str: A valid owning directory path that is the shared owning directory for all paths

        Raises:
            ValueError: If there is no crossover at all
        """
        return os.path.commonpath([self._ensurePath(path) for path in paths])

    def commonprefix(self, paths: Iterable[ArtefactOrPathLike]) -> str:
        """Return the longest common string literal for a collection of path/artefacts

        Examples:
            commonpath(["/foo/bar", "/foo/ban/pip"]) == "/foo/ba"

        Args:
            paths: Artefact/paths who will have their paths comparied to find a common path

        Returns:
            str: A string that all paths startwith (may be empty string)
        """
        return os.path.commonprefix([self._ensurePath(path) for path in paths])

    def dirname(self, artefact: ArtefactOrPathLike) -> str:
        """Return the directory name of path or artefact. Preserve the protocol of the path if a protocol is given

        Args:
            artefact: The artefact or path whose directory path is to be returned

        Returns:
            str: The directory path for the holding directory of the artefact
        """

        # Covert the path - do not parse the path
        path = self._ensurePath(artefact)

        if path.find(":") == -1:
            # Path with no protocol and therefore no need to url parse
            return os.path.dirname(path)

        else:
            # Preserve protocol (if there is one) - dirname the path
            result = urllib.parse.urlparse(path)
            return urllib.parse.ParseResult(
                result.scheme,
                result.netloc,
                os.path.dirname(result.path),
                result.params,
                result.query,
                result.fragment,
            ).geturl()

    @staticmethod
    def expanduser(path: str) -> str:
        """On Unix and Windows, return the argument with an initial component of ~ or ~user replaced by that user’s
        home directory.

        On Unix, an initial ~ is replaced by the environment variable HOME if it is set; otherwise the current user’s
        home directory is looked up in the password directory through the built-in module pwd. An initial ~user is
        looked up directly in the password directory.

        On Windows, USERPROFILE will be used if set, otherwise a combination of HOMEPATH and HOMEDRIVE will be used.
        An initial ~user is handled by stripping the last directory component from the created user path derived above.

        If the expansion fails or if the path does not begin with a tilde, the path is returned unchanged.

        Args:
            path: the path which may contain a home variable indicator to be expanded

        Returns:
            str: A path with the home path factored in - if applicable
        """
        return os.path.expanduser(path)

    @staticmethod
    def expandvars(path: str):
        """Return the argument with environment variables expanded. Substrings of the form $name or ${name} are
        replaced by the value of environment variable name. Malformed variable names and references to non-existing
        variables are left unchanged.

        On Windows, %name% expansions are supported in addition to $name and ${name}.

        Args:
            path: A path which might contain variables to be expanded

        Returns:
            str: A string with any environment variables added
        """
        return os.path.expandvars(path)

    @staticmethod
    def isabs(path: str) -> bool:
        """Return True if path is an absolute pathname.
        On Unix, that means it begins with a slash,
        on Windows that it begins with a (back)slash after chopping off a potential drive letter.

        Args:
            path: the path to be checked for being absolute
        """
        return os.path.isabs(path)

    def isfile(self, artefact: ArtefactOrPathLike) -> bool:
        """Check if the artefact provided is a file

        Args:
            artefact: The artefact to be checked

        Returns:
            Bool: True or False in answer to the question
        """
        return isinstance(
            self._splitArtefactForm(artefact, require=False, external=False)[1], File
        )

    def isdir(self, artefact: ArtefactOrPathLike) -> bool:
        """Check if the artefact provided is a directory

        Args:
            artefact: The artefact to be checked

        Returns:
            Bool: True or False in answer to the question
        """
        return isinstance(
            self._splitArtefactForm(artefact, require=False, external=False)[1],
            Directory,
        )

    def islink(self, artefact: ArtefactOrPathLike) -> bool:
        """Check if the artefact provided is a link

        Will check for local managers but will default to False for remote managers

        Args:
            artefact: The artefact to be checked

        Returns:
            Bool: True or False in answer to the question
        """
        manager, _, path = self._splitArtefactForm(
            artefact, load=False, require=False, external=False
        )
        return manager._isLink(path)

    def ismount(self, artefact: ArtefactOrPathLike) -> bool:
        """Check if the artefact provided is a link

        Will check for local managers but will default to False for remote managers

        Args:
            artefact: The artefact to be checked

        Returns:
            Bool: True or False in answer to the question
        """
        manager, _, path = self._splitArtefactForm(artefact, load=False, require=False)
        return manager._isMount(path)

    def getctime(self, artefact: ArtefactOrPathLike) -> float:
        """Get the created time for the artefact as a UTC timestamp

        Args:
            artefact: the artefact whose creation datetime is to be returned

        Returns:
            timestamp: a float timestamp of creation time if manager holds such information else None

        Raises:
            ArtefactNotFound: If there is no artefact at the location
            ArtefactMetadataUndefined: The storage medium does not record artefact create time.
        """
        try:
            return self._splitArtefactForm(artefact, require=True, external=False)[
                1
            ].createdTime.timestamp()
        except:
            raise exceptions.ArtefactMetadataUndefined(
                f"Artefact {artefact} does not have a created time recorded"
            )

    def getmtime(self, artefact: ArtefactOrPathLike) -> float:
        """Get the modified time for the artefact as a UTC timestamp

        Args:
            artefact: the artefact whose modified datetime is to be returned

        Returns:
            timestamp: a float timestamp of modified time if manager holds such information else
                None

        Raises:
            ArtefactNotFound: If there is no artefact at the location
        """
        try:
            return self._splitArtefactForm(artefact, require=True, external=False)[
                1
            ].modifiedTime.timestamp()  # type: ignore
        except AttributeError:
            raise exceptions.ArtefactMetadataUndefined(
                f"Artefact {artefact} does not have a modified time recorded"
            )

    def _setmtime(self, *args, **kwargs):
        raise NotImplementedError(
            f"Managers of type {type(self)} do not support modified time updates"
        )

    def setmtime(
        self, artefact: ArtefactOrPathLike, _datetime: float | datetime.datetime
    ) -> datetime.datetime:
        """Update the artefacts modified time

        Args:
            artefact (Artefact): The artefact to update
            _datetime (float, datetime): The time to set against the artefact
        """
        mtime, _ = self.set_artefact_time(artefact, modified_datetime=_datetime)
        return mtime

    def getatime(self, artefact: ArtefactOrPathLike) -> float:
        """Get the accessed time for the artefact as a UTC timestamp

        Args:
            artefact: the artefact whose accessed datetime is to be returned

        Returns:
            timestamp: a float timestamp of accessed time if manager holds such information else
                None

        Raises:
            ArtefactNotFound: If there is no artefact at the location
        """
        try:
            return self._splitArtefactForm(artefact, require=True, external=False)[
                1
            ].accessedTime.timestamp()
        except:
            raise exceptions.ArtefactMetadataUndefined(
                f"Artefact {artefact} does not have a accessed time recorded"
            )

    def _setatime(self, *args, **kwargs):
        raise NotImplementedError(
            f"Managers of type {type(self)} do not support access time updates"
        )

    def setatime(
        self, artefact: ArtefactOrPathLike, _datetime: float | datetime.datetime
    ) -> datetime.datetime:
        """Update the artefacts access time

        Args:
            artefact (Artefact): The artefact to update
            _datetime (float, datetime): The time to set against the artefact
        """
        _, atime = self.set_artefact_time(artefact, accessed_datetime=_datetime)
        return atime

    def _set_artefact_time(
        self,
        artefact: ArtefactOrPathLike,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
    ) -> tuple[datetime.datetime, datetime.datetime]:
        raise NotImplementedError(
            f"Manager {self} does not implement setting artefact modified or accessed times"
        )

    def set_artefact_time(
        self,
        artefact: ArtefactOrPathLike,
        modified_datetime: TimestampLike | None = None,
        accessed_datetime: TimestampLike | None = None,
    ) -> tuple[datetime.datetime, datetime.datetime]:
        """Update the artefacts access time"""
        manager, artefact, _ = self._splitArtefactForm(
            artefact, require=True, external=False
        )
        return manager._set_artefact_time(
            artefact, modified_datetime, accessed_datetime
        )

    def get_tags(self, artefact: ArtefactOrPathLike) -> dict[str, str]:
        """Return the tags set on an artefact.

        Args:
            artefact: The artefact or path whose tags are fetched

        Returns:
            dict[str, str]: The artefact's tags

        Raises:
            NotImplementedError: If the artefact's manager does not support tags
        """
        manager, artefact, _ = self._splitArtefactForm(
            artefact, load=False, require=True, external=False
        )
        return manager._get_tags(artefact)

    def set_tags(
        self, artefact: ArtefactOrPathLike, metadata: Metadata
    ) -> dict[str, str]:
        """Replace the tags on an artefact.

        Args:
            artefact: The artefact or path to tag - it must exist
            metadata: The tags to set. Values may be callables taking the artefact and returning a string

        Returns:
            dict[str, str]: The tags now set on the artefact

        Raises:
            NotImplementedError: If the artefact's manager does not support tags
        """
        manager, artefact, _ = self._splitArtefactForm(
            artefact, load=False, require=True, external=False
        )
        return manager._set_tags(artefact, metadata)

    def get_metadata(self, artefact: ArtefactOrPathLike) -> dict[str, str]:
        """Return the metadata stored with an artefact.

        Args:
            artefact: The artefact or path whose metadata is fetched

        Returns:
            dict[str, str]: The artefact's metadata

        Raises:
            NotImplementedError: If the artefact's manager does not support metadata
        """
        manager, artefact, _ = self._splitArtefactForm(
            artefact, load=False, require=True, external=False
        )
        return manager._get_metadata(artefact)

    def set_metadata(
        self, artefact: ArtefactOrPathLike, metadata: Metadata
    ) -> dict[str, str]:
        """Replace the metadata stored with an artefact.

        Args:
            artefact: The artefact or path to update - it must exist
            metadata: The metadata to set. Values may be callables taking the artefact and returning a string

        Returns:
            dict[str, str]: The metadata now set on the artefact

        Raises:
            NotImplementedError: If the artefact's manager does not support metadata
        """
        manager, artefact, _ = self._splitArtefactForm(
            artefact, load=False, require=True, external=False
        )
        return manager._set_metadata(artefact, metadata)

    def exists(self, *artefacts: ArtefactOrPathLike) -> bool:
        """Return true if the given artefact is a member of the manager, or the path is correct for the manager and it
        leads to a File or Directory.

        Does not handle protocols

        Args:
            artefacts: Artefacts or paths whose existence is to be checked - all must exist

        Returns:
            bool: True if artefact exists else False
        """
        for artefact in artefacts:
            manager, _, path = self._splitArtefactForm(
                artefact, load=False, require=False, external=False
            )
            if not manager._exists(path):
                return False
        return True

    def lexists(self, artefact: ArtefactOrPathLike) -> bool:
        """Return true if the given artefact is a member of the manager, or the path is correct for the manager and it
        leads to a File or Directory.

        Does not handle protocols

        Args:
            artefact: Artefact or path whose existence is to be checked

        Returns:
            bool: True if artefact exists else False
        """
        return os.path.lexists(artefact)

    # @classmethod
    def join(
        self, *paths: ArtefactOrPathLike, separator=None, joinAbsolutes: bool = False
    ) -> str:
        """Join one or more path components intelligently. The return value is the concatenation of path and any
        members of *paths with exactly one directory separator following each non-empty part except the last,
        meaning that the result will only end in a separator if the last part is empty. If a component is an absolute
        path, all previous components are thrown away and joining continues from the absolute path component.

        Protocols/drive letters are perserved in the event that an absolute is passed in.

        Args:
            *paths: segments of a path to be joined together
            separator: The character to be used to join the path segments
            joinAbsolutes: Whether to stick to normal behaviour continue from absolute paths or join them in series

        Returns:
            str: A joined path
        """
        if not paths:
            return ""

        separator = separator or self.SEPARATOR

        parsedResult = None  # Store the network information while path is joined
        joined = ""  # Constructed path

        for segment in paths:
            if isinstance(segment, os.PathLike):
                segment = os.fspath(segment)

            if not segment:
                continue

            # Identify and record the last full
            presult = urllib.parse.urlparse(segment)
            if presult.scheme:
                parsedResult = presult
                segment = presult.path

            if joined:
                # A path is in the midst of being created

                if any(segment.startswith(sep) for sep in self.SEPARATORS):
                    if joinAbsolutes:
                        joined = joined.rstrip("\\/") + segment

                    else:
                        joined = segment

                else:
                    if any(joined.endswith(sep) for sep in self.SEPARATORS):
                        joined += segment

                    else:
                        joined += separator + segment

            else:
                joined = segment

        # Add back in the protocol if given
        if parsedResult:
            return urllib.parse.ParseResult(
                parsedResult.scheme,
                parsedResult.netloc,
                joined,
                parsedResult.params,
                parsedResult.query,
                parsedResult.fragment,
            ).geturl()

        return joined

    @staticmethod
    def normcase(path: str) -> str:
        """Normalize the case of a pathname. On Windows, convert all characters in the pathname to lowercase, and also
        convert forward slashes to backward slashes. On other operating systems, return the path unchanged.

        Args:
            path: path to normalise

        Returns:
            str: the path normalised
        """
        return os.path.normcase(path)

    @staticmethod
    def normpath(path: StrOrPathLike) -> str:
        """Normalize a pathname by collapsing redundant separators and up-level references so that A//B, A/B/, A/./B
        and A/foo/../B all become A/B.

        Args:
            path: the path whose to be

        Returns:
            str: The path transformed
        """
        # Check that the url is for a remote manager
        url = urllib.parse.urlparse(os.fspath(path))
        if url.scheme and url.netloc:
            # URL with protocol
            return urllib.parse.ParseResult(
                url.scheme,
                url.netloc,
                os.path.normpath(url.path).replace("\\", "/"),
                url.params,
                url.query,
                url.fragment,
            ).geturl()

        # Apply the normal path - method to the path
        return os.path.normpath(path)

    def realpath(self, path: str) -> str:
        """Return the canonical path of the specified filename, eliminating any symbolic links encountered in the path
        (if they are supported by the operating system).

        Args:
            path: the path to have symbolic links corrected

        Returns:
            str: the path with the symbolic links corrected
        """
        return os.path.realpath(path)

    def relpath(
        self,
        path: StrOrPathLike,
        start: StrOrPathLike = os.curdir,
        separator: str = os.sep,
    ) -> str:
        """Return a relative filepath to path either from the current directory or from an optional start directory

        Args:
            path: the path to be made relative
            start: the location to become relative to
        """
        relpath = os.path.relpath(path, start)
        return relpath if separator == os.sep else relpath.replace(os.sep, separator)

    def samefile(
        self, artefact1: ArtefactOrPathLike, artefact2: ArtefactOrPathLike
    ) -> bool:
        """Check if provided artefacts are represent the same data on disk

        Args:
            artefact1: An artefact object or path
            artefact2: An artefact object or path

        Returns:
            bool: True if the artefacts are the same
        """
        return os.path.samefile(artefact1, artefact2)

    @staticmethod
    def sameopenfile(handle1: int, handle2: int) -> bool:
        """Return True if the file descriptors fp1 and fp2 refer to the same file."""
        return os.path.sameopenfile(handle1, handle2)

    def samestat(self, artefact1: os.stat_result, artefact2: os.stat_result) -> bool:
        """Check if provided artefacts are represent the same data on disk

        Args:
            artefact1: An artefact object or path
            artefact2: An artefact object or path

        Returns:
            bool: True if the artefacts are the same
        """
        return os.path.samestat(artefact1, artefact2)

    def split(self, artefact: ArtefactOrPathLike) -> tuple[str, str]:
        """Split the pathname path into a pair, (head, tail) where tail is the last pathname component and head is
        everything leading up to that.

        Args:
            artefact: the artefact to be split

        Returns:
            (dirname, basename): the split parts of the artefact
        """
        path = artefact.path if isinstance(artefact, Artefact) else artefact
        return (self.dirname(path), self.basename(path))

    def splitdrive(self, path: str) -> tuple[str, str]:
        """Split the pathname path into a pair (drive, tail) where drive is either a mount point or the empty string.

        Args:
            path: the path whose mount point/drive is to be removed

        Returns:
            (drive, path): tuple with drive string separated from the path
        """

        return os.path.splitdrive(path)

    def splitext(self, artefact: ArtefactOrPathLike) -> tuple[str, str]:
        """Split the pathname path into a pair (root, ext) such that root + ext == path, and ext is empty or begins
        with a period and contains at most one period.

        Args:
            artefact: the artefact to have the extension extracted

        Returns:
            (root, ext): The root path without the extension and the extension
        """
        return os.path.splitext(artefact)

    def digest(
        self,
        artefact: File | str,
        algorithm: HashingAlgorithm = HashingAlgorithm.MD5,
    ):
        """Return the hex digest of a file's contents, computed by its manager where possible.

        Args:
            artefact: The file or path to hash
            algorithm: The hashing algorithm to use

        Returns:
            str: The hex digest

        Raises:
            TypeError: If the artefact is a directory
            NotImplementedError: If the manager cannot provide the algorithm (S3 does not support MD5)
        """
        manager, obj, _ = self._splitArtefactForm(artefact, external=False)
        if isinstance(obj, File):
            return manager._digest(obj, algorithm)

        else:
            raise TypeError(f"Cannot get file digest for directory {obj}")

    # ------------------------------------------------------------------------------------------------------ transfers
    # The async methods (aget/aput/acp/amv/arm/async_sync/aiterls) hold the implementation. Blocking SDK calls run on
    # stow's I/O thread pool (see `stow.runtime`), and each coroutine only returns once every piece of work it started
    # has finished. The sync methods run the async ones to completion on stow's background event loop.
    #
    # Every transfer accepts `max_concurrency` to cap the number of in-flight tasks for that call (default: the
    # runtime's `max_concurrency`, see `stow.get_runtime().configure`).

    @overload
    def get(
        self,
        source: ArtefactOrPathLike,
        destination: None = None,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        max_concurrency: int | None = None,
    ) -> bytes: ...

    @overload
    def get(
        self,
        source: ArtefactOrPathLike,
        destination: str,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType: ...

    def get(
        self,
        source: ArtefactOrPathLike,
        destination: str | None = None,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType | bytes:
        """Get an artefact from a local or remote source and download the artefact either to a local artefact or as bytes

        Args:
            source (Artefact|str): The source artefact to be downloaded
            destination (str): The local path to write the artefact. If None return file as bytes
            overwrite (bool): local directory protection - to overwrite a directory with overwrite must be True
            max_concurrency (int): Cap on in-flight transfers for this call

        Return:
            Artefact|bytes: The local artefact downloaded, or the bytes of the source artefact.
        """
        return get_runtime().run(
            self.aget(
                source,
                destination,
                overwrite,
                callback=callback,
                modified_time=modified_time,
                accessed_time=accessed_time,
                max_concurrency=max_concurrency,
            )
        )

    @overload
    async def aget(
        self,
        source: ArtefactOrPathLike,
        destination: None = None,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        max_concurrency: int | None = None,
    ) -> bytes: ...

    @overload
    async def aget(
        self,
        source: ArtefactOrPathLike,
        destination: str,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType: ...

    async def aget(
        self,
        source: ArtefactOrPathLike,
        destination: str | None = None,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType | bytes:
        """Async version of [`get`][stow.manager.Manager.get], which documents the arguments."""
        runtime = get_runtime()

        with concurrency_limit(max_concurrency):
            manager, obj, _ = await runtime.to_thread(
                self._splitArtefactForm, source, external=False
            )

            if destination is None:
                if not isinstance(obj, File):
                    raise exceptions.ArtefactTypeError(
                        f"Cannot get file bytes of {obj}"
                    )
                return await manager._agetBytes(obj, callback=callback)

            localManager: Manager = self.connect("FS")
            destinationAbspath = os.path.join(os.getcwd(), destination)

            # Remove or raise issue for a local artefact at the location where the get is called
            if os.path.exists(destinationAbspath):
                await localManager.arm(destinationAbspath, recursive=overwrite)
            else:
                os.makedirs(self.dirname(destinationAbspath), exist_ok=True)

            await manager._aget(
                obj,
                destinationAbspath,
                callback=callback,
                modified_time=utils.timestampToFloatOrNone(modified_time),
                accessed_time=utils.timestampToFloatOrNone(accessed_time),
            )

            return PartialArtefact(localManager, destinationAbspath)

    async def _aoverwrite(
        self,
        manager: Manager,
        artefact: ArtefactType | None,
        overwrite: bool,
        callback: AbstractCallback,
    ):
        """Prepare `artefact` to be overwritten - raise if not permitted, else remove it if the manager requires"""

        if artefact is None:
            return

        if isinstance(artefact, File):
            if manager.SAFE_FILE_OVERWRITE:
                return
        else:
            isEmpty = await get_runtime().to_thread(artefact.isEmpty)
            if not overwrite and not isEmpty:
                raise exceptions.OperationNotPermitted(
                    f"Cannot overwrite {artefact} as it is not empty - pass overwrite=True"
                )

            if manager.SAFE_DIRECTORY_OVERWRITE:
                return

        await self.arm(
            artefact, recursive=overwrite, callback=callback, ignore_missing=True
        )

    @overload
    def put(
        self,
        source: File | bytes,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        content_type: str | None = None,
        storage_class: StorageClass | None = None,
        max_concurrency: int | None = None,
    ) -> File: ...

    @overload
    def put(
        self,
        source: Directory,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        content_type: str | None = None,
        storage_class: StorageClass | None = None,
        max_concurrency: int | None = None,
    ) -> Directory: ...

    @overload
    def put(
        self,
        source: ArtefactOrPathLike,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        content_type: str | None = None,
        storage_class: StorageClass | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType: ...

    def put(
        self,
        source: ArtefactOrPathLike | bytes,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        content_type: str | None = None,
        storage_class: StorageClass | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType:
        """Put a local artefact onto the remote at the location given.

        Args:
            source (Artefact, str, bytes): The artefact to be put, either artefact, path to file or file bytes.
            destination (Artefact, str): The artefact of the location object or the path to destination.
            overwrite (bool): Protection against overwritting directories
            tags (Dict[str,str]): Tags to write with the file artefacts
            metadata (Dict[str,str]): A dictionary of metadata to write with the file artefact
            callback (AbstractCallback): A callback method to monitor file upload progress
            modified_time (Optional[datetime.datetime]): The modified time of the new artefact (if manager supports)
            accessed_time (Optional[datetime.datetime]): The accessed time of the new artefact (if manager supports)
            max_concurrency (int): Cap on in-flight transfers for this call

        Returns:
            Artefact: The artefact that was put
        """
        return get_runtime().run(
            self.aput(
                source,
                destination,
                overwrite,
                callback=callback,
                tags=tags,
                metadata=metadata,
                modified_time=modified_time,
                accessed_time=accessed_time,
                content_type=content_type,
                storage_class=storage_class,
                max_concurrency=max_concurrency,
            )
        )

    async def aput(
        self,
        source: ArtefactOrPathLike | bytes,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        content_type: str | None = None,
        storage_class: StorageClass | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType:
        """Async version of [`put`][stow.manager.Manager.put], which documents the arguments."""
        runtime = get_runtime()

        with concurrency_limit(max_concurrency):
            destinationManager, destinationObj, destinationPath = (
                await runtime.to_thread(
                    self._splitArtefactForm, destination, require=False, external=False
                )
            )

            if isinstance(source, (bytes, bytearray, memoryview)):
                await self._aoverwrite(
                    destinationManager, destinationObj, overwrite, callback
                )
                return await destinationManager._aputBytes(
                    source,
                    destinationPath,
                    tags=tags,
                    metadata=metadata,
                    callback=callback,
                    modified_time=utils.timestampToFloatOrNone(modified_time),
                    accessed_time=utils.timestampToFloatOrNone(accessed_time),
                    content_type=content_type,
                    storage_class=storage_class,
                )

            # Validate source before deleting destination
            _, sourceObj, _ = await runtime.to_thread(self._splitArtefactForm, source)

            await self._aoverwrite(
                destinationManager, destinationObj, overwrite, callback
            )

            return await destinationManager._aput(
                sourceObj,
                destinationPath,
                tags=tags,
                metadata=metadata,
                callback=callback,
                modified_time=modified_time,
                accessed_time=accessed_time,
                content_type=content_type,
                storage_class=storage_class,
            )

    def cp(
        self,
        source: ArtefactOrPathLike,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: datetime.datetime | None = None,
        accessed_time: datetime.datetime | None = None,
        storage_class: StorageClass | None = None,
        content_type: str | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType:
        """Copy the artefacts at the source location to the provided destination location. Overwriting items at the
        destination.

        Args:
            source: source path or artefact
            destination: destination path or artefact
            overwrite: Whether to overwrite directories
            max_concurrency: Cap on in-flight transfers for this call

        Returns:
            Artefact: The destination artefact object
        """
        return get_runtime().run(
            self.acp(
                source,
                destination,
                overwrite,
                callback=callback,
                tags=tags,
                metadata=metadata,
                modified_time=modified_time,
                accessed_time=accessed_time,
                storage_class=storage_class,
                content_type=content_type,
                max_concurrency=max_concurrency,
            )
        )

    async def acp(
        self,
        source: ArtefactOrPathLike,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: datetime.datetime | None = None,
        accessed_time: datetime.datetime | None = None,
        storage_class: StorageClass | None = None,
        content_type: str | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType:
        """Async version of [`cp`][stow.manager.Manager.cp], which documents the arguments."""
        return await self._transfer(
            source,
            destination,
            overwrite,
            move=False,
            callback=callback,
            tags=tags,
            metadata=metadata,
            modified_time=modified_time,
            accessed_time=accessed_time,
            storage_class=storage_class,
            content_type=content_type,
            max_concurrency=max_concurrency,
        )

    def mv(
        self,
        source: ArtefactOrPathLike,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        content_type: str | None = None,
        modified_time: datetime.datetime | None = None,
        accessed_time: datetime.datetime | None = None,
        storage_class: StorageClass | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType:
        """Move the artefacts at the source location to the provided destination location. Overwriting items at the
        destination. The source is only removed once everything has been written to the destination.

        Args:
            source: source path or artefact
            destination: destination path or artefact
            overwrite: Whether to overwrite directories
            max_concurrency: Cap on in-flight transfers for this call

        Returns:
            Artefact: The destination artefact object
        """
        return get_runtime().run(
            self.amv(
                source,
                destination,
                overwrite,
                callback=callback,
                tags=tags,
                metadata=metadata,
                content_type=content_type,
                modified_time=modified_time,
                accessed_time=accessed_time,
                storage_class=storage_class,
                max_concurrency=max_concurrency,
            )
        )

    async def amv(
        self,
        source: ArtefactOrPathLike,
        destination: ArtefactOrPathLike,
        overwrite: bool = False,
        *,
        callback: AbstractCallback = DefaultCallback(),
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        content_type: str | None = None,
        modified_time: datetime.datetime | None = None,
        accessed_time: datetime.datetime | None = None,
        storage_class: StorageClass | None = None,
        max_concurrency: int | None = None,
    ) -> ArtefactType:
        """Async version of [`mv`][stow.manager.Manager.mv], which documents the arguments."""
        return await self._transfer(
            source,
            destination,
            overwrite,
            move=True,
            callback=callback,
            tags=tags,
            metadata=metadata,
            modified_time=modified_time,
            accessed_time=accessed_time,
            storage_class=storage_class,
            content_type=content_type,
            max_concurrency=max_concurrency,
        )

    async def _transfer(
        self,
        source: ArtefactOrPathLike,
        destination: ArtefactOrPathLike,
        overwrite: bool,
        *,
        move: bool,
        callback: AbstractCallback,
        tags: Metadata | None,
        metadata: Metadata | None,
        modified_time: TimestampLike | None,
        accessed_time: TimestampLike | None,
        storage_class: StorageClass | None,
        content_type: str | None,
        max_concurrency: int | None,
    ) -> ArtefactType:
        """Shared implementation of `acp` and `amv`"""
        runtime = get_runtime()

        with concurrency_limit(max_concurrency):
            sourceManager, sourceObj, _ = await runtime.to_thread(
                self._splitArtefactForm, source, external=False
            )
            destinationManager, destinationObj, destinationPath = (
                await runtime.to_thread(
                    self._splitArtefactForm, destination, require=False, external=False
                )
            )

            # Prevent the overwriting of a directory without permission
            await self._aoverwrite(
                destinationManager, destinationObj, overwrite, callback
            )

            kwargs = {
                "callback": callback,
                "tags": tags,
                "metadata": metadata,
                "modified_time": utils.timestampToFloatOrNone(modified_time),
                "accessed_time": utils.timestampToFloatOrNone(accessed_time),
                "storage_class": storage_class,
                "content_type": content_type,
            }

            # Managers of the same type can transfer between themselves without downloading the data
            if (
                type(sourceManager) == type(destinationManager)
                and not sourceManager.ISOLATED
            ):
                method = destinationManager._amv if move else destinationManager._acp
                return await method(sourceObj, destinationPath, **kwargs)

            if move:
                return await destinationManager._aput(
                    sourceObj, destinationPath, delete_source=True, **kwargs
                )

            log.warning(
                "Cannot perform copy on manager - defaulting to put for %s->%s",
                source,
                destination,
            )
            return await destinationManager._aput(sourceObj, destinationPath, **kwargs)

    def rm(
        self,
        *artefacts: ArtefactOrPathLike | list[ArtefactOrPathLike],
        recursive: bool = False,
        callback: AbstractCallback = DefaultCallback(),
        ignore_missing: bool = False,
        max_concurrency: int | None = None,
    ) -> None:
        """Remove an artefact from the manager using the artefact object or its relative path. If its a directory,
        remove it if it is empty, or all of its contents if recursive has been set to true.

        Args:
            artefacts (ArtefactOrPathLike): the objects which are to be deleted
            recursive (bool): whether to accept the deletion of a directory which has contents
            ignore_missing (bool): don't raise for artefacts that do not exist
            max_concurrency: Cap on in-flight deletes for this call
        """
        return get_runtime().run(
            self.arm(
                *artefacts,
                recursive=recursive,
                callback=callback,
                ignore_missing=ignore_missing,
                max_concurrency=max_concurrency,
            )
        )

    async def arm(
        self,
        *artefacts: ArtefactOrPathLike | list[ArtefactOrPathLike],
        recursive: bool = False,
        callback: AbstractCallback = DefaultCallback(),
        ignore_missing: bool = False,
        max_concurrency: int | None = None,
    ) -> None:
        """Async version of [`rm`][stow.manager.Manager.rm], which documents the arguments."""
        with concurrency_limit(max_concurrency):
            groupedDeletes = await get_runtime().to_thread(
                self._groupDeletes, artefacts, recursive, ignore_missing
            )

            async with TaskPool() as pool:
                for manager, group in groupedDeletes.items():
                    await pool.spawn(manager._arm, *group, callback=callback)

    def _groupDeletes(
        self,
        artefacts: tuple[ArtefactOrPathLike | list[ArtefactOrPathLike], ...],
        recursive: bool,
        ignore_missing: bool,
    ) -> dict[Self, list[str]]:
        """Validate the targets of an `rm` and group their paths by the manager that will delete them."""

        groupedDeletes: dict[Self, list[str]] = {}

        for artefactOrGroup in artefacts:
            for artefact in (
                artefactOrGroup
                if not isinstance(artefactOrGroup, (str, os.PathLike))
                else (artefactOrGroup,)
            ):
                # Parse the passed arguments into their components - only load if necessary
                manager, obj, path = self._splitArtefactForm(
                    artefact,
                    load=False,
                    require=not ignore_missing or not recursive,
                    external=False,
                )

                if not recursive and isinstance(obj, Directory) and not obj.isEmpty():
                    raise exceptions.OperationNotPermitted(
                        "Cannot delete a container object that isn't empty - set recursive to True to proceed"
                    )

                groupedDeletes.setdefault(manager, []).append(path)

        return groupedDeletes

    def sync(
        self,
        source: File | Directory | str,
        destination: ArtefactOrPathLike,
        *,
        delete: bool = False,
        check_modified_times: bool = True,
        artefact_comparator: typing.Callable[[File, File], bool] | None = None,
        content_type: str | None = None,
        storage_class: StorageClass | None = None,
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: datetime.datetime | None = None,
        accessed_time: datetime.datetime | None = None,
        overwrite: bool = False,
        callback: AbstractCallback = DefaultCallback(),
        max_concurrency: int | None = None,
    ) -> ArtefactType:
        """Put artefacts from the source location into the destination location if they have more recently been edited.

        Args:
            source (Directory): source directory artefact
            destination (Directory): destination directory artefact on the manager
            delete: Togger the deletion of artefacts that are members of the destination which do not conflict with
                the source.
            check_modified_times (bool): Prevent sync even if digest is different, if destination is newer than source
            artefact_comparator: (Callable): Callable used to compare a source and destination object, Should return True when items are equal (which will mean that there is no action to perform)
            max_concurrency: Cap on in-flight transfers for this call

        Raises:
            ArtefactNotFound: In the event that the source directory doesn't exist
        """
        return get_runtime().run(
            self.async_sync(
                source,
                destination,
                delete=delete,
                check_modified_times=check_modified_times,
                artefact_comparator=artefact_comparator,
                content_type=content_type,
                storage_class=storage_class,
                tags=tags,
                metadata=metadata,
                modified_time=modified_time,
                accessed_time=accessed_time,
                overwrite=overwrite,
                callback=callback,
                max_concurrency=max_concurrency,
            )
        )

    async def async_sync(
        self,
        source: File | Directory | str,
        destination: ArtefactOrPathLike,
        *,
        delete: bool = False,
        check_modified_times: bool = True,
        artefact_comparator: typing.Callable[[File, File], bool] | None = None,
        content_type: str | None = None,
        storage_class: StorageClass | None = None,
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        modified_time: datetime.datetime | None = None,
        accessed_time: datetime.datetime | None = None,
        overwrite: bool = False,
        callback: AbstractCallback = DefaultCallback(),
        max_concurrency: int | None = None,
    ) -> ArtefactType:
        """Async version of [`sync`][stow.manager.Manager.sync], which documents the arguments."""
        runtime = get_runtime()

        if not check_modified_times and artefact_comparator is None:
            log.warning(
                f"You are running a sync command with no condition checking at all between {source} and {destination}"
            )

        with concurrency_limit(max_concurrency):
            sourceManager, sourceObj, _ = await runtime.to_thread(
                self._splitArtefactForm, source, require=True, external=False
            )
            destinationManager, destinationObj, destinationPath = (
                await runtime.to_thread(
                    self._splitArtefactForm,
                    destination,
                    require=False,
                    external=False,
                )
            )

            if destinationObj is None:
                log.warning(
                    "Syncing: Destination=%s doesn't exist therefore putting entire source=%s",
                    destinationPath,
                    sourceObj,
                )
                return await destinationManager.aput(
                    source,
                    destinationPath,
                    overwrite=overwrite,
                    callback=callback,
                    tags=tags,
                    metadata=metadata,
                    modified_time=modified_time,
                    accessed_time=accessed_time,
                    storage_class=storage_class,
                )

            if (
                type(sourceManager) == type(destinationManager)
                and not sourceManager.ISOLATED
            ):
                method = destinationManager._acp
            else:
                method = destinationManager._aput

            arguments = {
                "tags": tags,
                "metadata": metadata,
                "modified_time": utils.timestampToFloatOrNone(modified_time),
                "accessed_time": utils.timestampToFloatOrNone(accessed_time),
                "storage_class": storage_class,
                "callback": callback,
                "content_type": content_type,
            }

            async def transfer(artefact: ArtefactType, path: str, replace: bool):
                if replace:
                    await destinationManager._arm(path, callback=callback)
                await method(artefact, path, **arguments)

            async with TaskPool() as pool:
                await self._asyncTree(
                    pool,
                    sourceManager,
                    sourceObj,
                    destinationManager,
                    destinationObj,
                    transfer=transfer,
                    delete=delete,
                    check_modified_times=check_modified_times,
                    artefact_comparator=artefact_comparator,
                    callback=callback,
                    overwrite=overwrite,
                )

            return PartialArtefact(destinationManager, destinationObj.path)

    async def _asyncTree(
        self,
        pool: TaskPool,
        sourceManager: Manager,
        sourceObj: ArtefactType,
        destinationManager: Manager,
        destinationObj: ArtefactType,
        *,
        transfer: typing.Callable[[ArtefactType, str, bool], typing.Awaitable[None]],
        delete: bool,
        check_modified_times: bool,
        artefact_comparator: typing.Callable[[File, File], bool] | None,
        callback: AbstractCallback,
        overwrite: bool,
    ):
        """Compare source against an existing destination, scheduling transfers/deletes on `pool` for differences"""

        callback.reviewing(1)

        if isinstance(destinationObj, File):
            if isinstance(sourceObj, Directory):
                # The source is a directory - we simply replace the file
                await pool.spawn(transfer, sourceObj, destinationObj.path, True)

            elif (
                not check_modified_times
                or destinationObj.modifiedTime < sourceObj.modifiedTime
            ) and (
                artefact_comparator is None
                or not await get_runtime().to_thread(
                    artefact_comparator, sourceObj, destinationObj
                )
            ):
                await pool.spawn(
                    transfer,
                    sourceObj,
                    destinationObj.path,
                    not destinationManager.SAFE_FILE_OVERWRITE,
                )

            else:
                log.debug("%s already synced", destinationObj)

        elif isinstance(sourceObj, File):
            # We are trying to sync a file to a directory - this is a put
            if not overwrite:
                raise exceptions.OperationNotPermitted(
                    f"During sync operation - cannot overwrite directory [{destinationObj}] with file [{sourceObj}] as overwrite has not been set to true"
                )

            await pool.spawn(
                transfer,
                sourceObj,
                destinationObj.path,
                not destinationManager.SAFE_DIRECTORY_OVERWRITE,
            )

        else:
            # Syncing a source directory to a destination directory
            destinationMap = {
                artefact.basename: artefact
                async for artefact in destinationManager.aiterls(destinationObj)
            }

            async for artefact in sourceManager.aiterls(sourceObj):
                if artefact.basename in destinationMap:
                    await self._asyncTree(
                        pool,
                        sourceManager,
                        artefact,
                        destinationManager,
                        destinationMap.pop(artefact.basename),
                        transfer=transfer,
                        delete=delete,
                        check_modified_times=check_modified_times,
                        artefact_comparator=artefact_comparator,
                        callback=callback,
                        overwrite=overwrite,
                    )

                else:
                    callback.reviewing(1)
                    await pool.spawn(
                        transfer,
                        artefact,
                        destinationManager.join(destinationObj.path, artefact.basename),
                        False,
                    )
                    callback.reviewed(artefact.path)

            # Any remaining destination objects were not targets of sync - delete if argument passed
            if delete and destinationMap:
                callback.reviewing(len(destinationMap))
                await pool.spawn(
                    destinationManager._arm,
                    *[artefact.path for artefact in destinationMap.values()],
                    callback=callback,
                )
                callback.reviewed(len(destinationMap))

        callback.reviewed(sourceObj.path)

    def iterls(
        self,
        artefact: Directory | str | None = None,
        recursive: bool = False,
        *,
        ignore_missing: bool = False,
        include_metadata: bool = False,
    ) -> typing.Generator[ArtefactType]:
        """List contents of the directory path/artefact given.

        Args:
            artefact (Directory/str): The Directory artefact or the relpath to the directory to be listed
            recursive (bool): Return subdirectory contents as well
            ignore_missing (bool): Ignore whether the artefact exists, if it doesn't exist return empty generator

        Returns:
            {Artefact}: The artefact objects which are within the directory
        """
        try:
            manager, artPath = self._lsTarget(artefact)
        except exceptions.ArtefactNotFound:
            if ignore_missing:
                return
            raise

        yield from manager._ls(
            artPath, recursive=recursive, include_metadata=include_metadata
        )

    async def aiterls(
        self,
        artefact: Directory | str | None = None,
        recursive: bool = False,
        *,
        ignore_missing: bool = False,
        include_metadata: bool = False,
    ) -> typing.AsyncIterator[ArtefactType]:
        """Async version of [`iterls`][stow.manager.Manager.iterls], which documents the arguments."""
        try:
            manager, artPath = await get_runtime().to_thread(self._lsTarget, artefact)
        except exceptions.ArtefactNotFound:
            if ignore_missing:
                return
            raise

        async for item in manager._als(
            artPath, recursive=recursive, include_metadata=include_metadata
        ):
            yield item

    def _lsTarget(self, artefact: Directory | str | None) -> tuple[Self, str]:
        """Resolve the directory to list - raising if it is a file or missing"""
        manager, artobj, artPath = self._splitArtefactForm(artefact, external=False)
        if not isinstance(artobj, Directory):
            raise TypeError(f"Cannot perform ls action on File artefact: {artobj}")
        return manager, artPath

    def ls(
        self,
        art: Directory | str | None = None,
        recursive: bool = False,
        *,
        ignore_missing: bool = False,
        include_metadata: bool = False,
    ) -> set[File | Directory]:
        """List contents of the directory path/artefact given.

        Args:
            art (Directory/str): The Directory artefact or the relpath to the directory to be listed
            recursive (bool): Return subdirectory contents as well
            ignore_missing: bool = False

        Returns:
            {Artefact}: The artefact objects which are within the directory
        """
        return set(
            self.iterls(
                art,
                recursive,
                ignore_missing=ignore_missing,
                include_metadata=include_metadata,
            )
        )

    async def als(
        self,
        art: Directory | str | None = None,
        recursive: bool = False,
        *,
        ignore_missing: bool = False,
        include_metadata: bool = False,
    ) -> set[File | Directory]:
        """Async version of [`ls`][stow.manager.Manager.ls], which documents the arguments."""
        return {
            artefact
            async for artefact in self.aiterls(
                art,
                recursive,
                ignore_missing=ignore_missing,
                include_metadata=include_metadata,
            )
        }

    def mkdir(
        self, path: str, ignore_exists: bool = True, overwrite: bool = False
    ) -> Directory:
        """Make a directory at the location of the path provided. By default - do nothing in the event that the
        location is already a directory object.

        Args:
            path (str): Relpath to the location where a directory is to be created
            ignore_exists (bool): Whether to do nothing if a directory already exists
            overwrite (bool): Whether to overwrite the directory with an empty directory

        Returns:
            Directory: The directory at the given location - it may have been created as per the call

        Raises:
            OperationNotPermitted: In the event that you try to overwrite a directory that already exists without
                passing the overwrite flag
        """

        try:
            _, artefact, path = self._splitArtefactForm(path, external=False)
            if isinstance(artefact, File):
                raise exceptions.OperationNotPermitted(
                    f"Cannot make a directory as location {path} is a file object"
                )

            if ignore_exists and not overwrite:
                return artefact

        except exceptions.ArtefactNotFound:
            pass

        with tempfile.TemporaryDirectory() as directory:
            return self.put(
                Directory(self.connect("FS"), directory),
                # self._splitArtefactForm(directory)[1],
                path,
                overwrite=overwrite,
            )

    def _mklink(self, *args, **kwargs):
        raise NotImplementedError(f"Manager {self} does not support links")

    def mklink(
        self, source: ArtefactOrPathLike, destination: str, soft: bool = True
    ) -> ArtefactType:
        """Create a symbolic link

        Args:
            source (Artefact): The concrete artefact the link points to
            destination (str): The path of the link - the link location
            soft (bool): Indicate whether the link should be soft (hard being the alternative)

        Returns:
            Artefact: The link artefact object
        """
        manager, _artefact, path = self._splitArtefactForm(
            source, require=False, external=False
        )
        return manager._mklink(path, destination, soft)

    def touch(
        self,
        relpath: ArtefactOrPathLike,
        modified_time: TimestampLike | None = None,
        accessed_time: TimestampLike | None = None,
        *,
        tags: Metadata | None = None,
        metadata: Metadata | None = None,
        content_type: str | None = None,
        storage_class: StorageClass | None = None,
    ) -> File:
        """Perform the linux touch command to create a empty file at the path provided, or for existing files, update
        their modified timestamps as if there where just created.

        Args:
            relpath (str): Path to new file location
        """
        manager, artefact, path = self._splitArtefactForm(
            relpath, require=False, external=False
        )

        if artefact is not None:
            if isinstance(artefact, Directory):
                raise ValueError(f"Cannot touch directory: {artefact}")
            log.debug(
                "artefact=%s already exists - updating artefact times mt=%s at=%s",
                path,
                modified_time,
                accessed_time,
                extra={"method": "touch"},
            )
            try:
                manager._set_artefact_time(
                    artefact, modified_time=modified_time, accessed_time=accessed_time
                )
            except NotImplementedError:
                log.warning(
                    "%s does not support modifying artefact [%s] times",
                    manager,
                    artefact,
                )
            return artefact

        else:
            log.debug(
                "creating artefact=%s with times mt=%s at=%s",
                path,
                modified_time,
                accessed_time,
                extra={"method": "touch"},
            )
            return manager._putBytes(
                b"",
                path,
                tags=tags,
                metadata=metadata,
                callback=DefaultCallback(),
                modified_time=utils.timestampToFloatOrNone(modified_time),
                accessed_time=utils.timestampToFloatOrNone(accessed_time),
                storage_class=storage_class,
                content_type=content_type,
            )

    def open(
        self, artefact: File | str, mode: str = "r", **kwargs
    ) -> typing.IO[typing.AnyStr]:
        """Open a file and create a stream to that file. Expose interface of `open`

        Args:
            artefact: The object that represents the file (or path to the file) to be openned by this manager
            mode: The open method
            kwargs: kwargs to be passed to the interface of open

        Yields:
            io.IOBase: An IO object depending on the mode for interacting with the file
        """

        # Parse the artefact
        shouldLoad = mode in self._READ_ONLY_MODES
        manager, obj, path = self._splitArtefactForm(
            artefact, load=shouldLoad, require=shouldLoad, external=False
        )

        # Setup a localiser for the artefact
        localiser = manager.localise(obj or path)
        abspath = localiser.start()

        # Create a handle to the file - update the close to close the localiser
        handle = open(abspath, mode, **kwargs)
        _close = handle.close

        def closer():
            _close()
            localiser.close()

        handle.close = closer

        return handle

    def localise(self, artefact: ArtefactOrPathLike) -> Localiser:
        """Make an artefact available on the local filesystem for the duration of a `with` block.

        Local artefacts are used in place. Remote artefacts are downloaded to a temporary location, and any changes
        made to it - including creating or deleting it - are pushed back to the remote when the block exits. The
        artefact doesn't need to exist beforehand.

        Args:
            artefact: The artefact or path (or URL) to localise

        Returns:
            Localiser: A context manager whose value is the local absolute path

        Example:
            ```python
            with stow.localise("s3://example-bucket/image.jpg") as abspath:
                cv2.imwrite(abspath, frame)
            ```
        """

        # Get the manager instance to handle the localise method
        manager, obj, path = self._splitArtefactForm(
            artefact, load=False, external=False
        )

        return manager.localise(obj or path)
