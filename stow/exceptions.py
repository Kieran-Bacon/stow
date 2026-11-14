class ArtefactNotFound(FileNotFoundError):
    """An artefact cannot be found at a location"""


class ArtefactNotMember(Exception):
    """An artefact is not a member of a `Manager` or `Directory`"""


class ArtefactMetadataUndefined(AttributeError):
    """Expected an artefact of another type"""


class ArtefactTypeError(TypeError):
    """Expected an artefact of another type"""


class ArtefactNoLongerExists(OSError):
    """The artefact cannot be accessed because its persistent representation has been deleted or moved."""


class OperationNotPermitted(Exception):
    """You do not have permission to perform this action"""


class InvalidPath(ValueError):
    """Path given is not a valid stow path. See documentation"""


class ArtefactNotAvailable(Exception):
    """The artefact is not available to be able to fulfil the requested operation"""
