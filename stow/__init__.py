import importlib.metadata as _metadata
import os

try:
    __version__ = _metadata.version("stow")
except _metadata.PackageNotFoundError:  # pragma: no cover - running from a source tree that isn't installed
    __version__ = "0+unknown"


from . import callbacks, exceptions
from .artefacts import Artefact, ArtefactOrPathLike, ArtefactType, Directory, File
from .manager import Manager
from .runtime import Runtime, get_runtime
from .storage_classes import StorageClass
from .types import HashingAlgorithm, StrOrPathLike, TimestampAble, TimestampLike

# Expose the util functions

env = os.environ
getcwd = os.getcwd

# Create the stateless manager
Manager = Manager()

find = Manager.find
connect = Manager.connect
parseURL = Manager.parseURL
manager = Manager.manager
artefact = Manager.artefact
abspath = Manager.abspath
basename = Manager.basename
name = Manager.name
extension = Manager.extension
commonpath = Manager.commonpath
commonprefix = Manager.commonprefix
dirname = Manager.dirname
expanduser = Manager.expanduser
expandvars = Manager.expandvars
isabs = Manager.isabs
join = Manager.join
normcase = Manager.normcase
normpath = Manager.normpath
realpath = Manager.realpath
relpath = Manager.relpath
samefile = Manager.samefile
sameopenfile = Manager.sameopenfile
samestat = Manager.samestat
split = Manager.split
splitdrive = Manager.splitdrive
splitext = Manager.splitext
isfile = Manager.isfile
isdir = Manager.isdir
islink = Manager.islink
ismount = Manager.ismount
getctime = Manager.getctime
getmtime = Manager.getmtime
setmtime = Manager.setmtime
getatime = Manager.getatime
setatime = Manager.setatime
get_tags = Manager.get_tags
set_tags = Manager.set_tags
get_metadata = Manager.get_metadata
set_metadata = Manager.set_metadata
set_artefact_time = Manager.set_artefact_time
exists = Manager.exists
lexists = Manager.lexists
touch = Manager.touch
mkdir = Manager.mkdir
mklink = Manager.mklink
localise = Manager.localise
open = Manager.open
ls = Manager.ls
iterls = Manager.iterls
get = Manager.get
put = Manager.put
cp = Manager.cp
mv = Manager.mv
digest = Manager.digest
sync = Manager.sync
rm = Manager.rm
aget = Manager.aget
aput = Manager.aput
acp = Manager.acp
amv = Manager.amv
arm = Manager.arm
als = Manager.als
aiterls = Manager.aiterls
async_sync = Manager.async_sync
supports_unicode_filenames = os.path.supports_unicode_filenames
