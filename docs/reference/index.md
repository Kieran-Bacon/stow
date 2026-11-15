# API reference

`stow`'s module level functions are the methods of a shared [`Manager`][stow.manager.Manager] instance, so
`stow.put(...)` is [`Manager.put`][stow.manager.Manager.put]. Paths passed to them can be local paths or URLs
(`s3://bucket/key`, `ssh://...`), and the right manager is found or created for each one.

| Page | Covers |
| --- | --- |
| [Manager](manager.md) | Every function listed below, with full signatures |
| [Artefacts](artefacts.md) | The `File` and `Directory` objects stow returns |
| [Runtime](runtime.md) | The thread pool and event loop behind every transfer |
| [Callbacks](callbacks.md) | Progress reporting for transfers |
| [Exceptions](exceptions.md) | Errors raised by stow |
| [Manager backend interface](backend.md) | The methods to implement when [writing a manager](../extending.md) |

## Finding and connecting to managers

| Function | Description |
| --- | --- |
| [`stow.find`][stow.manager.Manager.find] | Fetch the `Manager` class hosted on the 'stow_managers' entrypoint with the given name `manager` entry name. |
| [`stow.connect`][stow.manager.Manager.connect] | Find and connect to a `Manager` using its name (entrypoint name) and return an instance of that `Manager` initialised with the kwargs provided. A path can be provided as the location on the manager for a sub manager to be created which will be returned instead. |
| [`stow.manager`][stow.manager.Manager.manager] | Fetch the manager object for the artefact |
| [`stow.artefact`][stow.manager.Manager.artefact] | Fetch an artefact object for the given path |

## Paths

| Function | Description |
| --- | --- |
| [`stow.abspath`][stow.manager.Manager.abspath] | Return a normalized absolute version of the path or artefact given. |
| [`stow.basename`][stow.manager.Manager.basename] | Return the base name of an artefact or path. This is the second element of the pair returned by passing path to the function `split()`. |
| [`stow.name`][stow.manager.Manager.name] | Return the name of an artefact or path (basename without extension). |
| [`stow.extension`][stow.manager.Manager.extension] | Return the extension of an artefact or path. |
| [`stow.commonpath`][stow.manager.Manager.commonpath] | Return the longest common sub-path of each pathname in the sequence paths |
| [`stow.commonprefix`][stow.manager.Manager.commonprefix] | Return the longest common string literal for a collection of path/artefacts |
| [`stow.dirname`][stow.manager.Manager.dirname] | Return the directory name of path or artefact. Preserve the protocol of the path if a protocol is given |
| [`stow.expanduser`][stow.manager.Manager.expanduser] | On Unix and Windows, return the argument with an initial component of ~ or ~user replaced by that user’s home directory. |
| [`stow.expandvars`][stow.manager.Manager.expandvars] | Return the argument with environment variables expanded. Substrings of the form $name or ${name} are replaced by the value of environment variable name. Malformed variable names and references to non-existing variables are left unchanged. |
| [`stow.isabs`][stow.manager.Manager.isabs] | Return True if path is an absolute pathname. On Unix, that means it begins with a slash, on Windows that it begins with a (back)slash after chopping off a potential drive letter. |
| [`stow.join`][stow.manager.Manager.join] | Join one or more path components intelligently. The return value is the concatenation of path and any members of *paths with exactly one directory separator following each non-empty part except the last, meaning that the result will only end in a separator if the last part is empty. If a component is an absolute path, all previous components are thrown away and joining continues from the absolute path component. |
| [`stow.normcase`][stow.manager.Manager.normcase] | Normalize the case of a pathname. On Windows, convert all characters in the pathname to lowercase, and also convert forward slashes to backward slashes. On other operating systems, return the path unchanged. |
| [`stow.normpath`][stow.manager.Manager.normpath] | Normalize a pathname by collapsing redundant separators and up-level references so that A//B, A/B/, A/./B and A/foo/../B all become A/B. |
| [`stow.realpath`][stow.manager.Manager.realpath] | Return the canonical path of the specified filename, eliminating any symbolic links encountered in the path (if they are supported by the operating system). |
| [`stow.relpath`][stow.manager.Manager.relpath] | Return a relative filepath to path either from the current directory or from an optional start directory |
| [`stow.samefile`][stow.manager.Manager.samefile] | Check if provided artefacts are represent the same data on disk |
| [`stow.sameopenfile`][stow.manager.Manager.sameopenfile] | Return True if the file descriptors fp1 and fp2 refer to the same file. |
| [`stow.samestat`][stow.manager.Manager.samestat] | Check if provided artefacts are represent the same data on disk |
| [`stow.split`][stow.manager.Manager.split] | Split the pathname path into a pair, (head, tail) where tail is the last pathname component and head is everything leading up to that. |
| [`stow.splitdrive`][stow.manager.Manager.splitdrive] | Split the pathname path into a pair (drive, tail) where drive is either a mount point or the empty string. |
| [`stow.splitext`][stow.manager.Manager.splitext] | Split the pathname path into a pair (root, ext) such that root + ext == path, and ext is empty or begins with a period and contains at most one period. |

## Artefact information

| Function | Description |
| --- | --- |
| [`stow.exists`][stow.manager.Manager.exists] | Return true if the given artefact is a member of the manager, or the path is correct for the manager and it leads to a File or Directory. |
| [`stow.lexists`][stow.manager.Manager.lexists] | Return true if the given artefact is a member of the manager, or the path is correct for the manager and it leads to a File or Directory. |
| [`stow.isfile`][stow.manager.Manager.isfile] | Check if the artefact provided is a file |
| [`stow.isdir`][stow.manager.Manager.isdir] | Check if the artefact provided is a directory |
| [`stow.islink`][stow.manager.Manager.islink] | Check if the artefact provided is a link |
| [`stow.ismount`][stow.manager.Manager.ismount] | Check if the artefact provided is a link |
| [`stow.getctime`][stow.manager.Manager.getctime] | Get the created time for the artefact as a UTC timestamp |
| [`stow.getmtime`][stow.manager.Manager.getmtime] | Get the modified time for the artefact as a UTC timestamp |
| [`stow.setmtime`][stow.manager.Manager.setmtime] | Update the artefacts modified time |
| [`stow.getatime`][stow.manager.Manager.getatime] | Get the accessed time for the artefact as a UTC timestamp |
| [`stow.setatime`][stow.manager.Manager.setatime] | Update the artefacts access time |
| [`stow.set_artefact_time`][stow.manager.Manager.set_artefact_time] | Update the artefacts access time |
| [`stow.get_tags`][stow.manager.Manager.get_tags] | Return the tags set on an artefact. |
| [`stow.set_tags`][stow.manager.Manager.set_tags] | Replace the tags on an artefact. |
| [`stow.get_metadata`][stow.manager.Manager.get_metadata] | Return the metadata stored with an artefact. |
| [`stow.set_metadata`][stow.manager.Manager.set_metadata] | Replace the metadata stored with an artefact. |
| [`stow.digest`][stow.manager.Manager.digest] | Return the hex digest of a file's contents, computed by its manager where possible. |

## Creating and opening artefacts

| Function | Description |
| --- | --- |
| [`stow.touch`][stow.manager.Manager.touch] | Perform the linux touch command to create a empty file at the path provided, or for existing files, update their modified timestamps as if there where just created. |
| [`stow.mkdir`][stow.manager.Manager.mkdir] | Make a directory at the location of the path provided. By default - do nothing in the event that the location is already a directory object. |
| [`stow.mklink`][stow.manager.Manager.mklink] | Create a symbolic link |
| [`stow.open`][stow.manager.Manager.open] | Open a file and create a stream to that file. Expose interface of `open` |
| [`stow.localise`][stow.manager.Manager.localise] | Localise an artefact, ensure that there is an absolute path that reaches this artefact. For local artefacts this will be the direct abspath. Remote managers will get the artefact, and pass back the path to this local version. |

## Listing

| Function | Description |
| --- | --- |
| [`stow.ls`][stow.manager.Manager.ls] | List contents of the directory path/artefact given. |
| [`stow.iterls`][stow.manager.Manager.iterls] | List contents of the directory path/artefact given. |
| [`stow.als`][stow.manager.Manager.als] | Async `ls` |
| [`stow.aiterls`][stow.manager.Manager.aiterls] | Async `iterls` |

## Transfers

| Function | Description |
| --- | --- |
| [`stow.get`][stow.manager.Manager.get] | Get an artefact from a local or remote source and download the artefact either to a local artefact or as bytes |
| [`stow.put`][stow.manager.Manager.put] | Put a local artefact onto the remote at the location given. |
| [`stow.cp`][stow.manager.Manager.cp] | Copy the artefacts at the source location to the provided destination location. Overwriting items at the destination. |
| [`stow.mv`][stow.manager.Manager.mv] | Move the artefacts at the source location to the provided destination location. Overwriting items at the destination. The source is only removed once everything has been written to the destination. |
| [`stow.rm`][stow.manager.Manager.rm] | Remove an artefact from the manager using the artefact object or its relative path. If its a directory, remove it if it is empty, or all of its contents if recursive has been set to true. |
| [`stow.sync`][stow.manager.Manager.sync] | Put artefacts from the source location into the destination location if they have more recently been edited. |

## Async transfers

| Function | Description |
| --- | --- |
| [`stow.aget`][stow.manager.Manager.aget] | Async `get` |
| [`stow.aput`][stow.manager.Manager.aput] | Async `put` |
| [`stow.acp`][stow.manager.Manager.acp] | Async `cp` |
| [`stow.amv`][stow.manager.Manager.amv] | Async `mv` |
| [`stow.arm`][stow.manager.Manager.arm] | Async `rm` |
| [`stow.async_sync`][stow.manager.Manager.async_sync] | Async `sync` |
