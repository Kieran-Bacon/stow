# Writing a manager

To support a new storage backend, subclass `LocalManager` or `RemoteManager`, implement the backend methods, and
register the class on the `stow_managers` entry point. Pull requests adding managers are welcome on
[GitHub](https://github.com/Kieran-Bacon/stow){target=_blank}.

!!! important
    **`stow` finds managers through the `stow_managers` entry point.** Registering your manager there lets
    `stow.connect`, URL paths and the CLI use it.

    ```toml
    [project.entry-points."stow_managers"]
    mystore = "my_package.managers:MyStore"
    ```

## Base classes

```python
from stow.manager import LocalManager, RemoteManager
```

The difference between the two is how they make an artefact available on local disk (`localise`):

- **`LocalManager`** - artefacts are already on disk, so `localise` returns their absolute path.
- **`RemoteManager`** - `localise` downloads the artefact to a temporary location, and pushes any changes back when the
  context closes.

`localise` is built on the methods below, so you don't need to implement it.

## Backend methods

These are the methods `stow` calls on your manager. The full signatures are in the
[backend interface reference](reference/backend.md).

| Method | Purpose |
| --- | --- |
| `_abspath(path)` | Convert a manager path to the backend's absolute path |
| `_identifyPath(path)` | Return a `File` or `Directory` for the path, or `None` if nothing exists |
| `_exists(path)` | Whether anything exists at the path |
| `_isLink(path)` / `_isMount(path)` | Link and mount checks |
| `_get(source, destination, ...)` | Download an artefact to a local path |
| `_getBytes(source, ...)` | Return a file's bytes |
| `_put(source, destination, ...)` | Write an artefact (from any manager) to the destination |
| `_putBytes(bytes, destination, ...)` | Write bytes to a file |
| `_cp(source, destination, ...)` | Copy within the backend without downloading |
| `_mv(source, destination, ...)` | Move within the backend without downloading |
| `_ls(directory, recursive, ...)` | Yield the artefacts in a directory |
| `_rm(*paths, callback)` | Delete artefacts (directory deletes are already confirmed) |
| `_get_tags` / `_set_tags` / `_get_metadata` / `_set_metadata` | Tags and metadata, or raise `NotImplementedError` |
| `_digest(file, algorithm)` | A file's hash |
| `_signatureFromURL(url)` | Build init arguments and a path from a parsed URL |
| `protocol`, `root`, `config` | Identify the manager and serialise its configuration |

If your backend can't copy or move internally, set `ISOLATED = True` on the class and `stow` will fall back to `_put`
followed by `_rm`.

### Writing `_put`

`_put` receives a source artefact that may belong to **another manager**. Use `source.localise()` to get a local path
for it, whatever its backend:

```python
def _put(self, source, destination, /, *, callback, **kwargs):
    with source.localise() as abspath:
        self._client.upload(abspath, self._abspath(destination))
    callback.written(destination)
    return PartialArtefact(self, destination)
```

## Concurrency

`stow` calls your manager through async versions of the transfer methods (`_aget`, `_aput`, `_acp`, `_amv`, `_arm`,
`_als`). By default each one runs the matching synchronous method on stow's I/O thread pool, so a manager that only
implements the blocking methods works with the sync and async APIs without any extra code.

Override the async methods when your backend can do better - for example, uploading a directory as many concurrent
requests rather than one call. Use [`TaskPool`][stow.runtime.TaskPool] to fan out and
[`Runtime.to_thread`][stow.runtime.Runtime.to_thread] to run blocking SDK calls:

```python
from stow.runtime import TaskPool, get_runtime, iterate_in_thread


async def _aput(self, source, destination, /, *, callback, delete_source=False, **kwargs):
    if isinstance(source, Directory):
        async with TaskPool() as pool:
            async for artefact in iterate_in_thread(source.iterls(recursive=True), 256):
                if isinstance(artefact, File):
                    target = self.join(destination, source.relpath(artefact), separator="/")
                    await pool.spawn_thread(self._upload_file, artefact, target, callback)
        # every upload has finished here
    else:
        await get_runtime().to_thread(self._upload_file, source, destination, callback)

    if delete_source:
        await source._manager._arm(source.path, callback=callback)

    return PartialArtefact(self, destination)
```

Rules for async overrides:

- **Finish everything before returning.** When the coroutine returns, all the work it started must be complete. This
  is what makes "copy, then delete the source" safe: the delete simply comes after the `async with` block.
- **Keep blocking calls off the event loop.** Every SDK call - including reading attributes that trigger a request -
  goes through `to_thread` or `spawn_thread`. Iterate blocking listings with
  [`iterate_in_thread`][stow.runtime.iterate_in_thread].
- **Don't call the synchronous `stow` API from the event loop** (it raises `RuntimeError`). Await the async methods
  instead. Synchronous calls from inside an I/O thread are fine.
- **Don't `yield` from inside a `TaskPool`** in an async generator such as `_als` - track tasks yourself and cancel
  them in a `finally` block. The S3 manager's `_als` is an example.

The S3 manager (`stow/managers/amazon.py`) implements `_aget`, `_aput`, `_acp`, `_amv` and `_als` natively and is the
reference implementation.
