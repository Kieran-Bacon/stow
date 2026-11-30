# Async & concurrency

Every transfer in `stow` runs concurrently. Downloading a directory from S3, copying a prefix between buckets or
uploading a folder fans out into many requests that run at the same time. You get this with the normal API, no setup
required:

```python
import stow

stow.put("local/images", "s3://example-bucket/images")  # uploads files concurrently
```

The same operations are available as coroutines for code that already runs on an event loop.

## The async API

Each transfer has an async twin with an `a` prefix. They take the same arguments and return the same values.

| Sync | Async |
| --- | --- |
| [`stow.get`][stow.manager.Manager.get] | [`stow.aget`][stow.manager.Manager.aget] |
| [`stow.put`][stow.manager.Manager.put] | [`stow.aput`][stow.manager.Manager.aput] |
| [`stow.cp`][stow.manager.Manager.cp] | [`stow.acp`][stow.manager.Manager.acp] |
| [`stow.mv`][stow.manager.Manager.mv] | [`stow.amv`][stow.manager.Manager.amv] |
| [`stow.rm`][stow.manager.Manager.rm] | [`stow.arm`][stow.manager.Manager.arm] |
| [`stow.sync`][stow.manager.Manager.sync] | [`stow.async_sync`][stow.manager.Manager.async_sync] |
| [`stow.ls`][stow.manager.Manager.ls] | [`stow.als`][stow.manager.Manager.als] |
| [`stow.iterls`][stow.manager.Manager.iterls] | [`stow.aiterls`][stow.manager.Manager.aiterls] |

```python
import asyncio
import stow


async def main():
    # Run independent transfers at the same time
    await asyncio.gather(
        stow.aput("reports/", "s3://example-bucket/reports"),
        stow.aget("s3://example-bucket/models/latest", "models/"),
    )

    async for artefact in stow.aiterls("s3://example-bucket/reports", recursive=True):
        print(artefact)


asyncio.run(main())
```

`async_sync` is named that way because `async` is a reserved word in Python.

A coroutine only returns once everything it started has finished. When `await stow.amv(...)` returns, every file has
been written to the destination and the source has been removed. If any part fails, the remaining work is cancelled
and the first error is raised.

## Controlling concurrency

Every transfer accepts `max_concurrency`, which caps the number of requests in flight for that call:

```python
stow.put("local/images", "s3://example-bucket/images", max_concurrency=4)
```

The default comes from the runtime. Change it for the whole process with
[`Runtime.configure`][stow.runtime.Runtime.configure]:

```python
stow.get_runtime().configure(max_concurrency=16)
```

The runtime's `max_concurrency` is also the number of threads available for storage calls, so a per-call value above
it queues for a free thread rather than adding more.

## How it works

The storage SDKs that stow uses (`boto3`, `paramiko`, the kubernetes client) are blocking. `stow` runs their calls on a
thread pool and uses `asyncio` to organise them: how many run at once, what waits for what, and what happens when one
fails. The [`Runtime`][stow.runtime.Runtime] owns both the thread pool and a background event loop.

- **Async calls** run on your event loop. Each blocking request is handed to the thread pool, so your loop is never
  blocked.
- **Sync calls** run the async implementation on the runtime's background loop and wait for the result. This works
  even if the calling thread already has a running event loop, such as in Jupyter.

## Callbacks

Transfers accept a `callback` to report progress (see [Callbacks](reference/callbacks.md)). Progress methods such as
`written` are called on the event loop thread; byte-level transfer callbacks are called from I/O threads.

!!! warning
    Don't call the synchronous `stow` API from a callback or from other code running on stow's event loop - it
    raises a `RuntimeError` rather than deadlocking. Use the async equivalent instead.

## Implementing async support in a manager

Managers implement blocking methods and get async support for free. Backends that can do better - like S3, which
fans a directory upload out across many requests - override the async methods. See
[Writing a manager](extending.md#concurrency).
