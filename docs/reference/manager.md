# Manager

Every manager (filesystem, S3, SSH, ...) exposes this interface, and `stow`'s module level functions call it on a
shared instance. Use [`stow.connect`][stow.manager.Manager.connect] or [`stow.find`][stow.manager.Manager.find] to get
a manager for a specific backend.

!!! note
    You don't initialise `Manager` yourself. To support a new storage backend, subclass `LocalManager` or
    `RemoteManager` as described in [Writing a manager](../extending.md).

Each transfer method has an async twin with an `a` prefix (`put` / [`aput`][stow.manager.Manager.aput]) - see
[Async & concurrency](../async.md).

::: stow.manager.Manager
    options:
      heading_level: 2
      show_root_heading: false
      inherited_members: true
