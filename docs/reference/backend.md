# Manager backend interface

The methods a storage backend implements. A backend implements the synchronous methods; the async methods default to
running them on stow's I/O thread pool and can be overridden for native concurrency. See
[Writing a manager](../extending.md) for a walkthrough.

::: stow.manager.abstract_methods.AbstractManager
    options:
      show_root_heading: false
      filters: ["^_[a-z]", "!^__", "!^_abc"]
      show_if_no_docstring: true

## Base classes

::: stow.manager.LocalManager
    options:
      members: false

::: stow.manager.RemoteManager
    options:
      members: false
