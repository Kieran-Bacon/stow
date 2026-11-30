# Runtime

The runtime owns the thread pool that runs blocking storage calls and the background event loop that drives the
synchronous API. See [Async & concurrency](../async.md) for how to use it.

::: stow.runtime
    options:
      show_root_heading: false
      members:
        - get_runtime
        - Runtime
        - concurrency_limit
        - current_max_concurrency
        - TaskPool
        - iterate_in_thread
        - DEFAULT_MAX_CONCURRENCY
