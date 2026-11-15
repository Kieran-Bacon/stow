# Callbacks

Pass a callback to a transfer to follow its progress. [`ProgressCallback`][stow.callbacks.ProgressCallback] draws
`tqdm` progress bars; implement [`AbstractCallback`][stow.callbacks.AbstractCallback] for your own reporting.

```python
import stow
from stow.callbacks import ProgressCallback

stow.put("local/directory", "s3://example-bucket/directory", callback=ProgressCallback())
```

!!! note
    `reviewing`/`writing`/`deleting` and their completion counterparts are called on stow's event loop thread. The
    byte transfer callables returned by `get_bytes_transfer` are called from I/O threads, so they must be thread
    safe.

::: stow.callbacks
    options:
      show_root_heading: false
      members:
        - AbstractCallback
        - ProgressCallback
        - DefaultCallback
        - composeCallback
