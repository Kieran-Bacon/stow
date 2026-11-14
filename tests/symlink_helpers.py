import errno
import os
import tempfile
import unittest


def require_symlink_privileges() -> None:
    try:
        with tempfile.TemporaryDirectory() as directory:
            target = os.path.join(directory, "target")
            link = os.path.join(directory, "link")
            open(target, "w").close()
            os.symlink(target, link)
    except OSError as error:
        if getattr(error, "winerror", None) == 1314 or error.errno in (
            errno.EACCES,
            errno.EPERM,
        ):
            raise unittest.SkipTest("Symlink creation permission is unavailable") from error
        raise
