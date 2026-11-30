from __future__ import annotations

import abc
from typing import Any


class AbstractCommandLineConfig(abc.ABC):
    @abc.abstractmethod
    def arguments() -> list[tuple[tuple[str, str], dict[str, Any]]]:
        pass

    @abc.abstractmethod
    def initialise(self, kwargs: dict[str, Any]):
        pass
