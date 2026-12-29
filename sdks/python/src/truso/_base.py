"""The base of every generated model: nothing it holds is printed by default.

Models carry payloads, agent ids and cursors, which must not reach a log through
``repr``, ``str`` or the text of a validation error. The attributes themselves
are unchanged. ``ValidationError.errors()`` and ``.json()`` still hold the input:
never log or attach those.
"""

from collections.abc import Iterator
from typing import Any

from pydantic import BaseModel, ConfigDict

# The only fields a model prints.
_SHOWN = ("seq", "partition", "offset", "status", "kind", "more")


class RedactedModel(BaseModel):
    """A model that prints its class name and the harmless fields it has, nothing else."""

    model_config = ConfigDict(hide_input_in_errors=True)

    def __repr_args__(self) -> Iterator[tuple[str, Any]]:
        """What ``repr`` and pretty printers show."""
        for name in _SHOWN:
            value = self.__dict__.get(name)
            if value is not None:
                yield name, value

    def __str__(self) -> str:
        return repr(self)
