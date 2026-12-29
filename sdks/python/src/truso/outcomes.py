"""What became of a command that the gateway stored.

Every outcome says where the command is stored. ``repr`` shows that position and
``seq`` only; the other attributes are read by name.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from truso import _models


@dataclass(frozen=True)
class _Outcome:
    partition: int
    offset: int
    idempotency_key: str | None = field(repr=False)
    """The key the command was sent with; ``None`` for ``erase`` and ``regenerate``."""


@dataclass(frozen=True)
class Stored(_Outcome):
    """The command is stored. Nothing was waited for."""


@dataclass(frozen=True)
class Accepted(_Outcome):
    """The agent accepted the command."""

    seq: int
    """Of the command's first journal record."""
    output: _models.Output | None = field(repr=False)
    """With ``wait="output"``, what the agent put out after it, where there can be one."""


@dataclass(frozen=True)
class Duplicate(_Outcome):
    """The agent had already accepted a command with this key."""

    after_retry: bool = field(repr=False)
    """Whether this answered a retry: an earlier attempt may then have been the one accepted."""


@dataclass(frozen=True)
class Pending(_Outcome):
    """The command is stored, and the wait ended without a result."""

    seq: int | None
    """Set if the command was accepted and only an output after it is missing."""


@dataclass(frozen=True)
class Gap:
    """In a stream: outputs may have been left out here."""


SendOutcome = Stored | Accepted | Duplicate | Pending
