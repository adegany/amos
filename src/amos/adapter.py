"""Trusted, deterministic host rules bound once when a service opens."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Any

from .errors import ValidationError

Record = Mapping[str, Any]
ArchiveRule = Callable[[Record, int], str | None]


@dataclass(frozen=True, slots=True)
class SearchProjection:
    """Values to tokenize and phrases to penalize during discovery."""

    values: Any
    negative_values: Any = ()
    negative_phrases: Sequence[str] = ()


@dataclass(frozen=True, slots=True, kw_only=True)
class MemoryAdapter:
    """Optional database-wide semantics supplied by a startup processor.

    Hooks must be pure. They receive data, never a service or connection.
    prepare_archive reads current head payloads once per decay pass and
    returns a rule for eligible active atoms and their edge counts.
    """

    project_search: Callable[[Record], SearchProjection | None] | None = None
    reference_prefixes: tuple[str, ...] = ()
    skill_part_of: Callable[[Record, Record], bool] | None = None
    terminal_heads: Mapping[str, Callable[[Record], bool]] = field(default_factory=dict)
    proposal_retention_seconds: Mapping[str, int] = field(default_factory=dict)
    prepare_archive: Callable[[Iterable[Record]], ArchiveRule] | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.reference_prefixes, tuple) or any(
            not isinstance(prefix, str) or not prefix for prefix in self.reference_prefixes
        ):
            raise ValidationError("reference prefixes must be a tuple of nonempty strings")
        for name in ("terminal_heads", "proposal_retention_seconds"):
            rules = dict(getattr(self, name))
            if any(not isinstance(key, str) or not key for key in rules):
                raise ValidationError("adapter rules require nonempty profile names")
            object.__setattr__(self, name, MappingProxyType(rules))
        if any(type(seconds) is not int or seconds < 0
               for seconds in self.proposal_retention_seconds.values()):
            raise ValidationError("proposal retention requires nonnegative integer seconds")
        hooks = (self.project_search, self.skill_part_of, self.prepare_archive)
        if any(hook is not None and not callable(hook) for hook in hooks) or any(
            not callable(rule) for rule in self.terminal_heads.values()
        ):
            raise ValidationError("adapter hooks must be callable")
