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
    archive_head_profiles: tuple[str, ...] = ()
    prepare_archive: Callable[[Iterable[Record]], ArchiveRule] | None = None

    def accepts_archive_head(self, atom: Record) -> bool:
        payload = atom.get("payload")
        return isinstance(payload, Mapping) and (
            not self.archive_head_profiles or payload.get("profile") in self.archive_head_profiles
        )

    def __post_init__(self) -> None:
        for name in ("reference_prefixes", "archive_head_profiles"):
            values = getattr(self, name)
            if not isinstance(values, tuple) or any(not isinstance(v, str) or not v for v in values):
                raise ValidationError(f"{name} must be a tuple of nonempty strings")
        if self.archive_head_profiles and self.prepare_archive is None:
            raise ValidationError("archive_head_profiles requires prepare_archive")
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
