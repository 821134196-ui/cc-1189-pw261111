"""Instrumented object source with re-versioning and fault injection.

The source owns a logical clock: one tick per pull.  Waits in the report are
measured in these ticks rather than wall-clock time, which keeps them
deterministic and makes "how many pulls happened before a client saw byte N"
a reproducible number.

Faults are attached to a generation, not to a raw offset, so a re-versioned
key can carry a fresh, valid generation while an older generation's in-flight
pull is silently corrupted -- the case worth simulating: a reader already
holding early chunks of v1 while v1 later fails its full digest.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Callable, Optional

from .model import ObjectSpec, compute_digest


class SourceUnavailable(Exception):
    """The requested generation is no longer readable."""


#: Actions that run *before* the pull they are attached to.  Reversion and
#: revocation run *after* it, so the pull that triggered them still returns
#: bytes of the retiring generation.
_PRE_ACTIONS = {"corrupt"}
POST_ACTIONS = {"reversion", "revoke"}


@dataclass
class SourceHook:
    """A fault or re-version attached to a source step.

    ``at_step=k`` means "around the k-th pull":
      * ``corrupt``   -- flip the bytes of pull k (checksum will fail);
      * ``reversion`` -- publish a new generation right after pull k;
      * ``revoke``    -- make the generation unreadable right after pull k.
    """

    at_step: int
    version: int
    action: str                       # "corrupt" | "reversion" | "revoke"
    payload: Optional[bytes] = None   # reversion: bytes of the new generation

    @property
    def phase(self) -> str:
        return "pre" if self.action in _PRE_ACTIONS else "post"


@dataclass
class ObjectSource:
    key: str
    chunk_size: int
    _versions: dict = field(default_factory=dict)     # version -> bytes
    _digests: dict = field(default_factory=dict)      # version -> catalogue digest
    _revoked: set = field(default_factory=set)
    hooks: list = field(default_factory=list)
    step: int = 0
    fetches: list = field(default_factory=list)       # (version, offset, length, step)
    _corrupt_next: set = field(default_factory=set)   # generations due one bad pull
    #: called after a reversion with (source, old_version, new_version)
    on_reversion: Optional[Callable[["ObjectSource", int, int], None]] = None

    def __post_init__(self) -> None:
        if self.chunk_size <= 0:
            raise ValueError("chunk_size must be positive")

    # -- catalogue ---------------------------------------------------------
    def publish(self, version: int, data: bytes) -> None:
        if not data:
            raise ValueError("published object must not be empty")
        if version in self._versions:
            raise ValueError(f"{self.key!r} v{version} already published")
        self._versions[version] = data
        self._digests[version] = compute_digest(data)

    def current_version(self) -> int:
        live = sorted(v for v in self._versions if v not in self._revoked)
        if not live:
            raise SourceUnavailable(f"{self.key!r} has no live generation")
        return live[-1]

    def has(self, version: int) -> bool:
        return version in self._versions and version not in self._revoked

    def spec(self, version: Optional[int] = None) -> ObjectSpec:
        version = self.current_version() if version is None else version
        return ObjectSpec(
            key=self.key, version=version,
            data=self._versions[version],
            chunk_size=self.chunk_size,
            digest=self._digests[version])

    def size(self, version: int) -> int:
        return len(self._versions[version])

    def n_chunks(self, version: int) -> int:
        return (self.size(version) + self.chunk_size - 1) // self.chunk_size

    def list_versions(self) -> list:
        return sorted(self._versions)

    def revoked(self, version: int) -> bool:
        return version in self._revoked

    # -- reads -------------------------------------------------------------
    def pull(self, version: int, chunk_index: int) -> bytes:
        """Return the bytes of one chunk; raises if the generation is gone."""
        self._run_hooks(step=self.step + 1, phase="pre")
        if not self.has(version):
            raise SourceUnavailable(
                f"{self.key!r} v{version} is not available")
        start = chunk_index * self.chunk_size
        end = min(start + self.chunk_size, self.size(version))
        data = self._versions[version][start:end]
        if version in self._corrupt_next:
            self._corrupt_next.discard(version)
            data = bytes(b ^ 0xFF for b in data)
        self.step += 1
        self.fetches.append((version, start, len(data), self.step))
        self._run_hooks(step=self.step, phase="post")
        return data

    def _run_hooks(self, step: int, phase: str) -> None:
        for hook in [h for h in self.hooks
                     if h.at_step == step and h.phase == phase]:
            self.hooks.remove(hook)
            if hook.action == "corrupt":
                self._corrupt_next.add(hook.version)
            elif hook.action == "reversion":
                new_version = max(self._versions) + 1
                payload = hook.payload if hook.payload is not None \
                    else self._versions[hook.version]
                self.publish(new_version, payload)
                if self.on_reversion is not None:
                    self.on_reversion(self, hook.version, new_version)
            elif hook.action == "revoke":
                self._revoked.add(hook.version)
            else:  # pragma: no cover - configuration error
                raise ValueError(f"unknown hook action {hook.action!r}")

    def advance_to(self, step: int) -> None:
        """Move the logical clock forward without pulling (idle time).

        Hooks are tied to pulls, so they do not fire on idle steps.
        """
        if step > self.step:
            self.step = step

    # -- accounting --------------------------------------------------------
    @property
    def bytes_pulled(self) -> int:
        return sum(length for _, _, length, _ in self.fetches)

    def bytes_pulled_for(self, version: int) -> int:
        return sum(length for v, _, length, _ in self.fetches if v == version)
