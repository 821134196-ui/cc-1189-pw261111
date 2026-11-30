"""Shared fill cache, keyed by (object, version, chunk).

Entries remember the source step at which they were pulled.  That lets the
report separate "this reader's byte cost a fresh pull" from "this byte was
already warm", which is the whole point of tracking cache behaviour here.

Trust model
-----------
A generation is *verified* only after the whole object was assembled and its
digest checked against the catalogue.  Verified bytes may be served to any
reader immediately.  Unverified bytes (from a fill still in flight, or from a
previous aborted fill) exist in the cache but may only be handed to a reader
that explicitly opted into early delivery.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .model import compute_digest


@dataclass
class ChunkEntry:
    data: bytes
    pulled_at: int


def _k(key: str, version: int, index: int) -> tuple:
    return (key, version, index)


@dataclass
class FrameCache:
    chunks: dict = field(default_factory=dict)   # (key, version, idx) -> ChunkEntry
    _verified: set = field(default_factory=set)  # (key, version)
    digests: dict = field(default_factory=dict)  # (key, version) -> digest

    # -- reads -------------------------------------------------------------
    def get(self, key: str, version: int, index: int) -> Optional[ChunkEntry]:
        return self.chunks.get(_k(key, version, index))

    def has_range(self, key: str, version: int, indices) -> bool:
        return all(_k(key, version, i) in self.chunks for i in indices)

    def cached_indices(self, key: str, version: int) -> list:
        return sorted(i for (k, v, i) in self.chunks if k == key and v == version)

    # -- writes ------------------------------------------------------------
    def put(self, key: str, version: int, index: int,
            data: bytes, step: int) -> ChunkEntry:
        entry = ChunkEntry(data=data, pulled_at=step)
        self.chunks[_k(key, version, index)] = entry
        return entry

    def drop(self, key: str, version: int) -> int:
        doomed = [t for t in self.chunks if t[0] == key and t[1] == version]
        for t in doomed:
            del self.chunks[t]
        self._verified.discard((key, version))
        self.digests.pop((key, version), None)
        return len(doomed)

    # -- verification ------------------------------------------------------
    def assembled_digest(self, key: str, version: int,
                         n_chunks: int) -> Optional[str]:
        parts = []
        for i in range(n_chunks):
            entry = self.chunks.get(_k(key, version, i))
            if entry is None:
                return None
            parts.append(entry.data)
        return compute_digest(b"".join(parts))

    def verify(self, key: str, version: int, n_chunks: int,
               claimed_digest: str) -> tuple[bool, Optional[str]]:
        actual = self.assembled_digest(key, version, n_chunks)
        return (actual == claimed_digest, actual)

    def mark_verified(self, key: str, version: int, digest: str) -> None:
        self._verified.add((key, version))
        self.digests[(key, version)] = digest

    def is_verified(self, key: str, version: int) -> bool:
        return (key, version) in self._verified

    # -- accounting --------------------------------------------------------
    def cached_bytes(self, key: Optional[str] = None,
                     version: Optional[int] = None) -> int:
        return sum(len(e.data) for (k, v, _), e in self.chunks.items()
                   if (key is None or k == key)
                   and (version is None or v == version))
