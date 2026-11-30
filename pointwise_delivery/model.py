"""Core domain objects: requests, served bytes, errors, results.

The model mirrors an object store in which the same key can have several
immutable generations ("versions").  Every byte a client is handed is stamped
with the generation it came from and the source-pull tick at which it was
pulled.  That pairing -- bytes plus version -- is what makes a later "these
bytes were never verified" notice possible, and what lets the report show how
much waiting early delivery actually saved.

Nothing here schedules reads or caches frames; this module only defines the
nouns and the identity checks.
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Optional


def compute_digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class DeliveryError(Exception):
    """Base class for errors that must be surfaced to a waiting reader."""

    kind = "delivery"

    def __init__(self, key: str, message: str,
                 served_bytes: int = 0) -> None:
        self.key = key
        #: bytes already handed to this client that the error invalidates.
        self.served_bytes = served_bytes
        super().__init__(message)


class IntegrityError(DeliveryError):
    """A complete read of a source generation failed its checksum.

    The error carries the binding the reader observed -- key, version and the
    digest the catalogue advertised -- so a client can be told precisely which
    generation was promised, which bytes diverged, and that the bytes it
    already holds (possibly already handed to it) can no longer be trusted.
    """

    kind = "integrity"

    def __init__(self, key: str, version: int, expected: str,
                 actual: Optional[str] = None, detail: str = "",
                 served_bytes: int = 0) -> None:
        self.version = version
        self.expected = expected
        self.actual = actual
        self.detail = detail
        message = (
            f"integrity failure for {key!r} v{version}: expected {expected}"
        )
        if actual is not None:
            message += f", got {actual}"
        if detail:
            message += f" ({detail})"
        super().__init__(key, message, served_bytes=served_bytes)


class SupersededError(DeliveryError):
    """The generation a reader was bound to was retired before verification."""

    kind = "superseded"

    def __init__(self, key: str, served_version: int, current_version: int,
                 delivered_bytes: int) -> None:
        self.served_version = served_version
        self.current_version = current_version
        self.delivered_bytes = delivered_bytes
        message = (
            f"{key!r} v{served_version} was superseded by v{current_version} "
            f"before full verification; {delivered_bytes} byte(s) already "
            f"delivered are unverifiable"
        )
        super().__init__(key, message, served_bytes=delivered_bytes)


@dataclass(frozen=True)
class ObjectSpec:
    """A cold object as the catalogue describes one of its generations."""

    key: str
    version: int
    data: bytes
    chunk_size: int
    digest: str

    def __post_init__(self) -> None:
        if self.chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        if not self.data:
            raise ValueError("object data must not be empty")

    @property
    def size(self) -> int:
        return len(self.data)

    @property
    def n_chunks(self) -> int:
        return (self.size + self.chunk_size - 1) // self.chunk_size

    def byte_range(self, chunk_index: int) -> tuple[int, int]:
        """Half-open [start, end) byte range covered by ``chunk_index``."""
        start = chunk_index * self.chunk_size
        return start, min(start + self.chunk_size, self.size)


def make_spec(key: str, version: int, data: bytes, chunk_size: int) -> ObjectSpec:
    return ObjectSpec(key=key, version=version, data=data,
                      chunk_size=chunk_size, digest=compute_digest(data))


@dataclass
class ServedRecord:
    """One response sent to one client, kept for post-hoc accounting.

    ``served_at`` is not wall-clock time on purpose: it is the source-pull
    tick at which the bytes were obtained.  That is the number a latency story
    has to quote -- when the bytes *reached* the client -- rather than when the
    engine noticed something was wrong.
    """

    client: str
    object_key: str
    intent_version: int
    #: version stamped on the bytes.
    served_version: int
    #: half-open byte range the client asked for.
    range_start: int
    range_end: int
    chunk_index: int
    chunk_start: int
    chunk_end: int
    origin: str            # "fill" | "cache_hit"
    purpose: str           # "early" | "verified"
    served_at: int
    fill_id: int = 0
    #: total bytes pulled from source at the moment of delivery.
    source_bytes_after: int = 0
    #: set when this delivery was later found to be bad/superseded.
    late_reject: Optional[str] = None

    @property
    def length(self) -> int:
        return self.chunk_end - self.chunk_start

    def __str__(self) -> str:
        stamp = f"v{self.served_version}"
        if self.served_version != self.intent_version:
            stamp += f"(wanted v{self.intent_version})"
        line = (
            f"[t={self.served_at:>3} {self.source_bytes_after:>6}B] "
            f"{self.client:<12} {self.purpose:<8} {self.origin:<9} "
            f"{self.object_key} {stamp} chunk={self.chunk_index} "
            f"[{self.chunk_start},{self.chunk_end}) "
            f"req=[{self.range_start},{self.range_end})"
        )
        if self.late_reject is not None:
            line += f"  LATE-REJECT: {self.late_reject}"
        return line


@dataclass
class ClientSpec:
    name: str
    range_start: int = 0
    range_end: Optional[int] = None
    mode: str = "verified"        # "early" | "verified"
    want_version: Optional[int] = None
    #: source-pull tick at which the request arrives.
    at: int = 0
    #: cancel after this many source pulls (None = never).
    cancel_after_pull: Optional[int] = None

    def __post_init__(self) -> None:
        if self.mode not in ("early", "verified"):
            raise ValueError("mode must be 'early' or 'verified'")
        if self.range_start < 0:
            raise ValueError("range_start must be non-negative")
        if self.range_end is not None and self.range_end <= self.range_start:
            raise ValueError("range_end must be greater than range_start")
        if self.at < 0:
            raise ValueError("at must be non-negative")
        if self.cancel_after_pull is not None and self.cancel_after_pull < 0:
            raise ValueError("cancel_after_pull must be non-negative")


@dataclass
class ClientReport:
    """Final, client-facing account of what one reader got and when.

    This is the object a system hands to an operator when asked "what does
    this client know?".  ``wait`` is policy-appropriate: for an early reader,
    the tick at which its whole requested range had arrived (``range_open``);
    for a verified reader, the tick at which verified bytes arrived
    (``verified``).  ``early_unverified_bytes`` and ``exposure`` are the
    liability side of the ledger.
    """

    client: str
    mode: str
    wanted_version: Optional[int]
    final_version: int
    requested_bytes: int
    delivered_bytes: int
    early_unverified_bytes: int
    first_byte_at: Optional[int]
    range_complete_at: Optional[int]
    done_at: Optional[int]
    wait: Optional[int]
    wait_kind: str
    cancelled: bool
    complete: bool
    error: Optional[DeliveryError] = None
    exposure: Optional[str] = None
    #: tick at which the generation behind this reader's early bytes passed
    #: its digest check; None if it never did.
    confirmed_at: Optional[int] = None
    rebound: list = field(default_factory=list)

    @property
    def verified_bytes(self) -> int:
        return self.delivered_bytes - self.early_unverified_bytes


@dataclass
class FillStats:
    """Accounting for one attempt to pull one generation of one key."""

    fill_id: int
    key: str
    version: int
    chunks: int
    bytes_pulled: int = 0
    verified: bool = False
    verified_at: Optional[int] = None
    aborted_reason: Optional[str] = None
    failed_digest: Optional[tuple] = None       # (expected, actual)
    subscribers: set = field(default_factory=set)


@dataclass
class SimulationResult:
    spec: ObjectSpec
    unit: str
    served: list = field(default_factory=list)
    source_fetches: list = field(default_factory=list)  # (version, offset, length, tick)
    fetches_by_version: dict = field(default_factory=dict)
    results: dict = field(default_factory=dict)         # client -> dict
    final_version: Optional[int] = None
    events: list = field(default_factory=list)          # (tick, text)
    late_rejects: list = field(default_factory=list)    # (client, text)
    fills: list = field(default_factory=list)           # FillStats
    cache_bytes_retained: int = 0
    final_tick: int = 0

    # -- byte accounting ---------------------------------------------------
    def served_bytes(self, *, client: Optional[str] = None,
                     version: Optional[int] = None,
                     origin: Optional[str] = None,
                     purpose: Optional[str] = None) -> int:
        return sum(
            r.length for r in self.served
            if (client is None or r.client == client)
            and (version is None or r.served_version == version)
            and (origin is None or r.origin == origin)
            and (purpose is None or r.purpose == purpose)
        )

    @property
    def pulled_bytes(self) -> int:
        return sum(length for _, _, length, _ in self.source_fetches)

    def pulled_for(self, version: int) -> int:
        return sum(length for v, _, length, _ in self.source_fetches
                   if v == version)

    def wait_of(self, client: str) -> Optional[int]:
        info = self.results.get(client, {})
        return info.get("wait")

    def first_byte_of(self, client: str) -> Optional[int]:
        info = self.results.get(client, {})
        return info.get("first_byte_at")
