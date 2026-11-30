"""Fill engine: one pull stream per generation, many readers, explicit gates.

A cold-object cache miss starts a *fill*: sequential pulls of one generation
of one key into the :class:`FrameCache`.  Readers attach to the in-flight fill
as subscribers.  Two delivery policies coexist on the same fill:

``early``
    A reader receives each part of a chunk as soon as the fill pulls it,
    provided the part lies inside its requested range.  The engine records
    those bytes as *unverified* per (client, generation).  Such a reader sees
    its first byte early, but owns an exposure: if the generation later fails
    its digest or is superseded, it must be told precisely which bytes and
    which version are suspect.

``verified``
    A reader receives nothing until the whole object has been pulled and the
    assembled digest matches the catalogue.  Safe baseline; pays the full
    object wait.

Cache hits are part of the fill: a chunk already warm is not pulled again and
is counted as ``cache_hit``.  That is what makes a later reader cheaper, and
why the report can separate bytes *pulled* from bytes *delivered*.

Re-versioning
-------------
The source may publish a new generation mid-fill.  The engine notices right
after a pull, discards the partial fill, and evicts the retired generation (a
warm byte of v1 must never be served as v2).  Readers holding no delivered
bytes are transparently rebound to the current generation; readers already
handed unverified bytes are **not** rebound -- their exposure is pinned to the
retired version and reported.  A reader that pinned ``want_version`` to the
retired generation fails with :class:`SupersededError`.

Cancellation
------------
A reader may cancel after a number of source pulls.  Bytes already received
stay on record -- a downstream consumer may already have used them -- and the
reader is reported as cancelled.  If no live reader remains, the fill is
aborted instead of pulling bytes nobody asked for.  A cancelled reader can
still be exposed later: if the generation it held bytes of fails its digest,
the disclosure goes out even though the reader has gone.

Every handed-out byte lands in ``result.served``; every decision lands in
``result.events``.  Nothing is summarised away: the point is to compare, per
byte and per version, what each policy actually bought.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .cache import FrameCache
from .model import (ClientReport, ClientSpec, DeliveryError, FillStats,
                    IntegrityError, ServedRecord, SimulationResult,
                    SupersededError)
from .source import ObjectSource, SourceUnavailable


@dataclass
class _Subscriber:
    spec: ClientSpec
    want_start: int
    want_end: int
    want_version: Optional[int]
    version: int
    delivered: set = field(default_factory=set)    # (version, chunk)
    served_bytes: int = 0
    early_bytes: int = 0                           # unverified bytes handed out
    first_byte_at: Optional[int] = None
    range_complete_at: Optional[int] = None        # all wanted chunks delivered
    done_at: Optional[int] = None
    cancelled: bool = False
    error: Optional[DeliveryError] = None
    exposure: Optional[str] = None                 # late notice text
    #: tick at which the generation this reader was fed from passed its
    #: digest check (i.e. bytes delivered early were confirmed good).
    confirmed_at: Optional[int] = None
    rebound: list = field(default_factory=list)    # [(old, new), ...]

    @property
    def name(self) -> str:
        return self.spec.name

    @property
    def is_early(self) -> bool:
        return self.spec.mode == "early"

    @property
    def live(self) -> bool:
        return self.done_at is None and not self.cancelled

    @property
    def satisfied(self) -> bool:
        return self.served_bytes >= self.want_end - self.want_start


@dataclass
class _Fill:
    fill_id: int
    key: str
    version: int
    size: int
    n_chunks: int
    subs: list
    next_chunk: int = 0
    bytes_pulled: int = 0
    verified: bool = False
    aborted: bool = False
    aborted_reason: Optional[str] = None
    failed_digest: Optional[tuple] = None

    @property
    def live(self) -> bool:
        return not (self.verified or self.aborted or self.failed_digest)


class Engine:
    def __init__(self, source: ObjectSource,
                 cache: Optional[FrameCache] = None) -> None:
        self.source = source
        self.cache = cache if cache is not None else FrameCache()
        self.source.on_reversion = self._on_reversion
        self.subs: dict = {}
        self.served: list = []
        self.events: list = []
        self.late_rejects: list = []
        self.fill_stats: list = []
        self.fills: list = []
        self.running: Optional[_Fill] = None
        self._fill_counter = 0
        self._reject_keys: set = set()
        #: index into ``source.fetches`` at which this run started, so the
        #: report counts only pulls made *during* this run.
        self._fetch_start = len(source.fetches)

    # ------------------------------------------------------------------
    # public
    # ------------------------------------------------------------------
    def run(self, clients) -> SimulationResult:
        specs = [c if isinstance(c, ClientSpec) else ClientSpec(**c)
                 for c in clients]
        if len({s.name for s in specs}) != len(specs):
            raise ValueError("client names must be unique")
        pending = sorted(specs, key=lambda s: (s.at, s.name))
        while pending or self.running is not None:
            if self.running is None:
                # Idle: jump the clock to the next arrival.
                if not pending:
                    break
                self._advance_clock_to(pending[0].at)
                self._enqueue(pending.pop(0))
                continue
            while pending and pending[0].at <= self.now:
                self._enqueue(pending.pop(0))
            self._advance_one()
        return self._result()

    def _advance_clock_to(self, tick: int) -> None:
        if tick > self.source.step:
            self.source.advance_to(tick)
            self._log(tick, f"clock advanced to t={tick} (no pulls)")

    @property
    def now(self) -> int:
        return self.source.step

    # ------------------------------------------------------------------
    # scheduling
    # ------------------------------------------------------------------
    def _advance_one(self) -> None:
        self._apply_cancellations()
        fill = self.running
        if fill is None:
            return
        if not any(sub.live for sub in fill.subs):
            self._abort_fill(fill, "all readers cancelled")
            return
        if fill.next_chunk >= fill.n_chunks:
            self._finish_fill(fill)
            return

        idx = fill.next_chunk
        fill.next_chunk += 1
        start, end = self._bounds(fill, idx)
        cached = self.cache.get(fill.key, fill.version, idx)
        if cached is not None:
            origin = "cache_hit"
            step = self.now
            self._log(step, f"fill#{fill.fill_id} reused cached v{fill.version} "
                            f"chunk {idx} [{start},{end})")
        else:
            try:
                data = self.source.pull(fill.version, idx)
            except SourceUnavailable:
                self._abort_for_reversion(fill)
                return
            if self.source.current_version() != fill.version \
                    or not self.source.has(fill.version):
                # The pull retired this generation (reversion or revocation);
                # its bytes must never reach a rebinding reader or the cache.
                self._abort_for_reversion(fill)
                return
            self.cache.put(fill.key, fill.version, idx, data, self.now)
            fill.bytes_pulled += len(data)
            origin = "fill"
            step = self.now
            self._log(step, f"fill#{fill.fill_id} pulled v{fill.version} "
                            f"chunk {idx} [{start},{end})")

        for sub in fill.subs:
            if sub.live and sub.version == fill.version and sub.is_early:
                self._deliver(sub, fill, idx, start, end, origin=origin,
                              purpose="early", step=step, verified=False)
                if sub.satisfied and sub.range_complete_at is None:
                    sub.range_complete_at = step
        return

    def _apply_cancellations(self) -> None:
        done = self.source.step
        for sub in self.subs.values():
            if not sub.live:
                continue
            limit = sub.spec.cancel_after_pull
            if limit is not None and done >= limit:
                sub.cancelled = True
                sub.done_at = self.now
                self._log(self.now,
                          f"{sub.name} cancelled after {done} pull(s); "
                          f"{sub.served_bytes}B of v{sub.version} already "
                          f"delivered, {sub.early_bytes}B unverified")

    # ------------------------------------------------------------------
    # intake
    # ------------------------------------------------------------------
    def _enqueue(self, spec: ClientSpec) -> None:
        version = spec.want_version
        if version is None:
            version = self.source.current_version()
        if not self.source.has(version):
            raise SourceUnavailable(
                f"client {spec.name} wants v{version} of {self.source.key!r}, "
                f"which is not available")
        size = self.source.size(version)
        want_end = size if spec.range_end is None else min(size, spec.range_end)
        if spec.range_start >= want_end:
            raise ValueError(
                f"client {spec.name} range starts at/past EOF "
                f"({spec.range_start} >= {want_end})")
        sub = _Subscriber(spec=spec, want_start=spec.range_start,
                          want_end=want_end, want_version=spec.want_version,
                          version=version)
        self.subs[spec.name] = sub
        if spec.cancel_after_pull is not None and spec.cancel_after_pull <= 0:
            sub.cancelled = True
            sub.done_at = self.now
            self._log(self.now, f"{sub.name} cancelled on arrival")
            return

        if self.running is not None and self.running.live \
                and self.running.version == version:
            fill = self.running
            fill.subs.append(sub)
            self._log(self.now,
                      f"{sub.name} joined fill#{fill.fill_id} v{version} "
                      f"range=[{sub.want_start},{sub.want_end})")
            if sub.is_early:
                self._deliver_warm(sub, fill)
            return

        if self._served_from_hot_cache(sub, version):
            return

        self._start_fill(version, [sub], reason="cold miss")

    def _served_from_hot_cache(self, sub: _Subscriber, version: int) -> bool:
        """Serve a fully verified generation without touching the source."""
        if not self.cache.is_verified(self.source.key, version):
            return False
        idxs = self._wanted_indices(sub, version)
        if not idxs:
            return False
        if not all(self.cache.get(self.source.key, version, i) is not None
                   for i in idxs):
            return False
        for idx in idxs:
            start, end = self._bounds_for(version, idx)
            self._deliver(sub, None, idx, start, end, origin="cache_hit",
                          purpose="verified", step=self.now, verified=True)
        sub.done_at = self.now
        self._log(self.now, f"{sub.name} served entirely from hot cache "
                            f"v{version} (0 source pulls)")
        return True

    def _deliver_warm(self, sub: _Subscriber, fill: _Fill) -> None:
        """An early reader joining mid-fill gets chunks already pulled."""
        for idx in self._wanted_indices(sub, fill.version):
            if self.cache.get(fill.key, fill.version, idx) is None:
                continue
            start, end = self._bounds(fill, idx)
            self._deliver(sub, fill, idx, start, end, origin="cache_hit",
                          purpose="early", step=self.now, verified=False)
            if sub.satisfied and sub.range_complete_at is None:
                sub.range_complete_at = self.now

    def _start_fill(self, version: int, subs: list, *, reason: str) -> None:
        self._fill_counter += 1
        fill = _Fill(fill_id=self._fill_counter, key=self.source.key,
                     version=version, size=self.source.size(version),
                     n_chunks=self.source.n_chunks(version), subs=list(subs))
        self.fills.append(fill)
        self.running = fill
        names = ", ".join(s.name for s in subs)
        self._log(self.now, f"start fill#{fill.fill_id} v{version} "
                            f"{fill.n_chunks} chunk(s) for {names} ({reason})")

    # ------------------------------------------------------------------
    # completion
    # ------------------------------------------------------------------
    def _finish_fill(self, fill: _Fill) -> None:
        spec = self.source.spec(fill.version)
        ok, actual = self.cache.verify(fill.key, fill.version,
                                       fill.n_chunks, spec.digest)
        if not ok:
            self._fail_fill(fill, spec.digest, actual)
            return
        self.cache.mark_verified(fill.key, fill.version, actual)
        fill.verified = True
        self.running = None
        self._log(self.now, f"fill#{fill.fill_id} verified v{fill.version} "
                            f"({fill.bytes_pulled}B pulled, digest "
                            f"{actual[:12]}...)")
        for sub in fill.subs:
            if sub.done_at is not None and not sub.early_bytes:
                continue
            if sub.version != fill.version:
                continue
            if sub.early_bytes:
                sub.confirmed_at = self.now
                self._log(self.now,
                          f"{sub.name}'s {sub.early_bytes}B of early v"
                          f"{fill.version} bytes are confirmed by the digest")
            if not sub.live:
                continue
            for idx in self._wanted_indices(sub, fill.version):
                if (fill.version, idx) not in sub.delivered:
                    start, end = self._bounds(fill, idx)
                    self._deliver(sub, fill, idx, start, end,
                                  origin="cache_hit", purpose="verified",
                                  step=self.now, verified=True)
            if sub.satisfied:
                sub.done_at = self.now
                self._log(self.now,
                          f"{sub.name} complete v{fill.version} "
                          f"({sub.early_bytes}B were early, "
                          f"{sub.served_bytes - sub.early_bytes}B verified)")
        self._record_fill(fill)

    def _fail_fill(self, fill: _Fill, expected: str,
                   actual: Optional[str]) -> None:
        fill.aborted = True
        fill.aborted_reason = f"checksum mismatch on v{fill.version}"
        fill.failed_digest = (expected, actual)
        self.running = None
        self.cache.drop(fill.key, fill.version)
        step = self.now
        self._log(step, f"fill#{fill.fill_id} FAILED checksum v{fill.version} "
                        f"(expected {expected[:12]}..., got "
                        f"{(actual or 'nothing')[:12]}...)")
        for sub in fill.subs:
            if sub.version != fill.version:
                continue
            err = IntegrityError(
                fill.key, fill.version, expected, actual,
                served_bytes=sub.early_bytes,
                detail="assembled object did not match the catalogue digest")
            if sub.done_at is None:
                sub.error = err
                sub.done_at = step
            if sub.early_bytes:
                note = (f"{sub.name} already received {sub.early_bytes}B of "
                        f"unverified v{fill.version}; those bytes are now "
                        f"known-bad and must be revoked client-side")
                sub.exposure = note
                self._late_reject(sub.name, note)
                self._log(step, note)
        self._record_fill(fill)

    # ------------------------------------------------------------------
    # reversion / abort
    # ------------------------------------------------------------------
    def _abort_for_reversion(self, fill: _Fill) -> None:
        try:
            new_version = self.source.current_version()
        except SourceUnavailable:
            new_version = None
        fill.aborted = True
        fill.aborted_reason = (
            f"v{fill.version} superseded by v{new_version}"
            if new_version is not None else f"v{fill.version} revoked")
        self.running = None
        self.cache.drop(fill.key, fill.version)
        step = self.now
        self._log(step, f"fill#{fill.fill_id} aborted: {fill.aborted_reason}")
        survivors = []
        for sub in fill.subs:
            if sub.early_bytes:
                err = SupersededError(fill.key, sub.version,
                                      new_version if new_version is not None
                                      else sub.version, sub.early_bytes)
                if sub.done_at is None:
                    sub.error = err
                    sub.done_at = step
                note = (f"{sub.name} holds {sub.early_bytes}B of unverified "
                        f"v{sub.version}; {fill.aborted_reason}, so those "
                        f"bytes cannot be verified")
                sub.exposure = note
                self._late_reject(sub.name, note)
                self._log(step, note)
                continue
            if not sub.live:
                continue
            if new_version is None:
                sub.error = DeliveryError(
                    fill.key, f"{fill.key} v{fill.version} is no longer "
                              f"available", served_bytes=0)
                sub.done_at = step
                continue
            if sub.want_version is not None and sub.want_version != new_version:
                sub.error = SupersededError(fill.key, sub.version,
                                            new_version, 0)
                sub.done_at = step
                self._log(step, f"{sub.name} pinned v{sub.want_version}, no "
                                f"longer current; failed")
                continue
            old = sub.version
            sub.version = new_version
            sub.delivered.clear()
            sub.rebound.append((old, new_version))
            survivors.append(sub)
            self._log(step, f"{sub.name} rebound v{old} -> v{new_version} "
                            f"(no bytes delivered yet)")
        self._record_fill(fill)
        if survivors:
            self._start_fill(new_version, survivors,
                             reason=f"reversion of fill#{fill.fill_id}")

    def _abort_fill(self, fill: _Fill, why: str) -> None:
        fill.aborted = True
        fill.aborted_reason = why
        self.running = None
        self.cache.drop(fill.key, fill.version)
        step = self.now
        self._log(step, f"fill#{fill.fill_id} aborted: {why}")
        for sub in fill.subs:
            if sub.live and sub.version == fill.version:
                sub.error = DeliveryError(
                    fill.key, f"{fill.key} v{fill.version}: {why}",
                    served_bytes=sub.early_bytes)
                sub.done_at = step
        self._record_fill(fill)

    def _on_reversion(self, source: ObjectSource, old: int, new: int) -> None:
        purged = self.cache.drop(source.key, old)
        self._log(source.step,
                  f"cache: evicted {purged} chunk(s) of retired v{old}; "
                  f"catalogue now v{new}")

    def _late_reject(self, client: str, note: str) -> None:
        key = (client, note)
        if key in self._reject_keys:
            return
        self._reject_keys.add(key)
        self.late_rejects.append((client, note))

    # ------------------------------------------------------------------
    # delivery
    # ------------------------------------------------------------------
    def _deliver(self, sub: _Subscriber, fill: Optional[_Fill], idx: int,
                 start: int, end: int, *, origin: str, purpose: str,
                 step: int, verified: bool) -> None:
        dstart = max(start, sub.want_start)
        dend = min(end, sub.want_end)
        if dstart >= dend:
            return
        key = (sub.version, idx)
        if key in sub.delivered:
            return
        record = ServedRecord(
            client=sub.name, object_key=self.source.key,
            intent_version=(sub.want_version if sub.want_version is not None
                            else sub.version),
            served_version=sub.version,
            range_start=sub.want_start, range_end=sub.want_end,
            chunk_index=idx, chunk_start=dstart, chunk_end=dend,
            origin=origin, purpose=purpose, served_at=step,
            fill_id=fill.fill_id if fill is not None else 0,
            source_bytes_after=self._pulls_this_run())
        self.served.append(record)
        sub.delivered.add(key)
        length = dend - dstart
        sub.served_bytes += length
        if not verified:
            sub.early_bytes += length
        if sub.first_byte_at is None:
            sub.first_byte_at = step
        tag = "unverified" if not verified else "verified"
        self._log(step, f"{sub.name} <- v{sub.version} chunk {idx} "
                        f"[{dstart},{dend}) {origin}/{purpose} {tag}")

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------
    def _bounds(self, fill: _Fill, idx: int) -> tuple:
        return self._bounds_for(fill.version, idx)

    def _bounds_for(self, version: int, idx: int) -> tuple:
        start = idx * self.source.chunk_size
        return start, min(start + self.source.chunk_size,
                          self.source.size(version))

    def _wanted_indices(self, sub: _Subscriber, version: int) -> list:
        out = []
        for idx in range(self.source.n_chunks(version)):
            start, end = self._bounds_for(version, idx)
            if start < sub.want_end and end > sub.want_start:
                out.append(idx)
        return out

    def _log(self, step: int, text: str) -> None:
        self.events.append((step, text))

    def _pulls_this_run(self) -> int:
        return sum(length for _, _, length, _ in
                   self.source.fetches[self._fetch_start:])

    def _record_fill(self, fill: _Fill) -> None:
        self.fill_stats.append(FillStats(
            fill_id=fill.fill_id, key=fill.key, version=fill.version,
            chunks=fill.n_chunks, bytes_pulled=fill.bytes_pulled,
            verified=fill.verified,
            verified_at=self.now if fill.verified else None,
            aborted_reason=fill.aborted_reason,
            failed_digest=fill.failed_digest,
            subscribers={s.name for s in fill.subs}))

    # ------------------------------------------------------------------
    # result
    # ------------------------------------------------------------------
    def _result(self) -> SimulationResult:
        current = self.source.current_version()
        result = SimulationResult(spec=self.source.spec(current),
                                  unit="source-pulls")
        result.served = list(self.served)
        result.events = list(self.events)
        result.late_rejects = list(self.late_rejects)
        result.final_version = current
        result.fills = list(self.fill_stats)
        result.source_fetches = list(self.source.fetches[self._fetch_start:])
        for version, _, length, _ in result.source_fetches:
            result.fetches_by_version[version] = \
                result.fetches_by_version.get(version, 0) + length
        result.cache_bytes_retained = self.cache.cached_bytes()
        result.final_tick = self.now
        result.results = self._collect()
        return result

    def _collect(self) -> dict:
        out = {}
        for name, sub in self.subs.items():
            if sub.is_early:
                wait = sub.range_complete_at or sub.done_at
                wait_kind = "range_open"
            else:
                wait = sub.done_at
                wait_kind = "verified"
            out[name] = ClientReport(
                client=name,
                mode=sub.spec.mode,
                wanted_version=sub.want_version,
                final_version=sub.version,
                requested_bytes=sub.want_end - sub.want_start,
                delivered_bytes=sub.served_bytes,
                early_unverified_bytes=sub.early_bytes,
                first_byte_at=sub.first_byte_at,
                range_complete_at=sub.range_complete_at,
                done_at=sub.done_at,
                wait=wait,
                wait_kind=wait_kind,
                cancelled=sub.cancelled,
                complete=(sub.error is None and not sub.cancelled
                          and sub.satisfied),
                error=sub.error,
                exposure=sub.exposure,
                confirmed_at=sub.confirmed_at,
                rebound=list(sub.rebound),
            )
        return out


def run_simulation(source: ObjectSource, clients,
                   cache: Optional[FrameCache] = None) -> SimulationResult:
    """Drive one source through a set of client requests.

    ``clients`` is a list of :class:`ClientSpec` (or dicts with its fields).
    Faults and re-versions live on ``source`` as :class:`SourceHook` entries.
    """
    return Engine(source, cache).run(clients)
