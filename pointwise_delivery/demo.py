"""Two readers, one cold object, one of them wants only the head.

This is the scenario the package exists for.  It runs in two acts:

Act 1 -- the happy path.
    Reader ``head`` asks for bytes [0, 64) and opens as soon as each of those
    chunks is pulled.  Reader ``full`` asks for the whole object under the
    verified-only policy and waits for the digest.  The output quantifies the
    wait ``head`` avoided and the bytes the shared fill pulled once.  A tail
    reader then arrives after verification and must cost the source zero
    bytes.

Act 2 -- the same shape under stress.
    The source re-versions the object mid-fill; the new generation's full read
    then fails its checksum; and one early reader cancels.  The output shows
    what each reader is owed: a rebinding notice, an integrity error naming
    the version, a byte count of unverified data that must be revoked, and a
    notice that survives a cancellation.

Run with ``python -m pointwise_delivery.demo``; add ``--json`` for the raw
accounting (versions and byte ranges preserved) instead of prose.
"""

from __future__ import annotations

import argparse
import json
import sys

from .cache import FrameCache
from .engine import Engine
from .model import ClientSpec
from .report import compare_policies, render_timeline
from .source import ObjectSource, SourceHook

CHUNK = 32
KEY = "photos/raw/cat.dng"


def _body(seed: int, size: int) -> bytes:
    return bytes((seed * 37 + i * 13) & 0xFF for i in range(size))


def act_one():
    """Cold fill shared by an early head reader and a verified full reader,
    then a tail reader against the warm cache."""
    src = ObjectSource(key=KEY, chunk_size=CHUNK)
    src.publish(1, _body(1, 128))
    cache = FrameCache()

    first = Engine(src, cache).run([
        ClientSpec(name="head", range_start=0, range_end=2 * CHUNK,
                   mode="early"),
        ClientSpec(name="full", mode="verified"),
    ])
    pulls_first_wave = first.pulled_bytes

    # The tail reader is a separate run against the same warm cache, so its
    # own accounting starts at zero even though the source clock continues.
    tail = Engine(src, cache).run([
        ClientSpec(name="tail", range_start=2 * CHUNK, range_end=4 * CHUNK,
                   mode="verified"),
        ClientSpec(name="tail_early", range_start=2 * CHUNK,
                   range_end=4 * CHUNK, mode="early"),
    ])
    return first, tail, pulls_first_wave


def act_two():
    """Mid-fill re-version, checksum failure on the new generation, and one
    early reader that cancels before verification completes.

    * ``head`` is reading v1 early when v1 is superseded -- it keeps bytes of
      a generation that will never be verified (supersession notice).
    * ``full`` wants only verified bytes, is rebound to v2, pulls the whole
      object, and gets a checksum failure on v2 (integrity notice).
    * ``bailout`` arrives after the re-version, reads v2 early, then cancels
      -- yet still owes a revocation notice when v2's digest later fails.
    """
    src = ObjectSource(key=KEY, chunk_size=CHUNK)
    src.publish(1, _body(1, 128))
    src.hooks = [
        # After the second pull, v1 is superseded by a valid v2.
        SourceHook(at_step=2, version=1, action="reversion",
                   payload=_body(2, 128)),
        # Three pulls into v2, one pull's bytes are corrupted: the assembled
        # digest of v2 cannot match, so every reader of v2 fails.
        SourceHook(at_step=5, version=2, action="corrupt"),
    ]
    return Engine(src).run([
        ClientSpec(name="head", range_start=0, range_end=2 * CHUNK,
                   mode="early"),
        ClientSpec(name="full", mode="verified"),
        ClientSpec(name="bailout", range_start=0, range_end=2 * CHUNK,
                   mode="early", at=2, cancel_after_pull=5),
    ])


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--json", action="store_true",
                    help="emit raw accounting instead of prose")
    args = ap.parse_args(argv)

    happy, tail, pulls_first_wave = act_one()
    broken = act_two()

    if args.json:
        json.dump(
            {"happy": _as_dict(happy), "tail_hot": _as_dict(tail),
             "broken": _as_dict(broken)},
            sys.stdout, indent=2, default=_json_default)
        sys.stdout.write("\n")
        return 0

    print("=" * 76)
    print("ACT 1  one cold object; early head reader + verified full reader,")
    print("       then a tail reader against the warm cache")
    print("=" * 76)
    print(render_timeline(happy))
    print()
    print(compare_policies(happy))
    print(f"\nFirst wave pulled {pulls_first_wave}B from source for two readers.")
    print("-" * 76)
    print("Tail reader arriving after verification "
          "(should pull 0 source bytes):")
    print(render_timeline(tail))
    print()
    print("=" * 76)
    print("ACT 2  mid-fill re-version -> checksum failure -> reader cancels")
    print("=" * 76)
    print(render_timeline(broken))
    print()
    print(compare_policies(broken))
    return 0


def _as_dict(result):
    return {
        "object": result.spec.key,
        "chunk_size": result.spec.chunk_size,
        "final_version": result.final_version,
        "pulled_bytes": result.pulled_bytes,
        "fetches_by_version": result.fetches_by_version,
        "cache_bytes_retained": result.cache_bytes_retained,
        "events": result.events,
        "deliveries": [
            {
                "client": r.client,
                "served_version": r.served_version,
                "intent_version": r.intent_version,
                "bytes": [r.chunk_start, r.chunk_end],
                "origin": r.origin,
                "purpose": r.purpose,
                "at": r.served_at,
            }
            for r in result.served
        ],
        "clients": {
            name: {
                "mode": info.mode,
                "final_version": info.final_version,
                "requested_bytes": info.requested_bytes,
                "delivered_bytes": info.delivered_bytes,
                "early_unverified_bytes": info.early_unverified_bytes,
                "first_byte_at": info.first_byte_at,
                "done_at": info.done_at,
                "cancelled": info.cancelled,
                "rebound": info.rebound,
                "error": str(info.error) if info.error else None,
                "exposure": info.exposure,
            }
            for name, info in result.results.items()
        },
        "late_disclosures": result.late_rejects,
        "fills": [
            {
                "fill_id": f.fill_id,
                "version": f.version,
                "bytes_pulled": f.bytes_pulled,
                "verified": f.verified,
                "aborted_reason": f.aborted_reason,
            }
            for f in result.fills
        ],
    }


def _json_default(obj):
    if isinstance(obj, set):
        return sorted(obj)
    raise TypeError(f"not serialisable: {type(obj)!r}")


if __name__ == "__main__":
    raise SystemExit(main())
