"""Human-readable timeline report and policy comparison.

The report answers two questions the scenario exists to ask:

1. How much waiting did opening early actually save?
   Measured in source pulls between a client's first byte and the moment a
   fully verified object would have reached it -- and, when a client wanted
   only a range, in pulls between its last wanted byte and full verification.

2. When something went wrong, what does the client get told?
   The report lists every (client, version, byte-range) delivery that later
   became unverifiable, together with the error text that must accompany it.
   Those late disclosures are reported *separately* from deliveries, because
   they are the part a naive system forgets to send.
"""

from __future__ import annotations

from .model import SimulationResult


def render_timeline(result: SimulationResult) -> str:
    lines = [
        f"Object {result.spec.key}: {result.spec.size}B in "
        f"{result.spec.n_chunks} chunk(s) of {result.spec.chunk_size}B; "
        f"catalogue version now v{result.final_version}",
        "",
        "Timeline (logical source pulls):",
    ]
    for step, text in result.events:
        lines.append(f"  t={step:>3}  {text}")
    lines.append("")
    lines.append("Delivered bytes:")
    if not result.served:
        lines.append("  (nothing delivered)")
    for rec in result.served:
        lines.append("  " + str(rec))
    lines.append("")
    lines.append("Fills:")
    for f in result.fills:
        state = "verified" if f.verified else f"aborted ({f.aborted_reason})"
        lines.append(
            f"  fill#{f.fill_id} v{f.version}: {f.bytes_pulled}B pulled, "
            f"{state}, subscribers={sorted(f.subscribers)}")
    lines.append("")
    lines.append("Per-client outcome:")
    for name in sorted(result.results):
        info = result.results[name]
        parts = [
            f"  {name:<12} mode={info.mode:<8} "
            f"v{info.final_version} "
            f"got={info.delivered_bytes}/{info.requested_bytes}B "
            f"({info.early_unverified_bytes}B arrived before verification)",
            f"first_byte@t={info.first_byte_at}",
            f"{info.wait_kind}_wait@t={info.wait}",
        ]
        if info.cancelled:
            parts.append("CANCELLED")
        if info.rebound:
            hops = " -> ".join(f"v{a}->v{b}" for a, b in info.rebound)
            parts.append(f"rebound {hops}")
        lines.append(", ".join(parts))
        if info.error is not None:
            lines.append(f"      error: {info.error}")
        if info.early_unverified_bytes and info.confirmed_at is not None:
            lines.append(
                f"      early bytes confirmed by digest at t="
                f"{info.confirmed_at} "
                f"(+{info.confirmed_at - (info.range_complete_at or 0)} "
                f"pulls after opening, unconfirmed meanwhile)")
        if info.exposure:
            lines.append(f"      late disclosure: {info.exposure}")
    lines.append("")
    lines.append("Accounting:")
    lines.append(f"  bytes pulled from source: {result.pulled_bytes} "
                 f"(by version: {_fmt_versions(result.fetches_by_version)})")
    lines.append(f"  bytes delivered to clients: "
                 f"{result.served_bytes()} "
                 f"(fill={result.served_bytes(origin='fill')}, "
                 f"cache_hit={result.served_bytes(origin='cache_hit')})")
    lines.append(f"  bytes delivered before verification: "
                 f"{_early_bytes(result)}")
    lines.append(f"  cache bytes retained: {result.cache_bytes_retained}")
    if result.late_rejects:
        lines.append("")
        lines.append("Late disclosures owed to clients "
                     "(bytes already handed over, later found unverifiable):")
        for client, note in result.late_rejects:
            lines.append(f"  - {note}")
    return "\n".join(lines)


def _fmt_versions(by_version: dict) -> str:
    if not by_version:
        return "none"
    return ", ".join(f"v{v}:{n}B" for v, n in sorted(by_version.items()))


def _early_bytes(result: SimulationResult) -> int:
    return sum(r.length for r in result.served if r.purpose == "early")


def compare_policies(result: SimulationResult) -> str:
    """Contrast what each client's wait bought it, and at what exposure.

    ``wait`` for an early reader is the pull tick at which its last wanted
    chunk arrived; for a verified reader it is the tick at which verified
    bytes arrived.  The saving is only meaningful between readers bound to
    the *same* generation, so early/verified are compared per final version.
    """
    lines = ["Policy comparison (wait measured in source pulls):"]
    early = [(n, i) for n, i in sorted(result.results.items())
             if i.mode == "early"]
    verified = [(n, i) for n, i in sorted(result.results.items())
                if i.mode == "verified"]
    if not early:
        lines.append("  no early readers in this run")
    for name, info in early:
        lines.append(
            f"  {name}: opened at t={info.wait} on v{info.final_version} "
            f"({info.early_unverified_bytes}B unverified)")
    for name, info in verified:
        lines.append(
            f"  {name}: completed at t={info.done_at} on v{info.final_version} "
            f"({info.verified_bytes}B verified)")
    versions = sorted({i.final_version for _, i in early + verified})
    for version in versions:
        e_waits = [i.wait for _, i in early
                   if i.final_version == version and i.wait is not None]
        v_dones = [i.done_at for _, i in verified
                   if i.final_version == version and i.done_at is not None]
        if e_waits and v_dones:
            e, v = min(e_waits), min(v_dones)
            lines.append(
                f"  v{version}: earliest early byte at t={e} vs earliest "
                f"fully-verified delivery at t={v}: saves {v - e} pull(s) of "
                f"wait, at the cost of bytes that must be revoked on failure")
    exposed = [(n, i) for n, i in sorted(result.results.items())
               if i.exposure]
    if exposed:
        lines.append("  exposure taken by early readers:")
        for name, info in exposed:
            lines.append(f"    {name}: {info.exposure}")
    return "\n".join(lines)
