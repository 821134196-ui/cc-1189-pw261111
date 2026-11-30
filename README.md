# pointwise_delivery

A small, dependency-free simulator of **point-wise delivery of a cold object**
to several readers. It focuses on three things that interact badly in real
caches:

1. **Hot-cache fill.** Two clients miss the same cold key; one background fill
   pulls each chunk exactly once, and every byte later served from that fill is
   labelled `cache_hit` instead of costing another source pull.
2. **Delivery gates.** A reader can request the *verified* policy (nothing
   until the whole object's digest matches) or the *early* policy (any pulled
   chunk inside its requested range, immediately, marked unverified). A reader
   that wants only the head of the object can therefore open long before the
   whole object is downloadable.
3. **What happens when the world changes underneath you.** The source can
   re-version the object mid-fill, a generation can fail its checksum, and a
   reader can cancel. Each of those must produce a precise client-facing
   account: which bytes, which version, and whether they can still be trusted.

Nothing here talks to a network; the source is instrumented and deterministic,
so byte counts and wait times are reproducible.

## Model

| Concept | Meaning |
| --- | --- |
| `ObjectSource` | Catalogue + bytes. `publish()` adds an immutable generation; `pull()` returns one chunk and may raise `SourceUnavailable`. |
| version | Object generations are immutable and numbered. The *current* version is the highest non-revoked one. A byte is only ever valid for the version it was pulled from. |
| `SourceHook` | Fault attached to a pull: `corrupt` flips that pull's bytes (`pre`), `reversion` publishes a new generation (`post`), `revoke` retires the generation (`post`). |
| `FrameCache` | `(key, version, chunk) -> bytes`, plus a `verified` set. Verified generations may be served to any reader; unverified chunks never leave the engine except to an `early` reader that opted in. |
| `Engine.fill` | One sequential pull stream per generation. Readers subscribe; a fill is verified or aborted exactly once. |
| `ServedRecord` | One delivery: client, **served version**, requested range, chunk range actually handed over, origin (`fill`/`cache_hit`), purpose (`early`/`verified`), tick. |

The clock is logical: one tick per source pull. Waiting is therefore measured
in **pulls**, not wall-clock seconds, which is the only way to compare policies
deterministically.

### Policy semantics

* `early` — a chunk is delivered as soon as it is pulled (or already warm) if
  it overlaps the reader's range. Only the intersecting byte span is handed
  over. The bytes are recorded as `early_unverified_bytes`. If the generation
  later verifies, `confirmed_at` records the tick the exposure was cleared; if
  it fails, the reader gets an `IntegrityError`/`SupersededError` carrying the
  byte count it must revoke.
* `verified` — no bytes until the assembled digest matches the catalogue. All
  deliveries carry `purpose="verified"` and `verified_bytes` accounting.

### Re-versioning rules

* The engine checks the current version immediately after every pull. A pull
  that triggers a re-version is discarded; the partial fill is aborted and the
  retired generation is evicted from the cache (a warm v1 byte must never be
  served as v2).
* Readers with **zero delivered bytes** are transparently rebound to the new
  generation and recorded in `ClientReport.rebound` as `(old, new)` hops.
* Readers with **early bytes** are **not** rebound. Their exposure is pinned to
  the retired version, they receive a `SupersededError` naming both versions,
  and the byte count is listed in `SimulationResult.late_rejects`.
* Readers that pinned `want_version` to the retired generation fail with
  `SupersededError` and zero delivered bytes.

### Cancellation

* `cancel_after_pull=n` cancels once `n` source pulls have happened.
* Delivered bytes stay in the ledger — downstream consumers may already have
  used them — and the reader is reported with `cancelled=True`. The fill
  continues for survivors; if none remain it is aborted rather than pulling
  bytes nobody asked for.
* A cancelled reader can still be exposed later: if its generation fails its
  digest, the revocation notice is still owed and still reported.

## Running

```bash
python3 -m pointwise_delivery.demo          # prose timeline + comparison
python3 -m pointwise_delivery.demo --json   # raw accounting, versions and ranges preserved
python3 -m unittest discover -s tests -v     # test suite (stdlib only)
```

The demo runs two acts:

* **Act 1** — `head` (early, bytes `[0,64)`) and `full` (verified, whole
  object) share one fill; a `tail` reader then reads `[64,128)` from the warm
  cache and must cost the source **0** bytes.
* **Act 2** — v1 is superseded mid-fill, v2 later fails its checksum, and
  `bailout` cancels after reading v2 early. The output shows the rebinding
  notice (`full`), the supersession notice (`head`), the integrity error
  (`full`), and the late revocation owed to `bailout` despite its cancellation.

Sample from Act 1:

```
  head: opened at t=2 on v1 (64B unverified)
  full: completed at t=4 on v1 (128B verified)
  v1: earliest early byte at t=2 vs earliest fully-verified delivery at t=4:
      saves 2 pull(s) of wait, at the cost of bytes that must be revoked on failure
```

## Layout

```
pointwise_delivery/
  model.py    requests, served bytes, errors, client reports, results
  source.py   instrumented object source, re-versioning, fault hooks
  cache.py    per-(key, version, chunk) frame cache with verification trust
  engine.py   fill scheduling, delivery gates, reversion, cancellation
  report.py   timeline, accounting, policy comparison
  demo.py     the two-act scenario
tests/
  test_engine.py
```
