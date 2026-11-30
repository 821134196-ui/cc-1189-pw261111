"""Behavioural tests for hot-cache fill, early/verified gates, re-versioning,
checksum failure and cancellation.

Every assertion is phrased in terms of the two things the accounting must
preserve: *bytes handed to each client* and *the object version those bytes
belong to*.
"""

from __future__ import annotations

import unittest

from pointwise_delivery.cache import FrameCache
from pointwise_delivery.engine import Engine, run_simulation
from pointwise_delivery.model import (ClientSpec, IntegrityError,
                                      SupersededError, compute_digest)
from pointwise_delivery.source import ObjectSource, SourceHook, SourceUnavailable

CHUNK = 32
KEY = "obj"


def body(seed: int, size: int = 128) -> bytes:
    return bytes((seed * 37 + i * 13) & 0xFF for i in range(size))


def source(version: int = 1, size: int = 128) -> ObjectSource:
    src = ObjectSource(key=KEY, chunk_size=CHUNK)
    src.publish(version, body(version, size))
    return src


class TestFillAndGates(unittest.TestCase):
    def test_coalesced_fill_pulls_each_byte_once(self):
        src = source()
        res = run_simulation(src, [
            ClientSpec(name="a", mode="verified"),
            ClientSpec(name="b", mode="verified"),
        ])
        self.assertEqual(res.pulled_bytes, 128)
        self.assertEqual(res.fetches_by_version, {1: 128})
        for name in ("a", "b"):
            info = res.results[name]
            self.assertTrue(info.complete)
            self.assertEqual(info.delivered_bytes, 128)
            self.assertEqual(res.served_bytes(client=name, origin="fill"), 0)
            self.assertEqual(res.served_bytes(client=name,
                                              origin="cache_hit"), 128)

    def test_verified_reader_gets_nothing_before_digest(self):
        src = source()
        res = run_simulation(src, [
            ClientSpec(name="early", range_start=0, range_end=64, mode="early"),
            ClientSpec(name="safe", mode="verified"),
        ])
        safe = res.results["safe"]
        self.assertEqual(safe.early_unverified_bytes, 0)
        safe_records = [r for r in res.served if r.client == "safe"]
        self.assertTrue(safe_records)
        # Every byte to "safe" was delivered at the verification tick.
        self.assertEqual({r.served_at for r in safe_records}, {128 // CHUNK})
        self.assertTrue(all(r.purpose == "verified" for r in safe_records))
        self.assertTrue(safe.complete)

    def test_early_reader_opens_before_verified_reader(self):
        src = source()
        res = run_simulation(src, [
            ClientSpec(name="early", range_start=0, range_end=64, mode="early"),
            ClientSpec(name="safe", mode="verified"),
        ])
        early = res.results["early"]
        safe = res.results["safe"]
        self.assertEqual(early.first_byte_at, 1)
        self.assertEqual(early.range_complete_at, 2)
        self.assertEqual(safe.done_at, 4)
        self.assertEqual(early.wait_kind, "range_open")
        self.assertLess(early.wait, safe.done_at)
        # Early bytes are unverified and fully accounted.
        self.assertEqual(early.early_unverified_bytes, 64)
        self.assertEqual(early.verified_bytes, 0)
        self.assertEqual(res.served_bytes(purpose="early"), 64)

    def test_early_reader_takes_only_its_range(self):
        src = source()
        res = run_simulation(src, [
            ClientSpec(name="early", range_start=8, range_end=40, mode="early"),
        ])
        # Chunk 0 [0,32) intersects [8,40): deliver only [8,32).
        # Chunk 1 [32,64) intersects: deliver only [32,40).
        recs = [r for r in res.served if r.client == "early"]
        self.assertEqual(
            [(r.chunk_start, r.chunk_end) for r in recs],
            [(8, 32), (32, 40)])
        self.assertEqual(res.results["early"].delivered_bytes, 32)

    def test_hot_cache_reader_costs_zero_source_bytes(self):
        src = source()
        cache = FrameCache()
        Engine(src, cache).run([ClientSpec(name="first", mode="verified")])
        before = src.bytes_pulled
        res = Engine(src, cache).run([
            ClientSpec(name="second", range_start=64, range_end=128,
                       mode="verified")])
        self.assertEqual(src.bytes_pulled, before)
        self.assertEqual(res.pulled_bytes, 0)
        self.assertEqual(res.served_bytes(client="second",
                                          origin="cache_hit"), 64)
        self.assertTrue(res.results["second"].complete)

    def test_unverified_cache_is_not_served_to_verified_reader(self):
        # An aborted fill leaves no usable cache behind; a fresh verified
        # reader must re-pull rather than trust half-warm bytes.
        src = source()
        cache = FrameCache()
        Engine(src, cache).run([
            ClientSpec(name="quitter", range_start=0, range_end=32,
                       mode="early", cancel_after_pull=1)])
        self.assertEqual(cache.cached_bytes(), 0)
        self.assertFalse(cache.is_verified(KEY, 1))
        res2 = Engine(src, cache).run([ClientSpec(name="safe", mode="verified")])
        self.assertTrue(res2.results["safe"].complete)
        self.assertEqual(res2.results["safe"].early_unverified_bytes, 0)


class TestReversion(unittest.TestCase):
    def test_reader_with_no_bytes_rebinds_and_gets_current_version(self):
        src = source()
        src.hooks = [SourceHook(at_step=2, version=1, action="reversion",
                                payload=body(2))]
        res = run_simulation(src, [ClientSpec(name="full", mode="verified")])
        info = res.results["full"]
        self.assertEqual(info.rebound, [(1, 2)])
        self.assertEqual(info.final_version, 2)
        self.assertTrue(info.complete)
        self.assertFalse(info.early_unverified_bytes)
        self.assertEqual({r.served_version for r in res.served}, {2})
        self.assertEqual(res.fetches_by_version.get(2), 128)
        self.assertEqual(res.final_version, 2)

    def test_early_bytes_of_retired_version_are_flagged_not_silently_kept(self):
        src = source()
        src.hooks = [SourceHook(at_step=2, version=1, action="reversion",
                                payload=body(2))]
        res = run_simulation(src, [
            ClientSpec(name="early", range_start=0, range_end=64, mode="early"),
        ])
        info = res.results["early"]
        self.assertIsInstance(info.error, SupersededError)
        self.assertEqual(info.error.served_version, 1)
        self.assertEqual(info.error.current_version, 2)
        self.assertEqual(info.early_unverified_bytes, 32)
        self.assertTrue(info.exposure)
        self.assertEqual([c for c, _ in res.late_rejects], ["early"])
        # Nothing of the retired v1 was ever stamped as v2.
        v1 = [r for r in res.served if r.served_version == 1]
        self.assertEqual(sum(r.length for r in v1), 32)

    def test_pinned_reader_to_retired_version_fails(self):
        src = source()
        src.hooks = [SourceHook(at_step=2, version=1, action="reversion",
                                payload=body(2))]
        res = run_simulation(src, [
            ClientSpec(name="pinned", mode="verified", want_version=1),
        ])
        info = res.results["pinned"]
        self.assertIsInstance(info.error, SupersededError)
        self.assertEqual(info.delivered_bytes, 0)
        self.assertFalse(info.complete)

    def test_retired_generation_is_evicted_from_cache(self):
        src = source()
        cache = FrameCache()
        src.hooks = [SourceHook(at_step=2, version=1, action="reversion",
                                payload=body(2))]
        Engine(src, cache).run([ClientSpec(name="full", mode="verified")])
        self.assertEqual(cache.cached_bytes(KEY, 1), 0)
        self.assertTrue(cache.is_verified(KEY, 2))
        self.assertFalse(cache.is_verified(KEY, 1))

    def test_early_reader_arriving_after_reversion_binds_to_new_version(self):
        src = source()
        cache = FrameCache()
        src.hooks = [SourceHook(at_step=2, version=1, action="reversion",
                                payload=body(2))]
        res = Engine(src, cache).run([
            ClientSpec(name="full", mode="verified"),
            ClientSpec(name="late", range_start=0, range_end=64, mode="early",
                       at=2),
        ])
        late = res.results["late"]
        self.assertEqual(late.final_version, 2)
        self.assertTrue(all(r.served_version == 2 for r in res.served
                            if r.client == "late"))


class TestChecksumFailure(unittest.TestCase):
    def test_verified_reader_errors_and_gets_no_bytes(self):
        src = source()
        src.hooks = [SourceHook(at_step=2, version=1, action="corrupt")]
        res = run_simulation(src, [ClientSpec(name="safe", mode="verified")])
        info = res.results["safe"]
        self.assertIsInstance(info.error, IntegrityError)
        self.assertEqual(info.error.version, 1)
        self.assertEqual(info.error.served_bytes, 0)
        self.assertEqual(info.delivered_bytes, 0)
        self.assertFalse(info.complete)
        # Nothing at all was handed over, so no client-facing revocation.
        self.assertEqual(res.late_rejects, [])

    def test_early_reader_gets_late_revocation_for_held_bytes(self):
        src = source()
        src.hooks = [SourceHook(at_step=3, version=1, action="corrupt")]
        res = run_simulation(src, [
            ClientSpec(name="early", range_start=0, range_end=64, mode="early"),
        ])
        info = res.results["early"]
        self.assertIsInstance(info.error, IntegrityError)
        self.assertEqual(info.error.version, 1)
        self.assertEqual(info.early_unverified_bytes, 64)
        self.assertEqual(info.error.served_bytes, 64)
        self.assertTrue(info.exposure)
        held = [r for r in res.served
                if r.client == "early" and r.served_version == 1]
        self.assertEqual(sum(r.length for r in held), 64)
        self.assertEqual(len(res.late_rejects), 1)

    def test_failed_fill_evicts_cache_and_does_not_poison_hot_reads(self):
        src = source()
        cache = FrameCache()
        src.hooks = [SourceHook(at_step=2, version=1, action="corrupt")]
        Engine(src, cache).run([ClientSpec(name="safe", mode="verified")])
        self.assertFalse(cache.is_verified(KEY, 1))
        self.assertEqual(cache.cached_bytes(KEY, 1), 0)
        # A retry re-pulls from the source instead of trusting the cache.
        res = Engine(src, cache).run([ClientSpec(name="retry", mode="verified")])
        self.assertEqual(res.pulled_bytes, 128)
        self.assertTrue(res.results["retry"].complete)

    def test_digest_reported_matches_catalogue_claim(self):
        data = body(1)
        src = source()
        src.hooks = [SourceHook(at_step=1, version=1, action="corrupt")]
        res = run_simulation(src, [ClientSpec(name="safe", mode="verified")])
        err = res.results["safe"].error
        self.assertEqual(err.expected, compute_digest(data))
        self.assertNotEqual(err.actual, err.expected)


class TestCancellation(unittest.TestCase):
    def test_cancelled_reader_keeps_delivered_bytes_on_record(self):
        src = source()
        res = run_simulation(src, [
            ClientSpec(name="early", range_start=0, range_end=64, mode="early",
                       cancel_after_pull=1),
            ClientSpec(name="survivor", mode="verified"),
        ])
        info = res.results["early"]
        self.assertTrue(info.cancelled)
        self.assertEqual(info.delivered_bytes, 32)
        self.assertEqual(info.early_unverified_bytes, 32)
        self.assertFalse(info.complete)
        self.assertEqual(res.served_bytes(client="early"), 32)
        self.assertTrue(res.results["survivor"].complete)

    def test_all_readers_cancelled_aborts_fill_without_extra_pulls(self):
        src = source()
        res = run_simulation(src, [
            ClientSpec(name="only", range_start=0, range_end=64, mode="early",
                       cancel_after_pull=2)])
        self.assertEqual(res.pulled_bytes, 64)
        self.assertEqual(res.final_tick, 2)
        self.assertEqual(len(res.fills), 1)
        self.assertIn("cancelled", res.fills[0].aborted_reason)

    def test_cancelled_reader_still_gets_late_revocation_when_digest_fails(self):
        src = source()
        src.hooks = [SourceHook(at_step=3, version=1, action="corrupt")]
        res = run_simulation(src, [
            ClientSpec(name="bail", range_start=0, range_end=64, mode="early",
                       cancel_after_pull=2),
            ClientSpec(name="keeps_going", mode="verified"),
        ])
        info = res.results["bail"]
        self.assertTrue(info.cancelled)
        self.assertEqual(info.early_unverified_bytes, 64)
        # The cancellation does not excuse the system from telling the
        # client that the 64 bytes it received are bad.
        self.assertTrue(info.exposure)
        self.assertEqual([c for c, _ in res.late_rejects], ["bail"])
        self.assertIsInstance(res.results["keeps_going"].error,
                              IntegrityError)


class TestSourcePrimitives(unittest.TestCase):
    def test_revoked_generation_raises(self):
        src = source()
        src.hooks = [SourceHook(at_step=1, version=1, action="revoke")]
        src.pull(1, 0)  # the pull revokes v1 on completion
        with self.assertRaises(SourceUnavailable):
            src.pull(1, 1)

    def test_current_version_skips_revoked(self):
        src = source()
        src.publish(2, body(2))
        src.hooks = [SourceHook(at_step=1, version=2, action="revoke")]
        src.pull(2, 0)
        self.assertTrue(src.revoked(2))
        self.assertEqual(src.current_version(), 1)

    def test_bad_request_ranges_rejected(self):
        src = source()
        with self.assertRaises(ValueError):
            run_simulation(src, [ClientSpec(name="bad", range_start=128)])


if __name__ == "__main__":
    unittest.main()
