#!/usr/bin/env python3
"""Offline regression tests for scan-completeness, streaming drift memory and baseline-write safety.

Covers the auditor findings: a Tier-1 scan that dies after page 1 must NEVER look complete (no phantom 'removed'
drift billing), drift must stream page-by-page, and full / baselineOnly runs may only write a baseline after a
COMPLETE scan (and a plain full run never overwrites an existing baseline).
"""

from __future__ import annotations

import asyncio
from decimal import Decimal
import json
from pathlib import Path
import re
import socket
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src import security as sec_mod  # noqa: E402
from src.drift_store import (  # noqa: E402
    SNAPSHOT_KV_STORE_NAME,
    CorruptSnapshotError,
    DriftAccumulator,
    SnapshotState,
    baseline_shard_key,
    load_baseline_snapshot,
    safe_kv_prefix,
    snapshot_from_products,
    write_baseline_snapshot,
)
from src.http_client import (  # noqa: E402
    MAX_429_SLEEP_BUDGET_SECS,
    PerHostRateLimiter,
    RateLimitedError,
    ShopifyHttpClient,
)
from src.main import run_apify_actor  # noqa: E402
from src.robots import RobotsPolicy  # noqa: E402
from src.shopify_scraper import extract_store_products  # noqa: E402
from tests.test_drift_kv_and_billing import _FakeActor, _FakeKVS, _RealChargingActor  # noqa: E402

FAKE_DNS = lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731
STORE = "https://shop.example.com"


def _reader(payload: bytes):
    pos = [0]

    def read_fn(n: int) -> bytes:
        out = payload[pos[0] : pos[0] + n]
        pos[0] += len(out)
        return out

    return read_fn


def _catalog(n: int, *, price: str = "10.00") -> list[dict]:
    return [
        {
            "id": 1000 + i,
            "handle": f"item-{i}",
            "title": f"Item {i}",
            "variants": [
                {"id": 100000 + i * 2, "title": "A", "price": price, "compare_at_price": None, "available": True},
                {"id": 100000 + i * 2 + 1, "title": "B", "price": price, "compare_at_price": None, "available": True},
            ],
        }
        for i in range(n)
    ]


class _Store:
    """Mutable offline storefront: serves /products.json pages, optionally breaking from a given page."""

    def __init__(self, catalog: list[dict], *, break_from_page: int | None = None, mode: str = "500") -> None:
        self.catalog = catalog
        self.break_from_page = break_from_page
        self.mode = mode
        self.pages_requested: list[int] = []

    def transport(self, url, headers, timeout, pinned_targets=()):  # noqa: ANN001
        if url.endswith("/robots.txt"):
            return 200, {}, _reader(b"User-agent: *\n"), lambda: None
        if "/products.json" not in url:
            return 404, {}, _reader(b""), lambda: None
        page = int(re.search(r"page=(\d+)", url).group(1))  # type: ignore[union-attr]
        self.pages_requested.append(page)
        if self.break_from_page is not None and page >= self.break_from_page:
            if self.mode == "500":
                return 500, {}, _reader(b"upstream exploded"), lambda: None
            if self.mode == "html":
                return 200, {}, _reader(b"<html><body>maintenance</body></html>"), lambda: None
            if self.mode == "nokey":
                return 200, {}, _reader(b'{"error": "schema changed"}'), lambda: None
            if self.mode == "oserror":
                raise OSError("connection reset by peer")
            if self.mode == "429":
                return 429, {"retry-after": "0.1"}, _reader(b""), lambda: None
            if self.mode == "403":
                return 403, {}, _reader(b""), lambda: None
            if self.mode == "same":
                page = 1
        chunk = self.catalog[(page - 1) * 250 : page * 250]
        return 200, {}, _reader(json.dumps({"products": chunk}).encode("utf-8")), lambda: None

    def client(self) -> ShopifyHttpClient:
        return ShopifyHttpClient(
            rate_limiter=PerHostRateLimiter(max_rps=10_000.0),
            transport=self.transport,
            sleeper=lambda _s: None,
        )


class Tier1CompletenessTests(unittest.TestCase):
    def _extract(self, store: _Store, **kw):  # noqa: ANN003, ANN202
        with patch.object(sec_mod, "DNS_RESOLVER", FAKE_DNS):
            return extract_store_products(store.client(), STORE, **kw)

    def test_failure_after_page_one_is_never_reported_as_complete(self) -> None:
        for mode in ("500", "html", "nokey", "oserror", "429", "403"):
            with self.subTest(mode=mode):
                store = _Store(_catalog(500), break_from_page=2, mode=mode)
                res = self._extract(store)
                self.assertEqual(res.status, "extracted")
                self.assertEqual(res.total_products_returned, 250)
                self.assertEqual(len(res.products), 250)
                self.assertIs(res.truncated, True, f"mode={mode} must be truncated")
                self.assertTrue((res.incomplete_reason or "").startswith("page_2:"), res.incomplete_reason)

    def test_complete_scans_are_not_truncated(self) -> None:
        # short last page
        res = self._extract(_Store(_catalog(260)))
        self.assertEqual((res.total_products_returned, res.truncated, res.incomplete_reason), (260, False, None))
        # exact multiple of 250 -> terminated by an EMPTY page 3 (still complete)
        store = _Store(_catalog(500))
        res = self._extract(store)
        self.assertEqual((res.total_products_returned, res.truncated), (500, False))
        self.assertEqual(store.pages_requested, [1, 2, 3])

    def test_store_ignoring_page_param_terminates_and_is_truncated(self) -> None:
        store = _Store(_catalog(500), break_from_page=2, mode="same")
        res = self._extract(store)
        self.assertIs(res.truncated, True)
        self.assertIn("pagination_not_advancing", res.incomplete_reason or "")
        self.assertEqual(res.total_products_returned, 250)
        self.assertLessEqual(len(store.pages_requested), 3)

    def test_deadline_before_first_page_is_truncated_not_complete(self) -> None:
        res = self._extract(_Store(_catalog(10)), deadline=0.0)
        self.assertIs(res.truncated, True)
        self.assertIs(res.deadline_reached, True)
        self.assertEqual(res.incomplete_reason, "deadline_reached")

    def test_max_products_cap_marks_truncated_with_reason(self) -> None:
        res = self._extract(_Store(_catalog(600)), max_products=300)
        self.assertEqual(res.total_products_returned, 300)
        self.assertIs(res.truncated, True)
        self.assertEqual(res.incomplete_reason, "max_products_reached")


class TruncatedScansNeverBillPhantomRemovals(unittest.TestCase):
    def _run(self, actor: _FakeActor, store: _Store):  # noqa: ANN202
        with patch.object(sec_mod, "DNS_RESOLVER", FAKE_DNS):
            return asyncio.run(run_apify_actor(actor=actor, client=store.client()))

    def test_two_consecutive_truncated_drift_scans_emit_no_removed_events(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        catalog = _catalog(500)

        seed = _FakeActor({"storeUrl": STORE}, shared_stores=shared)
        self._run(seed, _Store(catalog))
        prefix = safe_kv_prefix("default-shopify-drift", "shop.example.com")
        base, _ = asyncio.run(load_baseline_snapshot(shared[SNAPSHOT_KV_STORE_NAME], prefix))
        assert base is not None
        self.assertEqual(len(base.variants), 1000)

        for mode in ("500", "html"):
            actor = _RealChargingActor({"storeUrl": STORE, "onlyChanges": True}, max_total_charge_usd=Decimal("1"), shared_stores=shared)
            diag = self._run(actor, _Store(catalog, break_from_page=2, mode=mode))
            assert diag is not None
            self.assertEqual(actor.pushed, [], "no drift events may be produced by a cut-short scan")
            self.assertEqual(actor.charges, [("store_snapshot_compared", 1)])
            self.assertIs(diag["stores"][0]["truncated"], True)
            self.assertTrue(diag["stores"][0]["incomplete_reason"].startswith("page_2:"))

        base_after, _ = asyncio.run(load_baseline_snapshot(shared[SNAPSHOT_KV_STORE_NAME], prefix))
        assert base_after is not None
        self.assertEqual(len(base_after.variants), 1000, "baseline must not lose the unseen variants")
        self.assertEqual(base_after.miss_streaks, {}, "truncated scans must not even record a miss strike")

        # A later COMPLETE scan sees the same catalog => still zero drift (nothing was falsely 'added'/'removed').
        ok = _FakeActor({"storeUrl": STORE, "onlyChanges": True}, shared_stores=shared)
        self._run(ok, _Store(catalog))
        self.assertEqual(ok.pushed, [])

    def test_truncated_scan_still_reports_real_changes_it_did_see(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        self._run(_FakeActor({"storeUrl": STORE}, shared_stores=shared), _Store(_catalog(500)))
        cheaper = _catalog(500)
        cheaper[0]["variants"][0]["price"] = "7.50"  # on page 1: genuinely observed
        actor = _FakeActor({"storeUrl": STORE, "onlyChanges": True}, shared_stores=shared)
        self._run(actor, _Store(cheaper, break_from_page=2, mode="500"))
        self.assertEqual(len(actor.pushed), 1)
        self.assertEqual(actor.pushed[0]["product_id"], "1000")
        self.assertIs(actor.pushed[0].get("truncated"), True)

    def test_empty_scan_in_drift_mode_is_skipped_without_charge(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        self._run(_FakeActor({"storeUrl": STORE}, shared_stores=shared), _Store(_catalog(5)))
        actor = _FakeActor({"storeUrl": STORE, "onlyChanges": True}, shared_stores=shared)
        diag = self._run(actor, _Store([]))
        assert diag is not None
        self.assertEqual(diag["stores"][0]["status"], "empty_scan_skipped")
        self.assertEqual((actor.charges, actor.pushed), ([], []))

    def test_corrupt_baseline_shard_is_detected_not_treated_as_smaller_baseline(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        self._run(_FakeActor({"storeUrl": STORE}, shared_stores=shared), _Store(_catalog(5)))
        prefix = safe_kv_prefix("default-shopify-drift", "shop.example.com")
        kvs = shared[SNAPSHOT_KV_STORE_NAME]
        del kvs.store[baseline_shard_key(prefix, 0)]
        with self.assertRaises(CorruptSnapshotError):
            asyncio.run(load_baseline_snapshot(kvs, prefix))
        actor = _FakeActor({"storeUrl": STORE, "onlyChanges": True}, shared_stores=shared)
        diag = self._run(actor, _Store(_catalog(5)))
        assert diag is not None
        self.assertEqual(diag["stores"][0]["status"], "baseline_corrupt")
        self.assertEqual((actor.charges, actor.pushed), ([], []))


class BaselineWritePolicyTests(unittest.TestCase):
    def _run(self, actor: _FakeActor, store: _Store):  # noqa: ANN202
        with patch.object(sec_mod, "DNS_RESOLVER", FAKE_DNS):
            return asyncio.run(run_apify_actor(actor=actor, client=store.client()))

    @staticmethod
    def _variants(shared: dict[str, _FakeKVS]) -> dict[str, tuple[str, str, bool]]:
        prefix = safe_kv_prefix("default-shopify-drift", "shop.example.com")
        base, _ = asyncio.run(load_baseline_snapshot(shared[SNAPSHOT_KV_STORE_NAME], prefix))
        assert base is not None
        return base.variants

    def test_truncated_full_run_never_seeds_a_baseline(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        actor = _FakeActor({"storeUrl": STORE}, shared_stores=shared)
        diag = self._run(actor, _Store(_catalog(500), break_from_page=2, mode="500"))
        assert diag is not None
        self.assertEqual(diag["stores"][0]["baseline_action"], "skipped_incomplete_scan")
        self.assertNotIn(SNAPSHOT_KV_STORE_NAME, {k for k, v in shared.items() if v.store})

    def test_max_products_capped_full_run_never_seeds_a_baseline(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        actor = _FakeActor({"storeUrl": STORE, "maxProducts": 5}, shared_stores=shared)
        diag = self._run(actor, _Store(_catalog(20)))
        assert diag is not None
        self.assertIs(diag["stores"][0]["truncated"], True)
        self.assertEqual(diag["stores"][0]["baseline_action"], "skipped_incomplete_scan")

    def test_full_run_seeds_once_then_never_overwrites_undelivered_drift(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        d1 = self._run(_FakeActor({"storeUrl": STORE}, shared_stores=shared), _Store(_catalog(5)))
        assert d1 is not None
        self.assertEqual(d1["stores"][0]["baseline_action"], "seeded")
        before = self._variants(shared)

        repriced = _catalog(5, price="99.00")
        d2 = self._run(_FakeActor({"storeUrl": STORE}, shared_stores=shared), _Store(repriced))
        assert d2 is not None
        self.assertEqual(d2["stores"][0]["baseline_action"], "kept_existing")
        self.assertEqual(self._variants(shared), before, "a full run must not swallow undelivered drift")

        drift = _FakeActor({"storeUrl": STORE, "onlyChanges": True}, shared_stores=shared)
        self._run(drift, _Store(repriced))
        self.assertEqual(len(drift.pushed), 5, "the drift that the full run did not touch is still reported")

    def test_baseline_only_overwrites_only_on_complete_scan(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        self._run(_FakeActor({"storeUrl": STORE}, shared_stores=shared), _Store(_catalog(500)))
        before = self._variants(shared)

        broken = _FakeActor({"storeUrl": STORE, "baselineOnly": True}, shared_stores=shared)
        d_bad = self._run(broken, _Store(_catalog(500, price="1.00"), break_from_page=2, mode="500"))
        assert d_bad is not None
        self.assertEqual(d_bad["stores"][0]["status"], "baseline_not_recorded")
        self.assertEqual(self._variants(shared), before)

        good = _FakeActor({"storeUrl": STORE, "baselineOnly": True}, shared_stores=shared)
        d_ok = self._run(good, _Store(_catalog(500, price="1.00")))
        assert d_ok is not None
        self.assertEqual(d_ok["stores"][0]["status"], "baseline_recorded")
        self.assertTrue(all(v[0] == "1.00" for v in self._variants(shared).values()))
        self.assertEqual(good.charges, [])


class StreamingDriftTests(unittest.TestCase):
    def test_drift_streams_pages_and_never_materializes_products(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        catalog = _catalog(800)
        with patch.object(sec_mod, "DNS_RESOLVER", FAKE_DNS):
            asyncio.run(run_apify_actor(actor=_FakeActor({"storeUrl": STORE}, shared_stores=shared), client=_Store(catalog).client()))

            seen: dict[str, object] = {"page_sizes": [], "returned_products": None}

            def spying_extract(client, raw, **kw):  # noqa: ANN001, ANN003, ANN202
                on_page = kw.pop("on_page")
                self.assertIsNotNone(on_page, "drift mode must stream through on_page")

                def wrapped(page):  # noqa: ANN001, ANN202
                    seen["page_sizes"].append(len(page))  # type: ignore[union-attr]
                    return on_page(page)

                res = extract_store_products(client, raw, on_page=wrapped, **kw)
                seen["returned_products"] = list(res.products)
                return res

            changed = _catalog(800)
            changed[700]["variants"][1]["available"] = False
            drift = _FakeActor({"storeUrl": STORE, "onlyChanges": True}, shared_stores=shared)
            asyncio.run(run_apify_actor(actor=drift, client=_Store(changed).client(), extract_fn=spying_extract))

        self.assertEqual(seen["page_sizes"], [250, 250, 250, 50])
        self.assertEqual(seen["returned_products"], [])
        self.assertEqual(len(drift.pushed), 1)
        self.assertEqual(drift.pushed[0]["variant_changes"][0]["change_types"], ["availability_changed"])
        self.assertEqual(drift.pushed[0]["handle"], "item-700")

    def test_accumulator_cap_stops_scan_and_suppresses_removals(self) -> None:
        products = _catalog(10)
        from src.shopify_scraper import normalize_shopify_product

        norm = [
            normalize_shopify_product(p, store_url=STORE, store_domain="shop.example.com", extraction_tier="t") for p in products
        ]
        base = snapshot_from_products("shop.example.com", norm)  # type: ignore[arg-type]
        acc = DriftAccumulator(base, store_domain="shop.example.com", max_variants=6)
        self.assertFalse(acc.add_page(norm))  # type: ignore[arg-type]
        self.assertTrue(acc.capped)
        comp = acc.finalize(truncated=False)
        self.assertEqual(comp.drift_events, [], "capped scan must behave as truncated (no removals)")

    def test_streamed_result_matches_materialized_result(self) -> None:
        from src.drift_store import compute_store_drift
        from src.shopify_scraper import normalize_shopify_product

        def norm(cat):  # noqa: ANN001, ANN202
            return [normalize_shopify_product(p, store_url=STORE, store_domain="shop.example.com", extraction_tier="t") for p in cat]

        base = snapshot_from_products("shop.example.com", norm(_catalog(40)))  # type: ignore[arg-type]
        now = _catalog(40)
        now[3]["variants"][0]["price"] = "11.00"
        now.pop(7)
        now.append(_catalog(41)[40])
        current = norm(now)
        whole = compute_store_drift(base, current, store_domain="shop.example.com")  # type: ignore[arg-type]
        acc = DriftAccumulator(base, store_domain="shop.example.com")
        for i in range(0, len(current), 7):
            acc.add_page(current[i : i + 7])  # type: ignore[arg-type]
        streamed = acc.finalize()
        strip = lambda evs: [{k: v for k, v in e.items() if k != "detected_at"} for e in evs]  # noqa: E731
        self.assertEqual(strip(streamed.drift_events), strip(whole.drift_events))
        self.assertEqual(streamed.next_miss_streaks, whole.next_miss_streaks)


class VariantCapTests(unittest.TestCase):
    def _run(self, actor: _FakeActor, store: _Store):  # noqa: ANN202
        with patch.object(sec_mod, "DNS_RESOLVER", FAKE_DNS):
            return asyncio.run(run_apify_actor(actor=actor, client=store.client()))

    def test_scan_exceeding_cap_is_truncated_and_never_removes(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        self._run(_FakeActor({"storeUrl": STORE}, shared_stores=shared), _Store(_catalog(2)))  # 4 variants
        with patch("src.main.DRIFT_MAX_VARIANTS", 4):
            actor = _FakeActor({"storeUrl": STORE, "onlyChanges": True}, shared_stores=shared)
            diag = self._run(actor, _Store(_catalog(5)[1:]))  # product 1000 vanished, 3 products appear
        assert diag is not None
        st = diag["stores"][0]
        self.assertIs(st["truncated"], True)
        self.assertEqual(st["incomplete_reason"], "drift_variant_cap_reached")
        removed = [vc for ev in actor.pushed for vc in ev["variant_changes"] if "removed" in vc["change_types"]]
        self.assertEqual(removed, [])

    def test_baseline_larger_than_cap_is_refused_without_charge(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        self._run(_FakeActor({"storeUrl": STORE}, shared_stores=shared), _Store(_catalog(5)))  # 10 variants
        with patch("src.main.DRIFT_MAX_VARIANTS", 6):
            actor = _FakeActor({"storeUrl": STORE, "onlyChanges": True}, shared_stores=shared)
            diag = self._run(actor, _Store(_catalog(5)))
        assert diag is not None
        self.assertEqual(diag["stores"][0]["status"], "baseline_exceeds_variant_cap")
        self.assertEqual((actor.charges, actor.pushed), ([], []))

    def test_full_run_over_cap_delivers_products_but_records_no_baseline(self) -> None:
        shared: dict[str, _FakeKVS] = {}
        with patch("src.main.DRIFT_MAX_VARIANTS", 6):
            actor = _FakeActor({"storeUrl": STORE}, shared_stores=shared)
            diag = self._run(actor, _Store(_catalog(5)))
        assert diag is not None
        self.assertEqual(diag["stores"][0]["baseline_action"], "skipped_variant_cap")
        self.assertEqual(len(actor.pushed), 5)
        self.assertNotIn(SNAPSHOT_KV_STORE_NAME, {k for k, v in shared.items() if v.store})


class RobotsTokenAndRateLimitBudgetTests(unittest.TestCase):
    def test_agent_token_must_match_exactly_not_by_substring(self) -> None:
        # 'monitor' / 'shopify' are substrings of our token but are DIFFERENT agents (RFC 9309 sec 2.2.1).
        for foreign in ("monitor", "shopify", "aurelia", "shopifymonitor"):
            pol = RobotsPolicy.parse(f"User-agent: {foreign}\nDisallow: /\n")
            self.assertTrue(pol.is_allowed("/products.json"), foreign)
        for ours in ("AureliaShopifyMonitor", "aureliashopifymonitor/1.0", "AURELIASHOPIFYMONITOR"):
            pol = RobotsPolicy.parse(f"User-agent: {ours}\nDisallow: /products.json\n")
            self.assertFalse(pol.is_allowed("/products.json"), ours)
        # specific group beats '*' group
        pol = RobotsPolicy.parse("User-agent: *\nDisallow: /\n\nUser-agent: AureliaShopifyMonitor\nAllow: /\n")
        self.assertTrue(pol.is_allowed("/products.json"))

    def _client(self, headers: dict[str, str], sleeps: list[float]) -> ShopifyHttpClient:
        def transport(url, hdrs, timeout, pinned_targets=()):  # noqa: ANN001
            return 429, dict(headers), _reader(b""), lambda: None

        return ShopifyHttpClient(
            rate_limiter=PerHostRateLimiter(max_rps=10_000.0),
            transport=transport,
            sleeper=lambda s: sleeps.append(s),
        )

    def test_429_sleep_budget_keeps_tier3_halt_under_two_seconds(self) -> None:
        with patch.object(sec_mod, "DNS_RESOLVER", FAKE_DNS):
            cases = {
                "no_header": ({}, [0.5, 1.0]),
                "retry_after_1s": ({"retry-after": "1"}, [1.0]),  # 2nd 1.0s would exceed the 1.9s budget
                "retry_after_30s": ({"retry-after": "30"}, []),  # halts immediately instead of sleeping 30s
                "retry_after_small": ({"retry-after": "0.4"}, [0.4, 0.4]),
            }
            for name, (hdrs, expected) in cases.items():
                with self.subTest(case=name):
                    sleeps: list[float] = []
                    with self.assertRaises(RateLimitedError):
                        self._client(hdrs, sleeps).get_bytes(f"{STORE}/products.json")
                    self.assertEqual(sleeps, expected)
                    self.assertLessEqual(sum(sleeps), MAX_429_SLEEP_BUDGET_SECS)
                    self.assertLess(sum(sleeps), 2.0)


class Tier2IncompleteTests(unittest.TestCase):
    def test_unfetchable_sitemap_handles_mark_scan_incomplete(self) -> None:
        sitemap = (
            '<?xml version="1.0"?><urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
            + "".join(f"<url><loc>{STORE}/products/h{i}</loc></url>" for i in range(3))
            + "</urlset>"
        ).encode()

        def transport(url, headers, timeout, pinned_targets=()):  # noqa: ANN001
            if url.endswith("/robots.txt"):
                return 200, {}, _reader(b"User-agent: *\n"), lambda: None
            if "/products.json" in url:
                return 404, {}, _reader(b""), lambda: None
            if url.endswith("/sitemap_products_1.xml"):
                return 200, {}, _reader(sitemap), lambda: None
            if url.endswith("/products/h1.js"):
                return 500, {}, _reader(b"boom"), lambda: None
            if url.endswith("/products/h1"):
                return 500, {}, _reader(b"boom"), lambda: None
            if url.endswith(".js"):
                handle = url.rsplit("/", 1)[1][:-3]
                doc = {"id": int(handle[1:]) + 1, "handle": handle, "title": handle, "variants": [{"id": 9000 + int(handle[1:]), "price": 1000, "available": True}]}
                return 200, {}, _reader(json.dumps(doc).encode()), lambda: None
            return 404, {}, _reader(b""), lambda: None

        client = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=10_000.0), transport=transport, sleeper=lambda _s: None)
        with patch.object(sec_mod, "DNS_RESOLVER", FAKE_DNS):
            res = extract_store_products(client, STORE)
        self.assertEqual(res.status, "extracted")
        self.assertEqual(res.total_products_returned, 2)
        self.assertIs(res.truncated, True)
        self.assertEqual(res.incomplete_reason, "product_fetch_failed:1")


if __name__ == "__main__":
    unittest.main()
