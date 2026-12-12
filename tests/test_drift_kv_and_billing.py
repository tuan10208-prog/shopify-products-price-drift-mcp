#!/usr/bin/env python3
"""Offline tests for drift billing invariant (<= full + $0.005), 2-strike, 5000-shard KV, pending_next recovery, no_baseline & Tier-3 zero-charge."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from decimal import Decimal
import json
from pathlib import Path
import sys
import unittest
from unittest.mock import MagicMock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from apify import Configuration  # noqa: E402
from apify._charging import ChargingManagerImplementation  # noqa: E402
from src.drift_store import (  # noqa: E402
    SNAPSHOT_KV_STORE_NAME,
    SnapshotState,
    baseline_manifest_key,
    baseline_shard_key,
    canonical_store_domain,
    encode_snapshot_shards,
    load_baseline_snapshot,
    pending_manifest_key,
    safe_kv_prefix,
    write_baseline_snapshot,
    write_pending_next,
)
from src.main import run_apify_actor  # noqa: E402
from src.shopify_scraper import StoreExtractionResult  # noqa: E402


@dataclass(frozen=True)
class _FakeChargeResult:
    charged_count: int
    event_charge_limit_reached: bool = False


@dataclass
class _FakePricingInfo:
    pricing_model: str | None
    is_pay_per_event: bool
    per_event_prices: dict[str, Decimal]


class _FakeChargingManager:
    def __init__(self, pricing_info: _FakePricingInfo) -> None:
        self._pricing_info = pricing_info

    def get_pricing_info(self) -> _FakePricingInfo:
        return self._pricing_info


class _FakeKVS:
    def __init__(self, timeline: list[tuple[str, str]] | None = None) -> None:
        self.store: dict[str, object] = {}
        self.timeline = timeline

    async def get_value(self, key: str) -> object | None:
        return self.store.get(key)

    async def set_value(self, key: str, value: object, content_type: str | None = None) -> None:
        if value is None:
            self.store.pop(key, None)
            if self.timeline is not None:
                self.timeline.append(("kv_delete", key))
            return
        self.store[key] = value
        if self.timeline is not None:
            self.timeline.append(("kv_set", key))

    async def delete_value(self, key: str) -> None:
        self.store.pop(key, None)
        if self.timeline is not None:
            self.timeline.append(("kv_delete", key))


class _FakeActor:
    def __init__(
        self,
        actor_input: dict[str, object],
        *,
        pricing_info: _FakePricingInfo | None = None,
        shared_stores: dict[str, _FakeKVS] | None = None,
    ) -> None:
        self._input = actor_input
        self._pricing_info = pricing_info or _FakePricingInfo(
            "PAY_PER_EVENT",
            True,
            {
                "product_extracted": Decimal("0.0008"),
                "store_snapshot_compared": Decimal("0.005"),
                "product_drift_detected": Decimal("0.0008"),
            },
        )
        self.timeline: list[tuple[str, str]] = []
        self.stores = shared_stores if shared_stores is not None else {}
        self.charges: list[tuple[str, int]] = []
        self.pushed: list[dict[str, object]] = []
        self.log = MagicMock()

    async def __aenter__(self) -> _FakeActor:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        return None

    async def get_input(self) -> dict[str, object]:
        return self._input

    async def open_key_value_store(self, name: str = "default") -> _FakeKVS:
        if name not in self.stores:
            self.stores[name] = _FakeKVS(self.timeline)
        return self.stores[name]

    def get_charging_manager(self) -> _FakeChargingManager:
        return _FakeChargingManager(self._pricing_info)

    async def charge(self, event_name: str, count: int = 1) -> object:
        self.charges.append((event_name, count))
        self.timeline.append(("charge", event_name))
        return _FakeChargeResult(charged_count=count, event_charge_limit_reached=False)

    async def push_data(self, item: dict[str, object]) -> None:
        self.pushed.append(item)
        self.timeline.append(("push_data", str(item.get("record_type", ""))))


class _RealChargingActor(_FakeActor):
    def __init__(
        self,
        actor_input: dict[str, object],
        *,
        max_total_charge_usd: Decimal,
        shared_stores: dict[str, _FakeKVS] | None = None,
    ) -> None:
        super().__init__(actor_input, shared_stores=shared_stores)
        events = {
            "product_extracted": 0.0008,
            "store_snapshot_compared": 0.005,
            "product_drift_detected": 0.0008,
        }
        pricing = {
            "pricingModel": "PAY_PER_EVENT",
            "apifyMarginPercentage": 0.2,
            "createdAt": "2026-01-01T00:00:00Z",
            "startedAt": "2026-01-01T00:00:00Z",
            "pricingPerEvent": {
                "actorChargeEvents": {
                    name: {"eventTitle": name, "eventDescription": name, "eventPriceUsd": price}
                    for name, price in events.items()
                }
            },
        }
        config = Configuration(actor_pricing_info=pricing, max_total_charge_usd=max_total_charge_usd)
        config.charged_event_counts = {}
        self.manager = ChargingManagerImplementation(config, MagicMock())

    async def __aenter__(self) -> _RealChargingActor:
        await self.manager.__aenter__()
        return self

    def get_charging_manager(self) -> ChargingManagerImplementation:
        return self.manager

    async def charge(self, event_name: str, count: int = 1) -> object:
        self.charges.append((event_name, count))
        self.timeline.append(("charge", event_name))
        return await self.manager.charge(event_name, count=count)


def _make_store_result(
    domain: str,
    products: list[dict],
    *,
    status: str = "extracted",
    truncated: bool = False,
    tier3_reason: str | None = None,
) -> StoreExtractionResult:
    return StoreExtractionResult(
        input_raw=f"https://{domain}",
        store_url=f"https://{domain}",
        store_domain=domain,
        status=status,
        tier="tier3_halt" if status == "tier3_blocked" else "tier1_products_json",
        products=products,
        total_products_returned=len(products),
        truncated=truncated,
        tier3_reason=tier3_reason,
    )


def _sample_product(pid: str, variants: list[tuple[str, str, str, bool]]) -> dict:
    return {
        "record_type": "product",
        "store_domain": "shop.example.com",
        "product_id": pid,
        "handle": f"prod-{pid}",
        "title": f"Product {pid}",
        "product_url": f"https://shop.example.com/products/prod-{pid}",
        "variants": [
            {
                "variant_id": vid,
                "title": f"V{vid}",
                "price": price,
                "compare_at_price": cap,
                "available": avail,
            }
            for vid, price, cap, avail in variants
        ],
    }


class DriftProtocolAndBillingTests(unittest.TestCase):
    def test_no_baseline_and_tier3_charge_zero_result_events(self) -> None:
        stores: dict[str, _FakeKVS] = {}
        actor = _FakeActor({"storeUrl": "https://shop.example.com", "onlyChanges": True}, shared_stores=stores)
        diag = asyncio.run(run_apify_actor(actor=actor, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", [])))
        assert diag is not None
        self.assertEqual(actor.charges, [])
        self.assertEqual(actor.pushed, [])
        self.assertEqual(diag["stores"][0]["status"], "no_baseline")

        # Tier-3 in full mode also charges zero result events and writes RUN_DIAGNOSTICS.json
        actor_t3 = _FakeActor({"storeUrl": "https://waf.example.com", "onlyChanges": False}, shared_stores={})
        diag_t3 = asyncio.run(
            run_apify_actor(
                actor=actor_t3,
                extract_fn=lambda *a, **kw: _make_store_result("waf.example.com", [], status="tier3_blocked", tier3_reason="waf_or_forbidden_403"),
            )
        )
        assert diag_t3 is not None
        self.assertEqual(actor_t3.charges, [])
        self.assertEqual(diag_t3["totals"]["tier3_halts"], 1)
        self.assertIn("RUN_DIAGNOSTICS.json", actor_t3.stores["default"].store)

    def test_drift_billing_invariant_le_full_plus_0005_and_product_level_charges(self) -> None:
        # 5 products, each with 4 variants. Full run costs 5 * $0.0008 = $0.0040.
        prods_v1 = [
            _sample_product(str(p), [(f"{p}0{v}", "100.00", "", True) for v in range(4)])
            for p in range(1, 6)
        ]
        # Every variant in ALL 5 products changes price/availability => 5 product_drift_detected ($0.0040) + 1 compare ($0.005) = $0.0090 <= $0.0040 + $0.005
        prods_v2 = [
            _sample_product(str(p), [(f"{p}0{v}", "89.00", "100.00", False) for v in range(4)])
            for p in range(1, 6)
        ]

        shared_stores: dict[str, _FakeKVS] = {}
        full_actor = _RealChargingActor({"storeUrl": "https://shop.example.com", "onlyChanges": False}, max_total_charge_usd=Decimal("1.00"), shared_stores=shared_stores)
        asyncio.run(run_apify_actor(actor=full_actor, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", prods_v1)))
        full_usd = full_actor.manager.calculate_total_charged_amount()
        self.assertEqual(full_usd, Decimal("0.0040"))

        drift_actor = _RealChargingActor({"storeUrl": "https://shop.example.com", "onlyChanges": True}, max_total_charge_usd=Decimal("1.00"), shared_stores=shared_stores)
        asyncio.run(run_apify_actor(actor=drift_actor, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", prods_v2)))
        drift_usd = drift_actor.manager.calculate_total_charged_amount()
        self.assertEqual(drift_usd, Decimal("0.0090"))
        self.assertLessEqual(drift_usd, full_usd + Decimal("0.005"))
        # Product-level grouping: 5 drift items, each with 4 variant_changes
        self.assertEqual(len(drift_actor.pushed), 5)
        self.assertEqual(len(drift_actor.pushed[0]["variant_changes"]), 4)

        # 0-change comparison still charges store_snapshot_compared ($0.005) and pushes 0 drift records
        zero_actor = _RealChargingActor({"storeUrl": "https://shop.example.com", "onlyChanges": True}, max_total_charge_usd=Decimal("1.00"), shared_stores=shared_stores)
        asyncio.run(run_apify_actor(actor=zero_actor, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", prods_v2)))
        self.assertEqual(zero_actor.charges, [("store_snapshot_compared", 1)])
        self.assertEqual(zero_actor.pushed, [])

    def test_2_strike_removal_and_truncated_protection(self) -> None:
        shared_stores: dict[str, _FakeKVS] = {}
        p1 = _sample_product("1", [("101", "50.00", "", True), ("102", "60.00", "", True)])

        a1 = _FakeActor({"storeUrl": "https://shop.example.com", "onlyChanges": False}, shared_stores=shared_stores)
        asyncio.run(run_apify_actor(actor=a1, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", [p1])))

        # Scan 1 with variant 102 missing (truncated=True) => must NOT record strike or remove
        p1_only_101 = _sample_product("1", [("101", "50.00", "", True)])
        a_trunc = _FakeActor({"storeUrl": "https://shop.example.com", "onlyChanges": True}, shared_stores=shared_stores)
        asyncio.run(run_apify_actor(actor=a_trunc, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", [p1_only_101], truncated=True)))
        self.assertEqual(a_trunc.pushed, [])

        # Untruncated Scan 1 missing 102 => 1st strike (0 removals emitted)
        a_s1 = _FakeActor({"storeUrl": "https://shop.example.com", "onlyChanges": True}, shared_stores=shared_stores)
        asyncio.run(run_apify_actor(actor=a_s1, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", [p1_only_101], truncated=False)))
        self.assertEqual(a_s1.pushed, [])

        # Untruncated Scan 2 STILL missing 102 => 2nd strike => emits 'removed'
        a_s2 = _FakeActor({"storeUrl": "https://shop.example.com", "onlyChanges": True}, shared_stores=shared_stores)
        asyncio.run(run_apify_actor(actor=a_s2, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", [p1_only_101], truncated=False)))
        self.assertEqual(len(a_s2.pushed), 1)
        self.assertEqual(a_s2.pushed[0]["variant_changes"][0]["change_types"], ["removed"])
        self.assertEqual(a_s2.pushed[0]["variant_changes"][0]["variant_id"], "102")

    def test_commit_order_partial_promotion_and_pending_next_crash_recovery(self) -> None:
        shared_stores: dict[str, _FakeKVS] = {}
        prods_init = [_sample_product(str(p), [(f"{p}01", "20.00", "", True)]) for p in range(1, 5)]
        a_init = _FakeActor({"storeUrl": "https://shop.example.com", "onlyChanges": False}, shared_stores=shared_stores)
        asyncio.run(run_apify_actor(actor=a_init, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", prods_init)))

        # Drift of 4 products, budget ($0.005 + 2 * $0.0008 = $0.0066) allows ONLY 2 drift products!
        prods_changed = [_sample_product(str(p), [(f"{p}01", "25.00", "", True)]) for p in range(1, 5)]
        a_partial = _RealChargingActor({"storeUrl": "https://shop.example.com", "onlyChanges": True}, max_total_charge_usd=Decimal("0.0066"), shared_stores=shared_stores)
        shared_stores[SNAPSHOT_KV_STORE_NAME].timeline = a_partial.timeline
        asyncio.run(run_apify_actor(actor=a_partial, extract_fn=lambda *a, **kw: _make_store_result("shop.example.com", prods_changed)))

        # Verify commit order: pending_next written BEFORE charge BEFORE push BEFORE baseline promote
        tl = a_partial.timeline
        idx_pend = next(i for i, (k, v) in enumerate(tl) if k == "kv_set" and v.endswith("__pending_next"))
        idx_cmp = next(i for i, (k, v) in enumerate(tl) if k == "charge" and v == "store_snapshot_compared")
        idx_push = next(i for i, (k, _) in enumerate(tl) if k == "push_data")
        idx_base = next(i for i, (k, v) in enumerate(tl) if k == "kv_set" and v.endswith("__baseline"))
        self.assertLess(idx_pend, idx_cmp)
        self.assertLess(idx_cmp, idx_push)
        self.assertLess(idx_push, idx_base)

        # Only 2 products delivered & promoted; remaining 2 products stay at old $20.00 in baseline!
        self.assertEqual(len(a_partial.pushed), 2)
        prefix = safe_kv_prefix("default-shopify-drift", "shop.example.com")
        kvs = shared_stores[SNAPSHOT_KV_STORE_NAME]
        state, _ = asyncio.run(load_baseline_snapshot(kvs, prefix))
        assert state is not None
        self.assertEqual(state.variants["101"][0], "25.00")
        self.assertEqual(state.variants["201"][0], "25.00")
        self.assertEqual(state.variants["301"][0], "20.00")
        self.assertEqual(state.variants["401"][0], "20.00")

        # Simulate crash leaving pending_next with 301 & 401 updated to 30.00
        crash_candidate = state.copy()
        crash_candidate.variants["301"] = ("30.00", "", True)
        crash_candidate.variants["401"] = ("30.00", "", True)
        asyncio.run(write_pending_next(kvs, prefix, crash_candidate))
        self.assertIsNotNone(kvs.store.get(pending_manifest_key(prefix)))

        # Startup recovery: promotes pending_next -> baseline, returns recovered_uncertain=True, charges NOTHING!
        a_rec = _FakeActor({"storeUrl": "https://shop.example.com", "onlyChanges": True}, shared_stores=shared_stores)
        diag_rec = asyncio.run(
            run_apify_actor(
                actor=a_rec,
                extract_fn=lambda *a, **kw: (_ for _ in ()).throw(AssertionError("Must not scrape on pending_next recovery")),
            )
        )
        assert diag_rec is not None
        self.assertIs(diag_rec["recovered_uncertain"], True)
        self.assertEqual(a_rec.charges, [])
        self.assertIsNone(kvs.store.get(pending_manifest_key(prefix)))
        promoted_after, _ = asyncio.run(load_baseline_snapshot(kvs, prefix))
        assert promoted_after is not None
        self.assertEqual(promoted_after.variants["301"][0], "30.00")

    def test_sharding_at_5000_variants_per_record(self) -> None:
        variants = {str(100000 + i): ("19.99", "", i % 2 == 0) for i in range(12345)}
        vp = {str(100000 + i): str(1000 + (i // 10)) for i in range(12345)}
        state = SnapshotState(store_domain="big.example.com", variants=variants, variant_products=vp)

        manifest, shards = encode_snapshot_shards(state)
        self.assertEqual(manifest["shard_count"], 3)
        self.assertEqual(manifest["total_variants"], 12345)
        self.assertEqual(shards[0]["variant_count"], 5000)
        self.assertEqual(shards[1]["variant_count"], 5000)
        self.assertEqual(shards[2]["variant_count"], 2345)
        # Ensure strictly compact variant tuple (price, compare_at_price, available)
        self.assertEqual(shards[0]["variants"]["100000"], ["19.99", "", True])

        kvs = _FakeKVS()
        prefix = safe_kv_prefix("default-shopify-drift", canonical_store_domain("https://www.big.example.com"))
        asyncio.run(write_baseline_snapshot(kvs, prefix, state))
        self.assertIn(baseline_manifest_key(prefix), kvs.store)
        self.assertIn(baseline_shard_key(prefix, 2), kvs.store)
        loaded, cnt = asyncio.run(load_baseline_snapshot(kvs, prefix))
        self.assertEqual(cnt, 3)
        assert loaded is not None
        self.assertEqual(len(loaded.variants), 12345)
        self.assertEqual(loaded.variants["112344"], ("19.99", "", True))


if __name__ == "__main__":
    unittest.main()
