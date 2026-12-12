#!/usr/bin/env python3
"""Offline RSS load test for BATCH drift / full mode on large catalogs (psutil peak RSS -> LOAD_TEST_RSS.json).

Each scenario runs in a fresh subprocess so the measured RSS is clean. The Shopify storefront is a generated fixture
(no network): /products.json pages are synthesized on demand, the baseline lives in a KV that stores JSON *bytes*
(like the real named KV store, so no object aliasing with the in-process baseline).

Usage: python scripts/load_test_drift.py [--products 20000] [--variants 3]
"""

from __future__ import annotations

import argparse
import asyncio
import gc
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import threading
import time
from typing import Any
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

LOAD_TEST_OUTPUT = ROOT / "LOAD_TEST_RSS.json"
RSS_LIMIT_MB = 96.0
CONTAINER_LIMIT_MB = 256.0
MIB = 1024 * 1024


def _price(i: int, j: int) -> str:
    return f"{20 + (i % 180)}.{(j * 25) % 100:02d}"


def _vid(i: int, j: int) -> str:
    return str(5_000_000_000 + i * 10 + j)


def _page_bytes(page: int, n_products: int, variants_per: int, change_every: int) -> bytes:
    start = (page - 1) * 250
    products = []
    for i in range(start, min(start + 250, n_products)):
        bump = 1 if (change_every and i % change_every == 0) else 0
        variants = []
        for j in range(variants_per):
            price = _price(i, j)
            if bump:
                whole, cents = price.split(".")
                price = f"{int(whole) + 1}.{cents}"
            variants.append(
                {
                    "id": int(_vid(i, j)),
                    "title": f"Size {j}",
                    "sku": f"SKU-{i}-{j}",
                    "price": price,
                    "compare_at_price": None,
                    "available": (j % 3 != 0),
                    "inventory_quantity": 7,  # must never leak
                }
            )
        products.append(
            {
                "id": 7_000_000_000 + i,
                "handle": f"load-product-{i}",
                "title": f"Load Product {i}",
                "vendor": "LoadCo",
                "product_type": "Shoes",
                "tags": ["a", "b"],
                "body_html": "<p>" + ("lorem ipsum " * 40) + "</p>",
                "images": [{"src": f"https://cdn.shopify.com/s/files/{i}.jpg"}],
                "variants": variants,
            }
        )
    return json.dumps({"products": products}).encode("utf-8")


class _JsonBytesKVS:
    """KV that serializes on write and parses on read, like the remote named KV store."""

    def __init__(self) -> None:
        self.blobs: dict[str, bytes] = {}

    async def get_value(self, key: str) -> Any:
        raw = self.blobs.get(key)
        return None if raw is None else json.loads(raw)

    async def set_value(self, key: str, value: Any, content_type: str | None = None) -> None:
        if value is None:
            self.blobs.pop(key, None)
        else:
            self.blobs[key] = json.dumps(value).encode("utf-8")

    async def delete_value(self, key: str) -> None:
        self.blobs.pop(key, None)


class _CountingActor:
    def __init__(self, actor_input: dict[str, Any], snapshot_kvs: _JsonBytesKVS) -> None:
        self._input = actor_input
        self._kvs = snapshot_kvs
        self._default = _JsonBytesKVS()
        self.charges: dict[str, int] = {}
        self.pushed = 0

    async def get_input(self) -> dict[str, Any]:
        return self._input

    async def open_key_value_store(self, name: str = "default") -> _JsonBytesKVS:
        return self._kvs if name != "default" else self._default

    async def charge(self, event_name: str, count: int = 1) -> dict[str, Any]:
        self.charges[event_name] = self.charges.get(event_name, 0) + count
        return {"charged_count": count, "event_charge_limit_reached": False}

    async def push_data(self, item: Any) -> None:
        self.pushed += 1

    async def set_value(self, key: str, value: Any, content_type: str | None = None) -> None:
        return None

    def get_charging_manager(self) -> Any:
        from decimal import Decimal

        class _Info:
            is_pay_per_event = True
            per_event_prices = {
                "product_extracted": Decimal("0.0008"),
                "store_snapshot_compared": Decimal("0.005"),
                "product_drift_detected": Decimal("0.0008"),
            }
            max_total_charge_usd = None

        class _CM:
            def get_pricing_info(self) -> Any:
                return _Info()

        return _CM()


def _worker(scenario: str, n_products: int, variants_per: int) -> dict[str, Any]:
    import psutil

    from src import security as sec_mod
    from src.drift_store import (
        SnapshotState,
        safe_kv_prefix,
        write_baseline_snapshot,
    )
    from src.http_client import PerHostRateLimiter, ShopifyHttpClient
    from src.main import run_apify_actor

    change_every = {
        "drift_10pct_changed": 10,
        "drift_100pct_changed": 1,
        "drift_0pct_changed": 0,
        "full_seed_baseline": 0,
        "full_over_variant_cap": 0,
    }[scenario]

    kvs = _JsonBytesKVS()
    prefix = safe_kv_prefix("default-shopify-drift", "load.example.com")
    if scenario.startswith("drift"):
        variants: dict[str, tuple[str, str, bool]] = {}
        vp: dict[str, str] = {}
        for i in range(n_products):
            for j in range(variants_per):
                variants[_vid(i, j)] = (_price(i, j), "", j % 3 != 0)
                vp[_vid(i, j)] = str(7_000_000_000 + i)
        state = SnapshotState(store_domain="load.example.com", variants=variants, variant_products=vp)
        asyncio.run(write_baseline_snapshot(kvs, prefix, state))
        del state, variants, vp

    robots = b"User-agent: *\nDisallow: /admin\n"

    def transport(url: str, headers: dict[str, str], timeout: float, pinned_targets: Any = ()):
        def reader(data: bytes):
            pos = [0]

            def read_fn(n: int) -> bytes:
                out = data[pos[0] : pos[0] + n]
                pos[0] += len(out)
                return out

            return read_fn

        if url.endswith("/robots.txt"):
            return 200, {}, reader(robots), lambda: None
        if "/products.json" in url:
            page = int(url.split("page=")[1].split("&")[0])
            return 200, {}, reader(_page_bytes(page, n_products, variants_per, change_every)), lambda: None
        return 404, {}, reader(b""), lambda: None

    client = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=100_000.0), transport=transport)
    actor_input = {"storeUrl": "https://load.example.com", "onlyChanges": scenario.startswith("drift")}
    actor = _CountingActor(actor_input, kvs)

    gc.collect()
    proc = psutil.Process(os.getpid())
    rss_before = proc.memory_info().rss
    peak = [rss_before]
    stop = threading.Event()

    def sampler() -> None:
        while not stop.is_set():
            peak[0] = max(peak[0], proc.memory_info().rss)
            time.sleep(0.004)

    th = threading.Thread(target=sampler, daemon=True)
    th.start()
    t0 = time.monotonic()
    with patch.object(sec_mod, "DNS_RESOLVER", lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]):
        diag = asyncio.run(run_apify_actor(actor=actor, client=client))
    elapsed = round(time.monotonic() - t0, 2)
    stop.set()
    th.join(timeout=2)
    peak[0] = max(peak[0], proc.memory_info().rss)
    store = (diag or {}).get("stores", [{}])[0]
    return {
        "scenario": scenario,
        "catalog_products": n_products,
        "variants_per_product": variants_per,
        "catalog_variants": n_products * variants_per,
        "baseline_rss_mb_before_run": round(rss_before / MIB, 2),
        "peak_rss_mb": round(peak[0] / MIB, 2),
        "peak_within_96mb": peak[0] / MIB <= RSS_LIMIT_MB,
        "peak_within_256mb": peak[0] / MIB <= CONTAINER_LIMIT_MB,
        "elapsed_secs": elapsed,
        "store_status": store.get("status"),
        "truncated": store.get("truncated"),
        "products_extracted": store.get("products_extracted"),
        "drift_events_delivered": store.get("drift_products_delivered"),
        "products_delivered": store.get("products_delivered"),
        "baseline_action": store.get("baseline_action"),
        "charges": actor.charges,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--products", type=int, default=20000)
    ap.add_argument("--variants", type=int, default=3)
    ap.add_argument("--worker", default="")
    ap.add_argument("--no-write", action="store_true")
    args = ap.parse_args()

    if args.worker:
        print(json.dumps(_worker(args.worker, args.products, args.variants)))
        return 0

    results = []
    # (scenario, products, variants/product). The over-cap scenario uses 4 variants/product to exceed DRIFT_MAX_VARIANTS.
    plan = [
        ("drift_0pct_changed", args.products, args.variants),
        ("drift_10pct_changed", args.products, args.variants),
        ("drift_100pct_changed", args.products, args.variants),  # worst case: every variant repriced (e.g. store-wide sale)
        ("full_seed_baseline", args.products, args.variants),
        ("full_over_variant_cap", args.products + 5000, 4),
    ]
    for scenario, n_prod, n_var in plan:
        proc = subprocess.run(
            [sys.executable, str(Path(__file__).resolve()), "--worker", scenario, "--products", str(n_prod), "--variants", str(n_var)],
            capture_output=True,
            text=True,
            cwd=str(ROOT),
            timeout=1800,
            check=False,
        )
        if proc.returncode != 0:
            print(proc.stderr, file=sys.stderr)
            raise SystemExit(f"worker {scenario} failed")
        results.append(json.loads(proc.stdout.strip().splitlines()[-1]))
        print(json.dumps(results[-1]), flush=True)

    if not args.no_write:
        existing: dict[str, Any] = {}
        if LOAD_TEST_OUTPUT.is_file():
            existing = json.loads(LOAD_TEST_OUTPUT.read_text(encoding="utf-8"))
        existing["drift_batch_load_tests"] = results
        LOAD_TEST_OUTPUT.write_text(json.dumps(existing, indent=2) + "\n", encoding="utf-8")
    return 0 if all(r["peak_within_96mb"] for r in results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
