#!/usr/bin/env python3
"""Local 4-way concurrent Standby MCP load test (offline Shopify fixture, psutil RSS measurement -> LOAD_TEST_RSS.json)."""

from __future__ import annotations

import asyncio
from decimal import Decimal
import gc
import json
import os
from pathlib import Path
import sys
import threading
import time
from typing import Any
from unittest.mock import patch
import urllib.request

import psutil

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src import security as sec_mod  # noqa: E402
from src.http_client import PerHostRateLimiter, ShopifyHttpClient  # noqa: E402
from src.main import _TenancyProbe, build_standby_http_server  # noqa: E402

LOAD_TEST_OUTPUT = ROOT / "LOAD_TEST_RSS.json"


def _make_reader(data: bytes):
    pos = [0]

    def read_fn(n: int) -> bytes:
        out = data[pos[0] : pos[0] + n]
        pos[0] += len(out)
        return out

    return read_fn


def _build_fixture_client(*, catalog_products: int = 250) -> ShopifyHttpClient:
    """Offline mocked Shopify /products.json fixture (250 products x 6 variants + body_html dropped)."""
    products = []
    for idx in range(catalog_products):
        pid = 8000000 + idx
        variants = []
        for v_i in range(6):
            vid = pid * 100 + (6 - v_i)  # intentionally unsorted to exercise variant.id sort
            variants.append(
                {
                    "id": vid,
                    "title": f"Size {7 + v_i}",
                    "sku": f"AB-{idx}-{v_i}",
                    "price": "110.00",
                    "compare_at_price": "135.00" if v_i % 2 == 0 else None,
                    "available": (v_i % 3 != 0),
                    "inventory_quantity": 42,  # must never leak into output
                    "option1": f"Size {7 + v_i}",
                }
            )
        products.append(
            {
                "id": pid,
                "handle": f"wool-runner-model-{idx}",
                "title": f"Wool Runner Model {idx}",
                "vendor": "Allbirds",
                "product_type": "Shoes",
                "tags": ["running", "sustainable"],
                "created_at": "2026-10-01T00:00:00Z",
                "updated_at": "2026-12-10T00:00:00Z",
                "published_at": "2026-10-01T00:00:00Z",
                "body_html": "<p>" + ("Super soft merino wool runner description. " * 25) + "</p>",
                "images": [{"src": f"https://cdn.shopify.com/s/files/1/img_{idx}.jpg"}],
                "variants": variants,
            }
        )

    robots_bytes = b"User-agent: *\nDisallow: /admin\nAllow: /products.json\n"
    products_bytes = json.dumps({"products": products}).encode("utf-8")

    def transport(req_url: str, headers: dict[str, str], timeout: float):
        if req_url.endswith("/robots.txt"):
            return 200, {"content-type": "text/plain"}, _make_reader(robots_bytes), lambda: None
        if "/products.json" in req_url and "page=1" in req_url:
            return 200, {"content-type": "application/json"}, _make_reader(products_bytes), lambda: None
        return 404, {}, _make_reader(b""), lambda: None

    return ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=10_000.0), transport=transport)


class _LoadActor:
    def get_charging_manager(self) -> Any:
        class _Info:
            is_pay_per_event = True
            per_event_prices = {
                "product_extracted": Decimal("0.0008"),
                "store_snapshot_compared": Decimal("0.005"),
                "product_drift_detected": Decimal("0.0008"),
            }
            max_total_charge_usd = None

        class _CM:
            is_multi_tenant = True

            def get_pricing_info(self) -> Any:
                return _Info()

        return _CM()

    async def charge(
        self,
        event_name: str,
        *,
        count: int = 1,
        request_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> dict[str, Any]:
        return {"charged_count": count, "event_charge_limit_reached": False}


def run_load_test(*, concurrency: int = 4, max_products: int = 100, catalog_products: int = 250) -> dict[str, Any]:
    proc = psutil.Process(os.getpid())
    gc.collect()
    baseline_rss = proc.memory_info().rss

    loop = asyncio.new_event_loop()
    loop_thread = threading.Thread(target=loop.run_forever, daemon=True)
    loop_thread.start()

    client = _build_fixture_client(catalog_products=catalog_products)
    fake_dns = lambda host, port, family, socktype: [(2, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731

    with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
        server = build_standby_http_server(
            _LoadActor(),
            host="127.0.0.1",
            port=0,
            client=client,
            loop=loop,
            tenancy_probe=_TenancyProbe(lambda: "MULTI_TENANT_load"),
        )
        port = server.server_address[1]
        srv_thread = threading.Thread(target=server.serve_forever, daemon=True)
        srv_thread.start()

        peak_rss = [baseline_rss]
        stop_sampling = threading.Event()

        def sampler() -> None:
            while not stop_sampling.is_set():
                rss = proc.memory_info().rss
                if rss > peak_rss[0]:
                    peak_rss[0] = rss
                time.sleep(0.005)

        sampler_thread = threading.Thread(target=sampler, daemon=True)
        sampler_thread.start()

        results: list[dict[str, Any]] = []
        errors: list[str] = []
        res_lock = threading.Lock()
        start_barrier = threading.Barrier(concurrency, timeout=10.0)

        def worker(idx: int) -> None:
            payload = {
                "jsonrpc": "2.0",
                "id": idx + 1,
                "method": "tools/call",
                "params": {
                    "name": "get_shopify_products",
                    "arguments": {
                        "storeUrl": "https://www.allbirds.com",
                        "maxProducts": max_products,
                    },
                },
            }
            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/mcp",
                data=json.dumps(payload).encode("utf-8"),
                headers={"Content-Type": "application/json", "X-Actor-Request-ID": f"load-req-{idx}"},
                method="POST",
            )
            start_barrier.wait()
            try:
                with urllib.request.urlopen(req, timeout=30) as resp:
                    doc = json.loads(resp.read().decode("utf-8"))
                res_obj = doc["result"]
                inner = json.loads(res_obj["content"][0]["text"])
                cnt = len(inner.get("products") or [])
                with res_lock:
                    results.append(
                        {
                            "worker": idx,
                            "http_status": resp.status,
                            "is_error": bool(res_obj.get("isError")),
                            "products_count": cnt,
                        }
                    )
            except Exception as exc:  # noqa: BLE001
                with res_lock:
                    errors.append(f"worker-{idx}: {type(exc).__name__}: {exc}")

        t0 = time.monotonic()
        threads = [threading.Thread(target=worker, args=(i,)) for i in range(concurrency)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=60)
        elapsed_secs = round(time.monotonic() - t0, 3)

        stop_sampling.set()
        sampler_thread.join(timeout=2)
        server.shutdown()
        server.server_close()
        srv_thread.join(timeout=5)
        loop.call_soon_threadsafe(loop.stop)
        loop_thread.join(timeout=5)

    gc.collect()
    post_gc_rss = proc.memory_info().rss

    mib = 1024 * 1024
    baseline_mb = round(baseline_rss / mib, 2)
    peak_mb = round(peak_rss[0] / mib, 2)
    post_gc_mb = round(post_gc_rss / mib, 2)
    rss_limit_mb = 96.0
    container_limit_mb = 256.0

    report = {
        "concurrent_calls": concurrency,
        "catalog_products_fixture": catalog_products,
        "max_products_per_call": max_products,
        "min_products_per_call": min((r["products_count"] for r in results), default=0),
        "total_products_delivered": sum(r["products_count"] for r in results),
        "all_succeeded": (len(errors) == 0 and len(results) == concurrency and all(not r["is_error"] for r in results)),
        "errors": errors,
        "elapsed_secs": elapsed_secs,
        "baseline_rss_bytes": baseline_rss,
        "baseline_rss_mb": baseline_mb,
        "peak_rss_bytes": peak_rss[0],
        "peak_rss_mb": peak_mb,
        "post_gc_rss_mb": post_gc_mb,
        "rss_limit_mb": rss_limit_mb,
        "container_memory_mbytes": container_limit_mb,
        "peak_within_96mb": peak_mb <= rss_limit_mb,
        "peak_within_256mb": peak_mb <= container_limit_mb,
        "workers": sorted(results, key=lambda x: x["worker"]),
    }

    existing: dict[str, Any] = {}
    if LOAD_TEST_OUTPUT.is_file():
        try:
            existing = json.loads(LOAD_TEST_OUTPUT.read_text(encoding="utf-8"))
        except ValueError:
            existing = {}
    existing.update(report)  # keep sibling sections such as drift_batch_load_tests
    LOAD_TEST_OUTPUT.write_text(json.dumps(existing, indent=2) + "\n", encoding="utf-8")
    return report


if __name__ == "__main__":
    out = run_load_test()
    print(json.dumps(out, indent=2))
    raise SystemExit(0 if out["all_succeeded"] and out["min_products_per_call"] >= 100 and out["peak_within_256mb"] else 1)
