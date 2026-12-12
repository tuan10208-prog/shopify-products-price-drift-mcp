#!/usr/bin/env python3
"""Offline tests for Standby stateless KV guard, idempotency_key, /health billing_ready, 503 semaphore, and manifests."""

from __future__ import annotations

import asyncio
from decimal import Decimal
import json
from pathlib import Path
import sys
import threading
import time
from typing import Any
import unittest
from unittest.mock import MagicMock, patch
import urllib.error
import urllib.request

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from scripts.publish_apify_ppe import collect_actor_source_files, validate_publish_bundle  # noqa: E402
from src.main import _TenancyProbe, _run_actor_session, build_standby_http_server, run_local_cli  # noqa: E402
from src.mcp_server import SUPPORTED_PROTOCOL_VERSIONS, handle_mcp_request, process_line  # noqa: E402
from src.shopify_scraper import StoreExtractionResult  # noqa: E402
from src.standby_billing import BillingError, StandbyBilling  # noqa: E402
from tests.test_drift_kv_and_billing import _FakeChargeResult, _FakePricingInfo, _sample_product  # noqa: E402


class _StandbyActor:
    def __init__(
        self,
        *,
        is_ppe: bool = True,
        is_multi_tenant: bool = False,
        events: dict[str, Decimal] | None = None,
        charge_impl: Any = None,
    ) -> None:
        self.calls: list[tuple[str, int, str | None]] = []
        self.detailed_calls: list[tuple[str, int, str | None, str | None]] = []
        self._is_multi_tenant = is_multi_tenant
        self._pricing = _FakePricingInfo(
            "PAY_PER_EVENT" if is_ppe else "FREE",
            is_ppe,
            events if events is not None else {"product_extracted": Decimal("0.0008")},
        )
        self._charge_impl = charge_impl
        self.log = MagicMock()

    def get_charging_manager(self) -> Any:
        pricing = self._pricing
        is_mt = self._is_multi_tenant

        class _CM:
            is_multi_tenant = is_mt

            def get_pricing_info(self_inner) -> Any:  # noqa: N805
                return pricing

        return _CM()

    async def charge(
        self,
        event_name: str,
        *,
        count: int = 1,
        request_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> Any:
        self.calls.append((event_name, count, request_id))
        self.detailed_calls.append((event_name, count, request_id, idempotency_key))
        if self._charge_impl is not None:
            return self._charge_impl(event_name, count)
        return _FakeChargeResult(charged_count=count)


class _Harness:
    def __init__(self, actor: object, *, tenancy: str = "MULTI_TENANT") -> None:
        self.loop = asyncio.new_event_loop()
        self._lt = threading.Thread(target=self.loop.run_forever, daemon=True)
        self._lt.start()
        self.server = build_standby_http_server(
            actor,
            host="127.0.0.1",
            port=0,
            loop=self.loop,
            tenancy_probe=_TenancyProbe(lambda: tenancy),
        )
        self.port = self.server.server_address[1]
        self._st = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._st.start()

    def get_json(self, path: str = "/health") -> tuple[int, dict]:
        req = urllib.request.Request(f"http://127.0.0.1:{self.port}{path}", method="GET")
        with urllib.request.urlopen(req, timeout=10) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))

    def post_mcp(self, payload: dict, *, headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], dict | None]:
        req_headers = {"Content-Type": "application/json"}
        if headers:
            req_headers.update(headers)
        req = urllib.request.Request(
            f"http://127.0.0.1:{self.port}/mcp",
            data=json.dumps(payload).encode("utf-8"),
            headers=req_headers,
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, {k.lower(): v for k, v in resp.headers.items()}, (json.loads(raw) if raw else None)
        except urllib.error.HTTPError as exc:
            try:
                raw = exc.read().decode("utf-8")
                body = json.loads(raw) if raw else None
            finally:
                hdrs = {k.lower(): v for k, v in exc.headers.items()}
                exc.close()
            return exc.code, hdrs, body

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._st.join(timeout=5)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self._lt.join(timeout=5)


def _fake_extract(count: int = 3):
    calls: list[dict] = []

    def _fn(client: Any, store_url: str, **kwargs: Any) -> StoreExtractionResult:
        calls.append({"store_url": store_url, **kwargs})
        prods = [_sample_product(str(i), [(f"{i}01", "50.00", "", True)]) for i in range(1, count + 1)]
        return StoreExtractionResult(
            input_raw=store_url,
            store_url="https://www.allbirds.com",
            store_domain="www.allbirds.com",
            status="extracted",
            tier="tier1_products_json",
            products=prods,
            total_products_returned=len(prods),
        )

    _fn.calls = calls  # type: ignore[attr-defined]
    return _fn


class StandbyStatelessAndBillingTests(unittest.TestCase):
    def test_tools_list_has_only_get_shopify_products_and_enforces_max_250(self) -> None:
        listed = handle_mcp_request({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}})
        assert listed is not None
        tools = listed["result"]["tools"]
        self.assertEqual([t["name"] for t in tools], ["get_shopify_products"])
        props = tools[0]["inputSchema"]["properties"]
        self.assertEqual(props["maxProducts"]["default"], 100)
        self.assertEqual(props["maxProducts"]["maximum"], 250)
        for bad in ("onlyChanges", "monitorKey", "baselineOnly", "snapshotStoreName"):
            self.assertNotIn(bad, props)

        self.assertIn("2025-03-26", SUPPORTED_PROTOCOL_VERSIONS)
        resp = handle_mcp_request(
            {
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": "get_shopify_products",
                    "arguments": {"storeUrl": "https://www.allbirds.com", "maxProducts": 251},
                },
            }
        )
        assert resp is not None
        self.assertEqual(resp["error"]["code"], -32602)

    def test_standby_is_strictly_stateless_and_blocks_kv_and_stateful_args(self) -> None:
        class _KvForbiddenActor(_StandbyActor):
            async def get_input(self):
                raise AssertionError("get_input forbidden in Standby")

            async def open_key_value_store(self, *args, **kwargs):
                raise AssertionError("open_key_value_store forbidden in Standby")

            async def get_value(self, *args, **kwargs):
                raise AssertionError("get_value forbidden in Standby")

            async def set_value(self, *args, **kwargs):
                raise AssertionError("set_value forbidden in Standby")

        actor = _KvForbiddenActor(is_multi_tenant=True)
        h = _Harness(actor)
        self.addCleanup(h.close)

        fake = _fake_extract(3)
        with patch("src.mcp_server.extract_store_products", side_effect=fake):
            # Forbidden args rejected BEFORE any fetch or charge
            for bad_arg in (
                {"onlyChanges": True},
                {"monitorKey": "k1"},
                {"baselineOnly": True},
                {"snapshotStoreName": "s1"},
            ):
                code, _, rpc = h.post_mcp(
                    {
                        "jsonrpc": "2.0",
                        "id": 10,
                        "method": "tools/call",
                        "params": {
                            "name": "get_shopify_products",
                            "arguments": {"storeUrl": "https://www.allbirds.com", **bad_arg},
                        },
                    },
                    headers={"X-Actor-Request-ID": "req-kv"},
                )
                self.assertEqual(code, 200)
                assert rpc is not None
                self.assertEqual(rpc["error"]["code"], -32602)
            self.assertEqual(fake.calls, [])
            self.assertEqual(actor.calls, [])

            # Valid stateless call charges with request_id + idempotency_key
            code, _, rpc_ok = h.post_mcp(
                {
                    "jsonrpc": "2.0",
                    "id": 11,
                    "method": "tools/call",
                    "params": {
                        "name": "get_shopify_products",
                        "arguments": {"storeUrl": "https://www.allbirds.com"},
                    },
                },
                headers={"X-Actor-Request-ID": "req-123"},
            )
            self.assertEqual(code, 200)
            assert rpc_ok is not None
            self.assertFalse(rpc_ok["result"]["isError"])
            self.assertEqual(fake.calls[0]["max_products"], 100)  # default 100
            self.assertEqual(actor.detailed_calls, [("product_extracted", 3, "req-123", "req-123:product_extracted:1")])

        # Verify _run_actor_session routes STANDBY directly without KV or get_input
        with (
            patch.dict("os.environ", {"APIFY_META_ORIGIN": "STANDBY"}),
            patch("src.main._run_standby_session", return_value=None) as run_sb,
        ):
            asyncio.run(_run_actor_session(_KvForbiddenActor(is_multi_tenant=True)))
            run_sb.assert_called_once()

    def test_billing_ready_health_missing_request_id_and_apify_event_forbidden(self) -> None:
        actor = _StandbyActor(is_multi_tenant=True)
        h = _Harness(actor)
        self.addCleanup(h.close)

        # Wait briefly for tenancy probe cache
        for _ in range(50):
            _, body = h.get_json("/health")
            if body["tenancy"] == "MULTI_TENANT":
                break
            time.sleep(0.01)
        self.assertIs(body["billing_ready"], True)
        self.assertEqual(body["tenancy"], "MULTI_TENANT")

        # Missing X-Actor-Request-ID fails closed BEFORE fetching
        fake = _fake_extract(3)
        with patch("src.mcp_server.extract_store_products", side_effect=fake):
            _, _, rpc = h.post_mcp(
                {
                    "jsonrpc": "2.0",
                    "id": 20,
                    "method": "tools/call",
                    "params": {"name": "get_shopify_products", "arguments": {"storeUrl": "https://www.allbirds.com"}},
                }
            )
        assert rpc is not None
        self.assertTrue(rpc["result"]["isError"])
        self.assertEqual(json.loads(rpc["result"]["content"][0]["text"])["error"], "missing_request_id")
        self.assertEqual(fake.calls, [])

        # Missing PPE at home returns billing_misconfigured
        with patch.dict("os.environ", {"APIFY_IS_AT_HOME": "1", "APIFY_META_ORIGIN": "STANDBY"}):
            h_bad = _Harness(_StandbyActor(is_ppe=False, is_multi_tenant=True))
            self.addCleanup(h_bad.close)
            _, bad_health = h_bad.get_json("/health")
            self.assertIs(bad_health["billing_ready"], False)
            _, _, bad_rpc = h_bad.post_mcp(
                {
                    "jsonrpc": "2.0",
                    "id": 21,
                    "method": "tools/call",
                    "params": {"name": "get_shopify_products", "arguments": {"storeUrl": "https://www.allbirds.com"}},
                },
                headers={"X-Actor-Request-ID": "req-x"},
            )
            assert bad_rpc is not None
            self.assertEqual(json.loads(bad_rpc["result"]["content"][0]["text"])["error"], "billing_misconfigured")

        # StandbyBilling refuses synthetic apify-* event
        sb = StandbyBilling(
            actor,
            h.loop,
            required=True,
            configured_events={"product_extracted"},
            event_prices={"product_extracted": Decimal("0.0008")},
            max_total_charge_usd=None,
        )
        with self.assertRaises(BillingError) as ctx:
            sb.charge("apify-actor-start", 1, "req-1")
        self.assertEqual(ctx.exception.code, "forbidden_event")

    def test_semaphore_bounds_to_4_and_returns_503_retry_after(self) -> None:
        actor = _StandbyActor(is_multi_tenant=True)
        h = _Harness(actor)
        self.addCleanup(h.close)
        entered = threading.Event()
        release = threading.Event()
        lock = threading.Lock()
        cnt = [0]

        def slow_extract(client, url, **kwargs):
            with lock:
                cnt[0] += 1
                if cnt[0] == 4:
                    entered.set()
            release.wait(timeout=10.0)
            return _fake_extract(2)(client, url, **kwargs)

        with patch("src.mcp_server.extract_store_products", side_effect=slow_extract):
            threads = []
            for i in range(4):
                t = threading.Thread(
                    target=lambda idx=i: h.post_mcp(
                        {
                            "jsonrpc": "2.0",
                            "id": idx,
                            "method": "tools/call",
                            "params": {"name": "get_shopify_products", "arguments": {"storeUrl": "https://www.allbirds.com"}},
                        },
                        headers={"X-Actor-Request-ID": f"slot-{idx}"},
                    )
                )
                t.start()
                threads.append(t)

            self.assertTrue(entered.wait(timeout=5.0))
            c_503, hdrs, _ = h.post_mcp(
                {
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "tools/call",
                    "params": {"name": "get_shopify_products", "arguments": {"storeUrl": "https://www.allbirds.com"}},
                },
                headers={"X-Actor-Request-ID": "slot-99"},
            )
            self.assertEqual(c_503, 503)
            self.assertEqual(hdrs.get("retry-after"), "2")

            # Control plane remains O(1) while all 4 slots are busy
            hc, _ = h.get_json("/health")
            self.assertEqual(hc, 200)

            release.set()
            for t in threads:
                t.join(timeout=5.0)

    def test_partial_charge_exception_lock_free_and_stdio(self) -> None:
        # Partial charge truncates delivered products to charged_count
        actor_part = _StandbyActor(
            is_multi_tenant=True,
            charge_impl=lambda ev, cnt: _FakeChargeResult(charged_count=min(cnt, 2), event_charge_limit_reached=True),
        )
        h_part = _Harness(actor_part)
        self.addCleanup(h_part.close)
        with patch("src.mcp_server.extract_store_products", side_effect=_fake_extract(5)):
            c, _, rpc = h_part.post_mcp(
                {
                    "jsonrpc": "2.0",
                    "id": 30,
                    "method": "tools/call",
                    "params": {"name": "get_shopify_products", "arguments": {"storeUrl": "https://www.allbirds.com"}},
                },
                headers={"X-Actor-Request-ID": "req-part"},
            )
        self.assertEqual(c, 200)
        assert rpc is not None
        inner = json.loads(rpc["result"]["content"][0]["text"])
        self.assertEqual(len(inner["products"]), 2)
        self.assertTrue(inner["charge_limit_reached"])

        # Charge exception withholds ALL products
        def boom(ev, cnt):
            raise RuntimeError("billing down")

        actor_err = _StandbyActor(is_multi_tenant=True, charge_impl=boom)
        h_err = _Harness(actor_err)
        self.addCleanup(h_err.close)
        with patch("src.mcp_server.extract_store_products", side_effect=_fake_extract(3)):
            _, _, rpc_err = h_err.post_mcp(
                {
                    "jsonrpc": "2.0",
                    "id": 31,
                    "method": "tools/call",
                    "params": {"name": "get_shopify_products", "arguments": {"storeUrl": "https://www.allbirds.com"}},
                },
                headers={"X-Actor-Request-ID": "req-err"},
            )
        assert rpc_err is not None
        self.assertTrue(rpc_err["result"]["isError"])
        err_inner = json.loads(rpc_err["result"]["content"][0]["text"])
        self.assertEqual(err_inner["products"], [])
        self.assertEqual(err_inner["error"], "billing_failed")

        # Lock is NOT held across Actor.charge
        actor_mt = _StandbyActor(is_multi_tenant=True)
        sb = StandbyBilling(
            actor_mt,
            h_part.loop,
            required=True,
            configured_events={"product_extracted"},
            event_prices={"product_extracted": Decimal("0.0008")},
            max_total_charge_usd=None,
        )
        lock_free: list[bool] = []
        both_in = asyncio.Event()
        seen_ids: list[str] = []

        async def overlap(ev, *, count=1, request_id=None, idempotency_key=None):
            acq = sb._lock.acquire(blocking=False)
            if acq:
                sb._lock.release()
            lock_free.append(acq)
            seen_ids.append(str(request_id))
            if len(seen_ids) >= 2:
                both_in.set()
            await asyncio.wait_for(both_in.wait(), timeout=3.0)
            return _FakeChargeResult(charged_count=count)

        actor_mt.charge = overlap  # type: ignore[method-assign]
        t1 = threading.Thread(target=lambda: sb.charge("product_extracted", 2, "c1"))
        t2 = threading.Thread(target=lambda: sb.charge("product_extracted", 2, "c2"))
        t1.start()
        t2.start()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)
        self.assertEqual(lock_free, [True, True])

        # Stdio process_line handles notifications & parse errors cleanly
        self.assertIsNone(process_line(json.dumps({"jsonrpc": "2.0", "method": "notifications/initialized"})))
        parse_err = json.loads(process_line("{bad json") or "{}")
        self.assertEqual(parse_err["error"]["code"], -32700)


class ManifestAndBundleTests(unittest.TestCase):
    def test_validate_publish_bundle_and_source_files_passes(self) -> None:
        errs = validate_publish_bundle(ROOT)
        self.assertEqual(errs, [], f"Bundle validation errors: {errs}")
        files = {f["name"] for f in collect_actor_source_files(ROOT)}
        self.assertIn(".actor/standby_policy.json", files)
        self.assertIn(".actor/output_schema.json", files)
        self.assertIn("data/merchant_optout_domains.txt", files)


if __name__ == "__main__":
    unittest.main()
