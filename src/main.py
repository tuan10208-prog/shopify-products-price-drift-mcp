#!/usr/bin/env python3
"""Apify Pay-Per-Event Actor, Standby HTTP MCP server, and local 0-credit CLI entrypoint."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable, Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import gc
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import inspect
import json
import os
from pathlib import Path
import re
import signal
import sys
import threading
import time
from typing import Any
import urllib.parse
import urllib.request

from .drift_store import (
    DRIFT_MAX_VARIANTS,
    SNAPSHOT_KV_STORE_NAME,
    CorruptSnapshotError,
    DriftAccumulator,
    SnapshotState,
    VariantSnapshot,
    baseline_shard_count,
    canonical_store_domain,
    clear_pending_next,
    load_baseline_snapshot,
    read_baseline_manifest,
    recover_pending_next_if_present,
    safe_kv_prefix,
    snapshot_from_products,
    write_baseline_snapshot,
    write_pending_next,
)
from .http_client import ShopifyHttpClient, _SSL_CTX
from .mcp_server import _text_result as _mcp_text_result
from .mcp_server import handle_mcp_request
from .security import normalize_store_url
from .shopify_scraper import (
    StoreExtractionResult,
    extract_store_products,
)
from .standby_billing import StandbyBilling

MAX_HTTP_BODY_BYTES = 1 * 1024 * 1024
DEFAULT_MONITOR_KEY = "default-shopify-drift"


def _supports_kwarg(fn: Callable[..., Any], kwarg_name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    for name, param in sig.parameters.items():
        if name == kwarg_name or param.kind == inspect.Parameter.VAR_KEYWORD:
            return True
    return False


def _extract_standby_pricing_state(
    actor: Any,
) -> tuple[bool | None, set[str], dict[str, Decimal], set[str], Decimal | None, bool | None]:
    """Inspect active pricing, tier-priced events, max_total_charge_usd, and multi-tenant flag via ChargingManager."""
    env_max: Decimal | None = None
    raw_env_max = (os.environ.get("ACTOR_MAX_TOTAL_CHARGE_USD") or "").strip()
    if raw_env_max:
        try:
            env_max = Decimal(raw_env_max)
        except InvalidOperation:
            env_max = None

    get_cm = getattr(actor, "get_charging_manager", None)
    if not callable(get_cm):
        return None, set(), {}, set(), env_max, None
    try:
        cm = get_cm()
    except Exception:
        return None, set(), {}, set(), env_max, None

    raw_mt = getattr(cm, "is_multi_tenant", None)
    cm_is_multi_tenant = raw_mt if isinstance(raw_mt, bool) else None

    tier_priced_events: set[str] = set()
    raw_tier = getattr(cm, "_tier_priced_events", None) or set()
    if not isinstance(raw_tier, (str, bytes)):
        try:
            for ev in raw_tier:
                if isinstance(ev, str) and ev.strip():
                    tier_priced_events.add(ev.strip())
        except TypeError:
            pass

    try:
        get_info = getattr(cm, "get_pricing_info", None)
        if not callable(get_info):
            return None, set(tier_priced_events), {}, tier_priced_events, env_max, cm_is_multi_tenant
        pricing_info = get_info()
    except Exception:
        return None, set(tier_priced_events), {}, tier_priced_events, env_max, cm_is_multi_tenant

    if pricing_info is None:
        return None, set(tier_priced_events), {}, tier_priced_events, env_max, cm_is_multi_tenant

    if isinstance(pricing_info, Mapping):
        raw_is_ppe = pricing_info.get("is_pay_per_event")
        if raw_is_ppe is None and "pricingModel" in pricing_info:
            raw_is_ppe = pricing_info.get("pricingModel") == "PAY_PER_EVENT"
        elif raw_is_ppe is None and "pricing_model" in pricing_info:
            raw_is_ppe = pricing_info.get("pricing_model") == "PAY_PER_EVENT"
        is_ppe = raw_is_ppe if isinstance(raw_is_ppe, bool) else None

        events_map = pricing_info.get("per_event_prices")
        if not isinstance(events_map, Mapping):
            ppe_block = pricing_info.get("pricingPerEvent") or pricing_info.get("pricing_per_event")
            if isinstance(ppe_block, Mapping):
                events_map = ppe_block.get("actorChargeEvents") or ppe_block.get("actor_charge_events")
        raw_max = pricing_info.get("max_total_charge_usd")
    else:
        raw_is_ppe = getattr(pricing_info, "is_pay_per_event", None)
        if not isinstance(raw_is_ppe, bool):
            pm = getattr(pricing_info, "pricing_model", None)
            raw_is_ppe = (pm == "PAY_PER_EVENT") if isinstance(pm, str) else None
        is_ppe = raw_is_ppe if isinstance(raw_is_ppe, bool) else None

        events_map = getattr(pricing_info, "per_event_prices", None)
        if not isinstance(events_map, Mapping):
            ppe_block = getattr(pricing_info, "pricing_per_event", None)
            events_map = getattr(ppe_block, "actor_charge_events", None) if ppe_block is not None else None
        raw_max = getattr(pricing_info, "max_total_charge_usd", None)

    max_usd = env_max
    if isinstance(raw_max, Decimal) and raw_max.is_finite():
        max_usd = raw_max if max_usd is None else min(max_usd, raw_max)
    elif isinstance(raw_max, (int, float)) and not isinstance(raw_max, bool):
        d_raw = Decimal(str(raw_max))
        if d_raw.is_finite():
            max_usd = d_raw if max_usd is None else min(max_usd, d_raw)

    configured_events: set[str] = set(tier_priced_events)
    event_prices: dict[str, Decimal] = {}
    if isinstance(events_map, Mapping):
        for name, val in events_map.items():
            if isinstance(name, str) and val is not None:
                configured_events.add(name)
                if isinstance(val, Decimal) and val.is_finite():
                    event_prices[name] = val
                elif isinstance(val, (int, float)) and not isinstance(val, bool):
                    d_val = Decimal(str(val))
                    if d_val.is_finite():
                        event_prices[name] = d_val
                elif isinstance(val, Mapping):
                    if val.get("eventPriceUsd") is not None:
                        raw_ev_price = val["eventPriceUsd"]
                        if not isinstance(raw_ev_price, bool):
                            try:
                                d_val = Decimal(str(raw_ev_price))
                                if d_val.is_finite():
                                    event_prices[name] = d_val
                            except InvalidOperation:
                                pass
                    elif val.get("eventTieredPricingUsd") is not None or val.get("event_tiered_pricing_usd") is not None:
                        tier_priced_events.add(name)

    return is_ppe, configured_events, event_prices, tier_priced_events, max_usd, cm_is_multi_tenant


def _extract_pricing_state(actor: Any) -> tuple[bool | None, set[str], dict[str, Decimal], Decimal | None]:
    """Inspect active pricing & max_total_charge_usd via Actor.get_charging_manager().get_pricing_info()."""
    is_ppe, configured_events, event_prices, _tier_priced, max_usd, _is_mt = _extract_standby_pricing_state(actor)
    return is_ppe, configured_events, event_prices, max_usd


def _parse_charge_result(charge_res: Any) -> tuple[int, bool]:
    if charge_res is None:
        return 1, False
    if isinstance(charge_res, Mapping):
        raw_count = charge_res.get("charged_count", 0)
        raw_limit = charge_res.get("event_charge_limit_reached", False)
    else:
        raw_count = getattr(charge_res, "charged_count", 0)
        raw_limit = getattr(charge_res, "event_charge_limit_reached", False)
    try:
        charged_count = int(raw_count)
    except (TypeError, ValueError):
        charged_count = 0
    return charged_count, bool(raw_limit)


async def _write_default_kv(
    actor_obj: Any,
    default_kvs: Any,
    key: str,
    value: str,
    content_type: str,
) -> None:
    set_fn = getattr(actor_obj, "set_value", None)
    if callable(set_fn):
        if _supports_kwarg(set_fn, "content_type"):
            await set_fn(key, value, content_type=content_type)
        else:
            await set_fn(key, value)
        return
    if default_kvs is not None:
        kvs_set = getattr(default_kvs, "set_value", None)
        if callable(kvs_set):
            if _supports_kwarg(kvs_set, "content_type"):
                await kvs_set(key, value, content_type=content_type)
            else:
                await kvs_set(key, value)


def _actor_deadline_monotonic(safety_secs: float = 45.0) -> float | None:
    raw = os.environ.get("ACTOR_TIMEOUT_AT")
    if not raw:
        return None
    try:
        timeout_at = datetime.fromisoformat(raw.strip().replace("Z", "+00:00"))
        if timeout_at.tzinfo is None:
            timeout_at = timeout_at.replace(tzinfo=timezone.utc)
    except ValueError:
        return None
    remaining = (timeout_at - datetime.now(timezone.utc)).total_seconds() - safety_secs
    return time.monotonic() + max(0.0, remaining)


def _is_at_home() -> bool:
    return (os.environ.get("APIFY_IS_AT_HOME") or "").strip().lower() in ("1", "true", "yes")


def _is_standby_handler_context(actor_obj: Any) -> bool:
    env_origin = (os.environ.get("APIFY_META_ORIGIN") or "").strip().upper()
    if env_origin:
        return env_origin == "STANDBY"
    cfg = getattr(actor_obj, "configuration", None)
    meta_origin = str(getattr(cfg, "meta_origin", "") or "").strip().upper()
    return meta_origin in ("STANDBY", "")


def _is_standby_mode(actor_obj: Any) -> bool:
    env_origin = (os.environ.get("APIFY_META_ORIGIN") or "").strip().upper()
    if env_origin == "STANDBY":
        return True
    cfg = getattr(actor_obj, "configuration", None)
    meta_origin = str(getattr(cfg, "meta_origin", "") or "").strip().upper()
    return meta_origin == "STANDBY"


def _standby_port(actor_obj: Any) -> int:
    raw_port = (os.environ.get("ACTOR_WEB_SERVER_PORT") or "").strip()
    if raw_port.isdigit():
        return int(raw_port)
    cfg = getattr(actor_obj, "configuration", None)
    cfg_port = getattr(cfg, "web_server_port", None)
    if isinstance(cfg_port, int) and cfg_port > 0:
        return cfg_port
    return 4321


def _normalize_tenancy(deployment: Any) -> str:
    txt = str(deployment or "").strip().upper()
    for label in ("MULTI_TENANT", "SINGLE_TENANT"):
        if txt.startswith(label):
            return label
    return "UNKNOWN"


def _fetch_run_tenancy() -> str:
    run_id = (os.environ.get("ACTOR_RUN_ID") or "").strip()
    token = (os.environ.get("APIFY_TOKEN") or "").strip()
    if not run_id or not token:
        return "UNKNOWN"
    base = (os.environ.get("APIFY_API_PUBLIC_BASE_URL") or "https://api.apify.com").strip().rstrip("/")
    req = urllib.request.Request(
        f"{base}/v2/actor-runs/{urllib.parse.quote(run_id, safe='')}",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=10.0, context=_SSL_CTX) as resp:  # noqa: S310
            doc = json.loads(resp.read().decode("utf-8", errors="replace"))
        standby = ((doc or {}).get("data") or {}).get("standby")
        return _normalize_tenancy(standby.get("deployment") if isinstance(standby, Mapping) else "")
    except Exception:  # noqa: BLE001
        return "UNKNOWN"


class _TenancyProbe:
    """Resolve run tenancy OFF the request path so /health stays O(1)."""

    def __init__(
        self,
        fetcher: Callable[[], str] | None = None,
        *,
        retry_secs: float = 20.0,
        initial_value: str = "UNKNOWN",
    ) -> None:
        self._fetcher = fetcher or _fetch_run_tenancy
        self._retry_secs = retry_secs
        norm_init = _normalize_tenancy(initial_value)
        self._value = norm_init if norm_init != "UNKNOWN" else "UNKNOWN"
        self._last_attempt = float("-inf")
        self._inflight = False
        self._lock = threading.Lock()

    def _refresh(self) -> None:
        try:
            value = _normalize_tenancy(self._fetcher())
        except Exception:  # noqa: BLE001
            value = "UNKNOWN"
        with self._lock:
            if value != "UNKNOWN":
                self._value = value
            self._inflight = False

    def get(self) -> str:
        with self._lock:
            if self._value != "UNKNOWN":
                return self._value
            now = time.monotonic()
            if self._inflight or now - self._last_attempt < self._retry_secs:
                return self._value
            self._inflight = True
            self._last_attempt = now
        threading.Thread(target=self._refresh, name="tenancy-probe", daemon=True).start()
        return "UNKNOWN"


def build_standby_http_server(
    actor_obj: Any,
    *,
    host: str = "0.0.0.0",
    port: int = 4321,
    client: ShopifyHttpClient | None = None,
    loop: asyncio.AbstractEventLoop | None = None,
    tenancy_probe: _TenancyProbe | None = None,
) -> ThreadingHTTPServer:
    """Create a stdlib ThreadingHTTPServer serving Apify readiness probes and stateless /mcp Streamable HTTP."""
    shared_client = client or ShopifyHttpClient()
    (
        is_ppe,
        configured_events,
        event_prices,
        tier_priced_events,
        max_total_charge_usd,
        cm_is_multi_tenant,
    ) = _extract_standby_pricing_state(actor_obj)
    billing = StandbyBilling(
        actor_obj,
        loop,
        required=hasattr(actor_obj, "charge") and is_ppe is True,
        configured_events=configured_events,
        event_prices=event_prices,
        tier_priced_events=tier_priced_events,
        max_total_charge_usd=max_total_charge_usd,
    )
    billable_tool = "get_shopify_products"
    if tenancy_probe is not None:
        probe = tenancy_probe
    elif cm_is_multi_tenant is True:
        probe = _TenancyProbe(initial_value="MULTI_TENANT")
    else:
        probe = _TenancyProbe()
    tools_semaphore = threading.BoundedSemaphore(4)

    class _StandbyMCPHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

        def _send_bytes(
            self,
            status: int,
            content_type: str,
            data: bytes,
            *,
            extra_headers: Mapping[str, str] | None = None,
        ) -> None:
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(data)))
            self.send_header("Cache-Control", "no-store")
            if extra_headers:
                for hk, hv in extra_headers.items():
                    self.send_header(hk, hv)
            self.end_headers()
            if data:
                self.wfile.write(data)

        def do_GET(self) -> None:  # noqa: N802
            path = urllib.parse.urlparse(self.path).path
            if "x-apify-container-server-readiness-probe" in {k.lower(): v for k, v in self.headers.items()}:
                self._send_bytes(200, "text/plain; charset=utf-8", b"ok")
                return
            if path in ("/", "/health", "/healthz"):
                health = {
                    "status": "ok",
                    "mcp_path": "/mcp",
                    "billing_ready": bool(billing.is_ready()),
                    "billing_required": bool(billing.required),
                    "required": bool(billing.required),
                    "tenancy": probe.get(),
                }
                self._send_bytes(200, "application/json; charset=utf-8", json.dumps(health).encode("utf-8"))
                return
            if path == "/mcp":
                self._send_bytes(405, "application/json; charset=utf-8", b'{"error":"Method Not Allowed: POST /mcp"}')
                return
            self._send_bytes(404, "application/json; charset=utf-8", b'{"error":"Not Found"}')

        def do_DELETE(self) -> None:  # noqa: N802
            self._send_bytes(204, "text/plain; charset=utf-8", b"")

        def do_POST(self) -> None:  # noqa: N802
            path = urllib.parse.urlparse(self.path).path
            if path not in ("/mcp", "/"):
                self._send_bytes(404, "application/json; charset=utf-8", b'{"error":"Not Found"}')
                return

            try:
                content_len = int(self.headers.get("Content-Length") or "0")
            except ValueError:
                self._send_bytes(400, "application/json; charset=utf-8", b'{"error":"Invalid Content-Length"}')
                return
            if content_len < 0 or content_len > MAX_HTTP_BODY_BYTES:
                self._send_bytes(413, "application/json; charset=utf-8", b'{"error":"Payload Too Large"}')
                return

            raw = self.rfile.read(content_len) if content_len > 0 else b""
            try:
                req_obj = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                err = json.dumps({"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": "Parse error"}})
                self._send_bytes(200, "application/json; charset=utf-8", err.encode("utf-8"))
                return

            if isinstance(req_obj, list):
                err = json.dumps(
                    {"jsonrpc": "2.0", "id": None, "error": {"code": -32600, "message": "Invalid Request: batches unsupported"}}
                )
                self._send_bytes(200, "application/json; charset=utf-8", err.encode("utf-8"))
                return

            is_tools_call = isinstance(req_obj, dict) and req_obj.get("method") == "tools/call"
            if not is_tools_call:
                resp_obj = handle_mcp_request(req_obj, client=shared_client, billing=None)
                if resp_obj is None:
                    self._send_bytes(202, "application/json; charset=utf-8", b"")
                    return
                self._send_bytes(200, "application/json; charset=utf-8", json.dumps(resp_obj, ensure_ascii=False).encode("utf-8"))
                return

            if not tools_semaphore.acquire(blocking=False):
                busy_body = json.dumps(
                    {
                        "jsonrpc": "2.0",
                        "id": req_obj.get("id"),
                        "error": {"code": -32000, "message": "Server busy: concurrency limit (4) reached"},
                    }
                ).encode("utf-8")
                self._send_bytes(
                    503,
                    "application/json; charset=utf-8",
                    busy_body,
                    extra_headers={"Retry-After": "2"},
                )
                return

            try:
                session = None
                if "id" in req_obj:
                    params = req_obj.get("params")
                    tname = str(params.get("name") or "") if isinstance(params, dict) else ""
                    if tname == billable_tool:
                        if _is_at_home() and _is_standby_handler_context(actor_obj) and (
                            is_ppe is not True or not billing.is_ready()
                        ):
                            misconfigured = {
                                "error": "billing_misconfigured",
                                "message": "Pay-per-event billing is not properly configured for this Standby run; no data was fetched or delivered.",
                            }
                            body = json.dumps(
                                {
                                    "jsonrpc": "2.0",
                                    "id": req_obj.get("id"),
                                    "result": _mcp_text_result(misconfigured, is_error=True),
                                },
                                ensure_ascii=False,
                            ).encode("utf-8")
                            self._send_bytes(200, "application/json; charset=utf-8", body)
                            return

                        if billing.required or billing.is_multi_tenant:
                            actor_request_id = (self.headers.get("X-Actor-Request-ID") or "").strip()
                            if not actor_request_id:
                                refusal = {
                                    "error": "missing_request_id",
                                    "message": "This pay-per-event tool requires the X-Actor-Request-ID header; no data was fetched or charged.",
                                }
                                body = json.dumps(
                                    {
                                        "jsonrpc": "2.0",
                                        "id": req_obj.get("id"),
                                        "result": _mcp_text_result(refusal, is_error=True),
                                    },
                                    ensure_ascii=False,
                                ).encode("utf-8")
                                self._send_bytes(200, "application/json; charset=utf-8", body)
                                return
                            session = billing.session(actor_request_id)

                resp_obj = handle_mcp_request(req_obj, client=shared_client, billing=session)
                if resp_obj is None:
                    self._send_bytes(202, "application/json; charset=utf-8", b"")
                    return
                self._send_bytes(200, "application/json; charset=utf-8", json.dumps(resp_obj, ensure_ascii=False).encode("utf-8"))
            finally:
                tools_semaphore.release()

    server = ThreadingHTTPServer((host, port), _StandbyMCPHandler)
    server.daemon_threads = True
    return server


async def _run_standby_session(actor_obj: Any, *, client: ShopifyHttpClient | None = None) -> None:
    port = _standby_port(actor_obj)
    loop = asyncio.get_running_loop()
    server = build_standby_http_server(actor_obj, host="0.0.0.0", port=port, client=client, loop=loop)
    log = getattr(actor_obj, "log", None)
    if log and hasattr(log, "info"):
        log.info(f"Starting Standby MCP Streamable HTTP server on 0.0.0.0:{port} (/mcp)")

    stop_event = asyncio.Event()
    for sig_name in ("SIGINT", "SIGTERM"):
        sig = getattr(signal, sig_name, None)
        if sig is not None:
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except (NotImplementedError, RuntimeError):
                pass

    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        await stop_event.wait()
    except (asyncio.CancelledError, KeyboardInterrupt):
        pass
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5.0)


def _normalize_stores_input(actor_input: Mapping[str, Any]) -> list[str]:
    raw_candidates: list[str] = []
    primary = actor_input.get("storeUrl")
    if isinstance(primary, str) and primary.strip():
        raw_candidates.append(primary.strip())
    extra = actor_input.get("storeUrls")
    if isinstance(extra, list):
        for item in extra:
            if isinstance(item, str) and item.strip():
                raw_candidates.append(item.strip())
    elif isinstance(extra, str) and extra.strip():
        raw_candidates.append(extra.strip())

    if not raw_candidates:
        return ["https://www.allbirds.com"]

    deduped: list[str] = []
    seen_domains: set[str] = set()
    for cand in raw_candidates:
        try:
            norm_url = normalize_store_url(cand)
            canon = canonical_store_domain(norm_url)
        except ValueError:
            canon = cand.lower()
        if canon not in seen_domains:
            seen_domains.add(canon)
            deduped.append(cand)
    return deduped


def _coerce_optional_max_products(raw_val: Any) -> int | None:
    if raw_val is None:
        return None
    if isinstance(raw_val, bool) or not isinstance(raw_val, int):
        raise ValueError(f"maxProducts must be a positive integer, got {raw_val!r}")
    if raw_val < 1:
        raise ValueError(f"maxProducts must be >= 1, got {raw_val!r}")
    return raw_val


def _render_drift_report_md(diagnostics: dict[str, Any]) -> str:
    lines = [
        "# Shopify Products & Price Drift Report",
        "",
        f"- **Mode:** `{diagnostics.get('mode')}`",
        f"- **Monitor Key:** `{diagnostics.get('monitor_key')}`",
        f"- **Recovered Uncertain:** `{diagnostics.get('recovered_uncertain')}`",
        f"- **Generated At:** `{diagnostics.get('generated_at')}`",
        "",
        "| Store | Status | Tier | Products | Drift Events | Truncated | Notes |",
        "|---|---|---|---:|---:|---|---|",
    ]
    for st in diagnostics.get("stores", []):
        note = st.get("tier3_reason") or st.get("error") or ""
        lines.append(
            f"| {st.get('store_domain') or st.get('input_raw')} | {st.get('status')} | {st.get('tier')} | "
            f"{st.get('products_delivered', 0)} | {st.get('drift_products_delivered', 0)} | {st.get('truncated', False)} | {note} |"
        )
    lines.append("")
    lines.append(
        "> *Availability note: boolean `available` only; `inventory_quantity` is never reported. "
        "`no_baseline` and Tier-3 halts incur zero result event charges.*"
    )
    return "\n".join(lines) + "\n"


async def _run_actor_session(
    actor_obj: Any,
    *,
    client: ShopifyHttpClient | None = None,
    extract_fn: Callable[..., StoreExtractionResult] | None = None,
) -> dict[str, Any] | None:
    if _is_standby_mode(actor_obj):
        await _run_standby_session(actor_obj, client=client)
        return None

    actor_input: dict[str, Any] = await actor_obj.get_input() or {}
    stores = _normalize_stores_input(actor_input)
    only_changes = bool(actor_input.get("onlyChanges", False))
    baseline_only = bool(actor_input.get("baselineOnly", False))
    include_body_html = bool(actor_input.get("includeBodyHtml", False))
    monitor_key = str(actor_input.get("monitorKey") or DEFAULT_MONITOR_KEY).strip() or DEFAULT_MONITOR_KEY

    log = getattr(actor_obj, "log", None)

    def _warn(msg: str) -> None:
        if log and hasattr(log, "warning"):
            log.warning(msg)

    try:
        max_products = _coerce_optional_max_products(actor_input.get("maxProducts"))
    except ValueError as exc:
        _warn(f"Invalid maxProducts ({exc}); ignoring cap.")
        max_products = None

    run_deadline = _actor_deadline_monotonic()
    is_ppe, configured_events, _event_prices, _max_total = _extract_pricing_state(actor_obj)
    charging_enabled = hasattr(actor_obj, "charge") and (is_ppe is not False)
    charge_product_event = (not configured_events) or ("product_extracted" in configured_events)
    charge_compare_event = (not configured_events) or ("store_snapshot_compared" in configured_events)
    charge_drift_event = (not configured_events) or ("product_drift_detected" in configured_events)

    snapshot_kvs = await actor_obj.open_key_value_store(name=SNAPSHOT_KV_STORE_NAME)
    default_kvs = None
    if not callable(getattr(actor_obj, "set_value", None)):
        default_kvs = await actor_obj.open_key_value_store()

    http_client = client or ShopifyHttpClient()
    resolved_extract = extract_fn or extract_store_products
    loop = asyncio.get_running_loop()

    exhausted_events: set[str] = set()
    stop_due_to_limit = False

    async def _charge_one(event_name: str, context_label: str) -> bool:
        if str(event_name).startswith("apify-"):
            raise RuntimeError(f"Synthetic event {event_name!r} must never be manually charged")
        if not charging_enabled:
            return True
        if event_name in exhausted_events:
            _warn(f"{event_name} budget exhausted before {context_label}; stopping.")
            return False
        charge_res = await actor_obj.charge(event_name=event_name, count=1)
        charged_count, limit_reached = _parse_charge_result(charge_res)
        if limit_reached:
            exhausted_events.add(event_name)
        if charged_count == 0:
            exhausted_events.add(event_name)
            _warn(f"Charge limit reached before pushing {context_label} ({event_name}); stopping.")
            return False
        return True

    # Pre-check startup pending_next recovery across all target stores BEFORE scraping or charging anything.
    store_prefixes: list[tuple[str, str, str]] = []
    recovered_stores: set[str] = set()
    for raw_store in stores:
        try:
            norm_url = normalize_store_url(raw_store)
            canon_dom = canonical_store_domain(norm_url)
            prefix = safe_kv_prefix(monitor_key, canon_dom)
        except ValueError:
            canon_dom = ""
            prefix = ""
        store_prefixes.append((raw_store, canon_dom, prefix))
        if prefix:
            if await recover_pending_next_if_present(snapshot_kvs, prefix):
                recovered_stores.add(prefix)

    mode_name = "baseline_only" if baseline_only else ("drift" if only_changes else "full")
    store_diagnostics: list[dict[str, Any]] = []
    total_products_delivered = 0
    total_drift_delivered = 0

    if recovered_stores:
        for raw_store, canon_dom, prefix in store_prefixes:
            is_rec = prefix in recovered_stores
            store_diagnostics.append(
                {
                    "input_raw": raw_store,
                    "store_domain": canon_dom,
                    "status": "recovered_uncertain" if is_rec else "skipped_due_to_recovery",
                    "tier": "recovery",
                    "recovered_uncertain": is_rec,
                    "products_extracted": 0,
                    "products_delivered": 0,
                    "drift_products_detected": 0,
                    "drift_products_delivered": 0,
                    "truncated": False,
                }
            )
        diagnostics_doc = {
            "schema_version": "1.0",
            "mode": mode_name,
            "monitor_key": monitor_key,
            "recovered_uncertain": True,
            "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "stores": store_diagnostics,
            "totals": {
                "stores_processed": len(store_diagnostics),
                "products_delivered": 0,
                "drift_products_delivered": 0,
                "tier3_halts": 0,
                "no_baseline_stores": 0,
            },
        }
        await _write_default_kv(
            actor_obj,
            default_kvs,
            "RUN_DIAGNOSTICS.json",
            json.dumps(diagnostics_doc, indent=2, ensure_ascii=False),
            "application/json; charset=utf-8",
        )
        await _write_default_kv(
            actor_obj,
            default_kvs,
            "DRIFT_REPORT.md",
            _render_drift_report_md(diagnostics_doc),
            "text/markdown; charset=utf-8",
        )
        return diagnostics_doc

    with ThreadPoolExecutor(max_workers=1) as executor:
        for raw_store, canon_dom, prefix in store_prefixes:
            if stop_due_to_limit:
                break
            if run_deadline is not None and time.monotonic() >= run_deadline:
                _warn("Run deadline reached; stopping remaining stores.")
                break

            if only_changes and not baseline_only:
                # 1. Check baseline existence BEFORE scraping or charging any result event.
                baseline_state: SnapshotState | None
                if not prefix:
                    baseline_state = None
                    old_shard_count = 0
                else:
                    manifest_doc = await read_baseline_manifest(snapshot_kvs, prefix)
                    stored_total = manifest_doc.get("total_variants") if manifest_doc is not None else None
                    if isinstance(stored_total, int) and not isinstance(stored_total, bool) and stored_total > DRIFT_MAX_VARIANTS:
                        store_diagnostics.append(
                            {
                                "input_raw": raw_store,
                                "store_domain": canon_dom,
                                "status": "baseline_exceeds_variant_cap",
                                "tier": "none",
                                "recovered_uncertain": False,
                                "products_extracted": 0,
                                "products_delivered": 0,
                                "drift_products_detected": 0,
                                "drift_products_delivered": 0,
                                "truncated": False,
                                "error": (
                                    f"Stored baseline has {stored_total} variants (> {DRIFT_MAX_VARIANTS} drift memory cap); "
                                    "drift comparison skipped. No result event was charged."
                                ),
                            }
                        )
                        continue
                    try:
                        baseline_state, old_shard_count = await load_baseline_snapshot(snapshot_kvs, prefix)
                    except CorruptSnapshotError as exc:
                        store_diagnostics.append(
                            {
                                "input_raw": raw_store,
                                "store_domain": canon_dom,
                                "status": "baseline_corrupt",
                                "tier": "none",
                                "recovered_uncertain": False,
                                "products_extracted": 0,
                                "products_delivered": 0,
                                "drift_products_detected": 0,
                                "drift_products_delivered": 0,
                                "truncated": False,
                                "error": f"{exc} Re-run with baselineOnly=true to rebuild it. No result event was charged.",
                            }
                        )
                        continue

                if baseline_state is None:
                    store_diagnostics.append(
                        {
                            "input_raw": raw_store,
                            "store_domain": canon_dom,
                            "status": "no_baseline",
                            "tier": "none",
                            "recovered_uncertain": False,
                            "products_extracted": 0,
                            "products_delivered": 0,
                            "drift_products_detected": 0,
                            "drift_products_delivered": 0,
                            "truncated": False,
                            "error": "No baseline snapshot found in named KV store.",
                        }
                    )
                    continue

                # Streaming drift: every Tier-1 page is compared and dropped immediately (no product list in RAM).
                acc = DriftAccumulator(baseline_state, store_domain=canon_dom, max_variants=DRIFT_MAX_VARIANTS)

                def _run_drift(rs: str = raw_store, acc_: DriftAccumulator = acc) -> StoreExtractionResult:
                    if _supports_kwarg(resolved_extract, "on_page"):
                        return resolved_extract(
                            http_client,
                            rs,
                            max_products=max_products,
                            include_body_html=False,
                            deadline=run_deadline,
                            on_page=acc_.add_page,
                        )
                    return resolved_extract(
                        http_client,
                        rs,
                        max_products=max_products,
                        include_body_html=False,
                        deadline=run_deadline,
                    )

                res = await loop.run_in_executor(executor, _run_drift)
                if res.products:
                    # Extractor ignored on_page and returned a materialized list (test doubles / legacy extractors).
                    acc.add_page(res.products)
                    res.products = []

                if res.status == "tier3_blocked":
                    store_diagnostics.append(
                        {
                            "input_raw": raw_store,
                            "store_domain": res.store_domain or canon_dom,
                            "status": "tier3_blocked",
                            "tier": res.tier,
                            "tier3_reason": res.tier3_reason,
                            "error": res.error,
                            "elapsed_secs": res.elapsed_secs,
                            "recovered_uncertain": False,
                            "products_extracted": 0,
                            "products_delivered": 0,
                            "drift_products_detected": 0,
                            "drift_products_delivered": 0,
                            "truncated": False,
                        }
                    )
                    continue

                if res.status != "extracted":
                    # Scan produced no products at all (empty / unavailable catalog): comparing would flag the entire
                    # baseline as missing. Skip: nothing is charged and the baseline is left untouched.
                    store_diagnostics.append(
                        {
                            "input_raw": raw_store,
                            "store_domain": res.store_domain or canon_dom,
                            "status": "empty_scan_skipped",
                            "tier": res.tier,
                            "recovered_uncertain": False,
                            "products_extracted": 0,
                            "products_delivered": 0,
                            "drift_products_detected": 0,
                            "drift_products_delivered": 0,
                            "truncated": res.truncated,
                            "incomplete_reason": res.incomplete_reason,
                            "deadline_reached": res.deadline_reached,
                            "error": "Scan returned no products; drift comparison skipped (no charge, baseline unchanged).",
                        }
                    )
                    continue

                acc.store_domain = res.store_domain or acc.store_domain
                scan_incomplete = bool(res.truncated or res.deadline_reached or acc.capped)
                comp = acc.finalize(truncated=scan_incomplete)
                incomplete_reason = "drift_variant_cap_reached" if acc.capped else res.incomplete_reason
                del acc

                # Commit protocol: 1) write pending_next -> 2) charge -> 3) push -> 4) promote
                candidate_state = comp.build_candidate_state()
                pend_shards = await write_pending_next(snapshot_kvs, prefix, candidate_state)
                del candidate_state  # free the full-size candidate copy before charging/pushing

                if charging_enabled and charge_compare_event:
                    ok_cmp = await _charge_one("store_snapshot_compared", f"compare:{canon_dom}")
                    if not ok_cmp:
                        await clear_pending_next(snapshot_kvs, prefix, pend_shards)
                        stop_due_to_limit = True
                        store_diagnostics.append(
                            {
                                "input_raw": raw_store,
                                "store_domain": res.store_domain,
                                "status": "charge_limit_reached",
                                "tier": res.tier,
                                "recovered_uncertain": False,
                                "products_extracted": res.total_products_returned,
                                "products_delivered": 0,
                                "drift_products_detected": comp.event_count,
                                "drift_products_delivered": 0,
                                "truncated": scan_incomplete,
                                "incomplete_reason": incomplete_reason,
                            }
                        )
                        break

                delivered_pids: set[str] = set()
                drift_pushed = 0
                for drift_ev in comp.iter_events():
                    if charging_enabled and charge_drift_event:
                        ok_drift = await _charge_one(
                            "product_drift_detected",
                            f"drift:{canon_dom}:{drift_ev['product_id']}",
                        )
                        if not ok_drift:
                            stop_due_to_limit = True
                            break
                    if scan_incomplete:
                        drift_ev["truncated"] = True
                    await actor_obj.push_data(drift_ev)
                    delivered_pids.add(drift_ev["product_id"])
                    drift_pushed += 1
                    total_drift_delivered += 1

                # Promote in place: baseline = old baseline + ONLY the changes that were billed and delivered.
                promoted = comp.promote(delivered_pids)
                await write_baseline_snapshot(
                    snapshot_kvs,
                    prefix,
                    promoted,
                    previous_shard_count=old_shard_count,
                )
                await clear_pending_next(snapshot_kvs, prefix, pend_shards)
                detected_events = comp.event_count
                del promoted, baseline_state, comp
                gc.collect()

                store_diagnostics.append(
                    {
                        "input_raw": raw_store,
                        "store_domain": res.store_domain,
                        "status": "extracted",
                        "tier": res.tier,
                        "recovered_uncertain": False,
                        "products_extracted": res.total_products_returned,
                        "products_delivered": 0,
                        "drift_products_detected": detected_events,
                        "drift_products_delivered": drift_pushed,
                        "truncated": scan_incomplete,
                        "incomplete_reason": incomplete_reason,
                        "deadline_reached": res.deadline_reached,
                        "elapsed_secs": res.elapsed_secs,
                        "charge_limit_reached": stop_due_to_limit,
                    }
                )
                continue

            # Full extraction mode (onlyChanges=false) or baselineOnly=true: stream page-by-page to keep RAM <= 96MB.
            # Baseline policy (never lets a partial scan define "truth"):
            #   * baselineOnly=true  -> explicit (re)record, written ONLY when the scan was complete.
            #   * onlyChanges=false  -> seeds a baseline ONLY if none exists yet and the scan was complete;
            #                           an existing baseline is never overwritten (undelivered drift must not be swallowed).
            delivered_variants: dict[str, VariantSnapshot] = {}
            delivered_vp: dict[str, str] = {}
            delivered_prod_count = 0
            baseline_overflow = False

            def _collect_variants(prod: dict[str, Any]) -> None:
                nonlocal baseline_overflow
                if baseline_overflow or not prefix:
                    return
                pid = str(prod.get("product_id") or "")
                for var in prod.get("variants") or []:
                    vid = str(var.get("variant_id") or "")
                    if not vid:
                        continue
                    if len(delivered_variants) >= DRIFT_MAX_VARIANTS and vid not in delivered_variants:
                        baseline_overflow = True
                        delivered_variants.clear()
                        delivered_vp.clear()
                        return
                    delivered_variants[vid] = (
                        str(var.get("price") or "0.00"),
                        str(var.get("compare_at_price") or ""),
                        bool(var.get("available", False)),
                    )
                    if pid:
                        delivered_vp[vid] = pid

            async def _handle_page_async(page_products: list[dict[str, Any]]) -> bool:
                nonlocal delivered_prod_count, stop_due_to_limit
                for prod in page_products:
                    if baseline_only:
                        _collect_variants(prod)
                        continue

                    if charging_enabled and charge_product_event:
                        ok_prod = await _charge_one(
                            "product_extracted",
                            f"product:{canon_dom}:{prod.get('product_id')}",
                        )
                        if not ok_prod:
                            stop_due_to_limit = True
                            return False
                    await actor_obj.push_data(prod)
                    delivered_prod_count += 1
                    _collect_variants(prod)
                return True

            def _on_page_sync(page_products: list[dict[str, Any]]) -> bool:
                fut = asyncio.run_coroutine_threadsafe(_handle_page_async(page_products), loop)
                return fut.result()

            def _run_full() -> StoreExtractionResult:
                if _supports_kwarg(resolved_extract, "on_page"):
                    return resolved_extract(
                        http_client,
                        raw_store,
                        max_products=max_products,
                        include_body_html=include_body_html and not baseline_only,
                        deadline=run_deadline,
                        on_page=_on_page_sync,
                    )
                return resolved_extract(
                    http_client,
                    raw_store,
                    max_products=max_products,
                    include_body_html=include_body_html and not baseline_only,
                    deadline=run_deadline,
                )

            res = await loop.run_in_executor(executor, _run_full)
            # If extract_fn mock didn't use on_page and returned products directly, process them here.
            if res.status == "extracted" and res.products and delivered_prod_count == 0 and not delivered_variants:
                await _handle_page_async(res.products)
                res.products = []

            total_products_delivered += delivered_prod_count

            if res.status == "tier3_blocked":
                store_diagnostics.append(
                    {
                        "input_raw": raw_store,
                        "store_domain": res.store_domain or canon_dom,
                        "status": "tier3_blocked",
                        "tier": res.tier,
                        "tier3_reason": res.tier3_reason,
                        "error": res.error,
                        "elapsed_secs": res.elapsed_secs,
                        "recovered_uncertain": False,
                        "products_extracted": 0,
                        "products_delivered": 0,
                        "drift_products_detected": 0,
                        "drift_products_delivered": 0,
                        "truncated": False,
                    }
                )
                continue

            scan_complete = bool(
                res.status == "extracted"
                and not res.truncated
                and not res.deadline_reached
                and not stop_due_to_limit
                and not baseline_overflow
                and delivered_variants
            )
            baseline_action = "not_requested"
            if prefix:
                if not scan_complete:
                    if baseline_overflow:
                        baseline_action = "skipped_variant_cap"
                    else:
                        baseline_action = "skipped_incomplete_scan"
                else:
                    existing_shards = await baseline_shard_count(snapshot_kvs, prefix)
                    if baseline_only or existing_shards is None:
                        new_snap = SnapshotState(
                            store_domain=canon_dom,
                            variants=delivered_variants,
                            variant_products=delivered_vp,
                            miss_streaks={},
                            updated_at=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
                        )
                        await write_baseline_snapshot(
                            snapshot_kvs,
                            prefix,
                            new_snap,
                            previous_shard_count=existing_shards or 0,
                        )
                        baseline_action = "recorded" if baseline_only else "seeded"
                    else:
                        baseline_action = "kept_existing"
            delivered_variants = {}
            delivered_vp = {}

            gc.collect()
            if baseline_only:
                store_status = "baseline_recorded" if baseline_action == "recorded" else "baseline_not_recorded"
            else:
                store_status = res.status
            store_diagnostics.append(
                {
                    "input_raw": raw_store,
                    "store_domain": res.store_domain,
                    "status": store_status,
                    "tier": res.tier,
                    "recovered_uncertain": False,
                    "products_extracted": res.total_products_returned,
                    "products_delivered": delivered_prod_count,
                    "drift_products_detected": 0,
                    "drift_products_delivered": 0,
                    "truncated": res.truncated,
                    "incomplete_reason": res.incomplete_reason,
                    "baseline_action": baseline_action,
                    "deadline_reached": res.deadline_reached,
                    "elapsed_secs": res.elapsed_secs,
                    "charge_limit_reached": stop_due_to_limit,
                }
            )

    diagnostics_doc = {
        "schema_version": "1.0",
        "mode": mode_name,
        "monitor_key": monitor_key,
        "recovered_uncertain": False,
        "generated_at": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        "stores": store_diagnostics,
        "totals": {
            "stores_processed": len(store_diagnostics),
            "products_delivered": total_products_delivered,
            "drift_products_delivered": total_drift_delivered,
            "tier3_halts": sum(1 for s in store_diagnostics if s.get("status") == "tier3_blocked"),
            "no_baseline_stores": sum(1 for s in store_diagnostics if s.get("status") == "no_baseline"),
        },
    }
    await _write_default_kv(
        actor_obj,
        default_kvs,
        "RUN_DIAGNOSTICS.json",
        json.dumps(diagnostics_doc, indent=2, ensure_ascii=False),
        "application/json; charset=utf-8",
    )
    await _write_default_kv(
        actor_obj,
        default_kvs,
        "DRIFT_REPORT.md",
        _render_drift_report_md(diagnostics_doc),
        "text/markdown; charset=utf-8",
    )
    return diagnostics_doc


async def run_apify_actor(
    *,
    actor: Any | None = None,
    client: ShopifyHttpClient | None = None,
    extract_fn: Callable[..., StoreExtractionResult] | None = None,
) -> dict[str, Any] | None:
    if actor is None:
        from apify import Actor as _default_actor  # type: ignore[import-not-found]

        async with _default_actor:
            return await _run_actor_session(_default_actor, client=client, extract_fn=extract_fn)

    if hasattr(actor, "__aenter__"):
        async with actor:
            return await _run_actor_session(actor, client=client, extract_fn=extract_fn)
    return await _run_actor_session(actor, client=client, extract_fn=extract_fn)


class _LocalSnapshotKVS:
    """File-backed KeyValueStore adapter for free local CLI execution."""

    def __init__(self, root_dir: Path) -> None:
        self._dir = root_dir
        self._dir.mkdir(parents=True, exist_ok=True)

    def _path_for(self, key: str) -> Path:
        safe = re.sub(r"[^A-Za-z0-9_.-]+", "_", key)
        return self._dir / f"{safe}.json"

    async def get_value(self, key: str) -> Any:
        fp = self._path_for(key)
        if not fp.is_file():
            return None
        try:
            return json.loads(fp.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return None

    async def set_value(self, key: str, value: Any) -> None:
        fp = self._path_for(key)
        if value is None:
            fp.unlink(missing_ok=True)
            return
        fp.write_text(json.dumps(value, indent=2, ensure_ascii=False), encoding="utf-8")

    async def delete_value(self, key: str) -> None:
        self._path_for(key).unlink(missing_ok=True)


def run_local_cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Local 0-credit CLI for Shopify Products & Price Drift MCP")
    parser.add_argument("stores", nargs="*", default=["https://www.allbirds.com"])
    parser.add_argument("--max-products", type=int, default=None)
    parser.add_argument("--only-changes", action="store_true", help="Drift monitor mode using --snapshot-dir")
    parser.add_argument("--baseline", action="store_true", help="Record baseline snapshot without returning products")
    parser.add_argument("--monitor-key", default=DEFAULT_MONITOR_KEY)
    parser.add_argument("--snapshot-dir", default="", help="Local directory for KV snapshot storage")
    parser.add_argument("--include-body-html", action="store_true", help="Include raw body_html in full output")
    parser.add_argument("--standby", action="store_true", help="Run local Standby HTTP MCP server")
    parser.add_argument("--port", type=int, default=4321)
    args = parser.parse_args(argv)

    if args.standby:
        class _LocalActor:
            pass

        srv = build_standby_http_server(_LocalActor(), host="127.0.0.1", port=args.port)
        print(f"Standby MCP listening on http://127.0.0.1:{args.port}/mcp", flush=True)
        try:
            srv.serve_forever()
        except KeyboardInterrupt:
            srv.shutdown()
            srv.server_close()
        return 0

    if (args.only_changes or args.baseline) and not args.snapshot_dir:
        parser.error("--only-changes and --baseline require --snapshot-dir")

    snap_kvs = _LocalSnapshotKVS(Path(args.snapshot_dir)) if args.snapshot_dir else None
    http_client = ShopifyHttpClient()
    output_records: list[dict[str, Any]] = []
    store_summaries: list[dict[str, Any]] = []

    async def _run_local() -> None:
        for raw_store in args.stores:
            try:
                norm_url = normalize_store_url(raw_store)
                canon_dom = canonical_store_domain(norm_url)
                prefix = safe_kv_prefix(args.monitor_key, canon_dom)
            except ValueError as exc:
                store_summaries.append({"store": raw_store, "status": "tier3_blocked", "tier3_reason": "security_blocked", "error": str(exc)})
                continue

            if snap_kvs is not None and await recover_pending_next_if_present(snap_kvs, prefix):
                store_summaries.append({"store": canon_dom, "status": "recovered_uncertain", "recovered_uncertain": True})
                continue

            if args.only_changes and not args.baseline:
                assert snap_kvs is not None
                try:
                    baseline_state, old_shards = await load_baseline_snapshot(snap_kvs, prefix)
                except CorruptSnapshotError as exc:
                    store_summaries.append({"store": canon_dom, "status": "baseline_corrupt", "error": str(exc)})
                    continue
                if baseline_state is None:
                    store_summaries.append({"store": canon_dom, "status": "no_baseline"})
                    continue
                acc = DriftAccumulator(baseline_state, store_domain=canon_dom, max_variants=DRIFT_MAX_VARIANTS)
                res = extract_store_products(
                    http_client,
                    raw_store,
                    max_products=args.max_products,
                    include_body_html=False,
                    on_page=acc.add_page,
                )
                if res.status == "tier3_blocked":
                    store_summaries.append({"store": res.store_domain, "status": "tier3_blocked", "tier3_reason": res.tier3_reason, "error": res.error})
                    continue
                if res.status != "extracted":
                    store_summaries.append(
                        {"store": res.store_domain, "status": "empty_scan_skipped", "incomplete_reason": res.incomplete_reason}
                    )
                    continue
                acc.store_domain = res.store_domain or acc.store_domain
                scan_incomplete = bool(res.truncated or res.deadline_reached or acc.capped)
                comp = acc.finalize(truncated=scan_incomplete)
                candidate_state = comp.build_candidate_state()
                pend_shards = await write_pending_next(snap_kvs, prefix, candidate_state)
                del candidate_state
                output_records.extend(comp.iter_events())
                promoted = comp.promote(set(comp.product_ids))
                await write_baseline_snapshot(snap_kvs, prefix, promoted, previous_shard_count=old_shards)
                await clear_pending_next(snap_kvs, prefix, pend_shards)
                store_summaries.append(
                    {
                        "store": res.store_domain,
                        "status": "extracted",
                        "tier": res.tier,
                        "drift_events": comp.event_count,
                        "truncated": scan_incomplete,
                        "incomplete_reason": res.incomplete_reason,
                    }
                )
            else:
                res = extract_store_products(
                    http_client,
                    raw_store,
                    max_products=args.max_products,
                    include_body_html=args.include_body_html and not args.baseline,
                )
                if res.status == "tier3_blocked":
                    store_summaries.append({"store": res.store_domain or canon_dom, "status": "tier3_blocked", "tier3_reason": res.tier3_reason, "error": res.error})
                    continue
                if not args.baseline:
                    output_records.extend(res.products)
                # Same baseline policy as the Actor: only a COMPLETE scan may define a baseline; --baseline re-records
                # explicitly, a plain full run only seeds a missing baseline and never overwrites an existing one.
                scan_complete = bool(
                    res.status == "extracted"
                    and res.products
                    and not res.truncated
                    and not res.deadline_reached
                    and sum(len(p.get("variants") or []) for p in res.products) <= DRIFT_MAX_VARIANTS
                )
                baseline_action = "not_requested"
                if snap_kvs is not None:
                    if not scan_complete:
                        baseline_action = "skipped_incomplete_scan"
                    else:
                        existing_shards = await baseline_shard_count(snap_kvs, prefix)
                        if args.baseline or existing_shards is None:
                            await write_baseline_snapshot(
                                snap_kvs,
                                prefix,
                                snapshot_from_products(canon_dom, res.products),
                                previous_shard_count=existing_shards or 0,
                            )
                            baseline_action = "recorded" if args.baseline else "seeded"
                        else:
                            baseline_action = "kept_existing"
                store_summaries.append(
                    {
                        "store": res.store_domain,
                        "status": ("baseline_recorded" if baseline_action == "recorded" else "baseline_not_recorded") if args.baseline else res.status,
                        "tier": res.tier,
                        "products_count": len(res.products),
                        "truncated": res.truncated,
                        "incomplete_reason": res.incomplete_reason,
                        "baseline_action": baseline_action,
                    }
                )
    asyncio.run(_run_local())
    print(json.dumps({"stores": store_summaries, "items": output_records}, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    try:
        import apify  # noqa: F401

        run_as_actor = len(sys.argv) <= 1 and (
            os.environ.get("APIFY_IS_AT_HOME") == "1"
            or (os.environ.get("APIFY_META_ORIGIN") or "").strip().upper() == "STANDBY"
            or bool(os.environ.get("APIFY_LOCAL_STORAGE_DIR"))
            or bool(os.environ.get("ACTOR_TEST_PAY_PER_EVENT"))
        )
        if run_as_actor:
            asyncio.run(run_apify_actor())
        else:
            raise SystemExit(run_local_cli())
    except ImportError:
        raise SystemExit(run_local_cli())
