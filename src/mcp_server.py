#!/usr/bin/env python3
"""JSON-RPC 2.0 MCP Server (Stdio + shared stateless handler for Apify Standby Streamable HTTP).

Exposes ONLY `get_shopify_products` in stateless mode (default maxProducts=100, cap=250).
Batch drift monitoring (`onlyChanges=true`, KV snapshots) is strictly batch-only and blocked here.
"""

from __future__ import annotations

import json
from pathlib import Path
import sys
import time
from typing import Any

if __package__ in (None, ""):
    _PKG_PARENT = str(Path(__file__).resolve().parent.parent)
    if _PKG_PARENT not in sys.path:
        sys.path.insert(0, _PKG_PARENT)
    __package__ = "src"

from . import __version__
from .http_client import ShopifyHttpClient
from .shopify_scraper import (
    STANDBY_DEFAULT_MAX_PRODUCTS,
    STANDBY_MAX_PRODUCTS_CAP,
    extract_store_products,
)
from .standby_billing import BillingError, BillingSession

SUPPORTED_PROTOCOL_VERSIONS = ("2025-03-26", "2024-11-05")
SERVER_VERSION = __version__
FORBIDDEN_STATELESS_ARGS = ("onlyChanges", "monitorKey", "baselineOnly", "snapshotStoreName")
MCP_TIME_BUDGET_SECS = 55.0

MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "get_shopify_products",
        "description": (
            "Extract normalized Shopify products, Decimal-normalized prices, compare-at prices, and boolean stock "
            "availability (`available: true/false`, never inventory counts) from a public Shopify storefront via "
            "Tier-1 /products.json or Tier-2 sitemap+.js/JSON-LD fallback. Strictly stateless; use batch Actor runs "
            "with onlyChanges=true for KV price/availability drift monitoring."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "storeUrl": {
                    "type": "string",
                    "description": "Public Shopify storefront URL or domain (e.g. 'https://www.allbirds.com').",
                },
                "maxProducts": {
                    "type": "integer",
                    "default": STANDBY_DEFAULT_MAX_PRODUCTS,
                    "minimum": 1,
                    "maximum": STANDBY_MAX_PRODUCTS_CAP,
                    "description": "Maximum products to extract per call (default 100, cap 250).",
                },
            },
            "required": ["storeUrl"],
        },
    }
]


class _RpcError(Exception):
    def __init__(self, code: int, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _error_response(req_id: Any, code: int, message: str) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": message}}


def _ok_response(req_id: Any, result: dict[str, Any]) -> dict[str, Any]:
    return {"jsonrpc": "2.0", "id": req_id, "result": result}


def _text_result(payload: dict[str, Any], *, is_error: bool = False) -> dict[str, Any]:
    return {
        "content": [{"type": "text", "text": json.dumps(payload, ensure_ascii=False, indent=2)}],
        "isError": is_error,
    }


def _reject_stateful_args(args: dict[str, Any]) -> None:
    for forbidden in FORBIDDEN_STATELESS_ARGS:
        if forbidden in args and args[forbidden] is not None:
            raise _RpcError(
                -32602,
                f"Argument '{forbidden}' is not supported by the stateless MCP tool; use batch Actor runs for KV drift snapshots.",
            )


def _coerce_standby_max_products(raw_val: Any) -> int:
    if raw_val is None:
        return STANDBY_DEFAULT_MAX_PRODUCTS
    if isinstance(raw_val, bool) or not isinstance(raw_val, int):
        raise _RpcError(-32602, "Invalid argument maxProducts: expected integer 1..250")
    if raw_val < 1 or raw_val > STANDBY_MAX_PRODUCTS_CAP:
        raise _RpcError(
            -32602,
            f"Invalid argument maxProducts: must be between 1 and {STANDBY_MAX_PRODUCTS_CAP} per MCP call",
        )
    return raw_val


def _call_get_shopify_products(
    args: dict[str, Any],
    http_client: ShopifyHttpClient,
    billing: BillingSession | None = None,
) -> dict[str, Any]:
    _reject_stateful_args(args)
    raw_url = args.get("storeUrl")
    if raw_url is not None and not isinstance(raw_url, str):
        raise _RpcError(-32602, "Invalid argument storeUrl: expected string")
    store_url = (raw_url or "").strip()
    if not store_url:
        raise _RpcError(-32602, "Missing required argument: storeUrl")

    max_products = _coerce_standby_max_products(args.get("maxProducts"))
    deadline = time.monotonic() + MCP_TIME_BUDGET_SECS

    res = extract_store_products(
        http_client,
        store_url,
        max_products=max_products,
        include_body_html=False,
        deadline=deadline,
    )

    products_out = list(res.products)
    charge_limit_reached = False
    billing_error: dict[str, str] | None = None

    if billing is not None and res.status == "extracted" and products_out:
        try:
            allowed = billing.charge_products(len(products_out))
        except BillingError as exc:
            billing_error = {"error": exc.code, "detail": str(exc)}
            products_out = []
        else:
            if allowed < len(products_out):
                charge_limit_reached = True
                products_out = products_out[:allowed]

    if billing_error is not None:
        payload: dict[str, Any] = {
            "store_domain": res.store_domain,
            "store_url": res.store_url,
            "status": "billing_error",
            "error": billing_error["error"],
            "error_detail": billing_error["detail"],
            "products_count": 0,
            "products": [],
        }
        return _text_result(payload, is_error=True)

    payload = {
        "store_domain": res.store_domain,
        "store_url": res.store_url,
        "status": res.status,
        "tier": res.tier,
        "truncated": res.truncated,
        "deadline_reached": res.deadline_reached,
        "products_count": len(products_out),
        "products": products_out,
    }
    if res.tier3_reason:
        payload["tier3_reason"] = res.tier3_reason
    if res.incomplete_reason:
        payload["incomplete_reason"] = res.incomplete_reason
    if res.error:
        payload["error"] = res.error
    if charge_limit_reached:
        payload["charge_limit_reached"] = True
    if billing is not None:
        payload["billing"] = {"charge_limit_reached": charge_limit_reached}
    return _text_result(payload, is_error=False)


def _dispatch(
    method: str,
    params: Any,
    client: ShopifyHttpClient | None,
    billing: BillingSession | None = None,
) -> dict[str, Any]:
    if method == "initialize":
        req_ver = params.get("protocolVersion") if isinstance(params, dict) else None
        proto_ver = req_ver if isinstance(req_ver, str) and req_ver in SUPPORTED_PROTOCOL_VERSIONS else "2024-11-05"
        return {
            "protocolVersion": proto_ver,
            "capabilities": {"tools": {}},
            "serverInfo": {"name": "shopify-products-price-drift-mcp", "version": __version__},
        }
    if method == "ping":
        return {}
    if method == "tools/list":
        return {"tools": MCP_TOOLS}
    if method == "tools/call":
        if params is None:
            params = {}
        if not isinstance(params, dict):
            raise _RpcError(-32602, "Invalid params: expected object")
        tname = params.get("name")
        if not isinstance(tname, str) or not tname:
            raise _RpcError(-32602, "Invalid params: missing tool name")
        args = params.get("arguments")
        if args is None:
            args = {}
        if not isinstance(args, dict):
            raise _RpcError(-32602, "Invalid params: arguments must be an object")
        if tname != "get_shopify_products":
            raise _RpcError(-32602, f"Unknown tool: {tname}")
        http_client = client or ShopifyHttpClient()
        return _call_get_shopify_products(args, http_client, billing)
    raise _RpcError(-32601, f"Method not found: {method}")


def handle_mcp_request(
    req: Any,
    *,
    client: ShopifyHttpClient | None = None,
    billing: BillingSession | None = None,
) -> dict[str, Any] | None:
    """Handle one JSON-RPC message; returns None for notifications (without `id`)."""
    if not isinstance(req, dict):
        return _error_response(None, -32600, "Invalid Request")
    if "id" not in req:
        return None
    req_id = req.get("id")
    method = req.get("method")

    try:
        if not isinstance(method, str) or not method:
            raise _RpcError(-32600, "Invalid Request: missing method")
        return _ok_response(req_id, _dispatch(method, req.get("params"), client, billing))
    except _RpcError as exc:
        return _error_response(req_id, exc.code, exc.message)
    except Exception as exc:  # noqa: BLE001
        return _error_response(req_id, -32603, f"Internal error: {type(exc).__name__}: {exc}")


def process_line(line: str, *, client: ShopifyHttpClient | None = None) -> str | None:
    try:
        req = json.loads(line)
    except json.JSONDecodeError:
        return json.dumps(_error_response(None, -32700, "Parse error"))
    if isinstance(req, list):
        return json.dumps(_error_response(None, -32600, "Invalid Request: batches are not supported"))
    resp = handle_mcp_request(req, client=client)
    return None if resp is None else json.dumps(resp, ensure_ascii=False)


def main() -> int:
    for stream in (sys.stdin, sys.stdout):
        reconfigure = getattr(stream, "reconfigure", None)
        if callable(reconfigure):
            reconfigure(encoding="utf-8")
    shared_client = ShopifyHttpClient()
    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        out = process_line(line, client=shared_client)
        if out is not None:
            sys.stdout.write(out + "\n")
            sys.stdout.flush()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
