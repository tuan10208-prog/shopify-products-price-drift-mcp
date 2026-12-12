#!/usr/bin/env python3
"""Live batch smoke test against https://www.allbirds.com (maxProducts=50) verifying schema & <=96MB RSS."""

from __future__ import annotations

import argparse
from decimal import Decimal
import json
import os
from pathlib import Path
import sys
import time

import psutil

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from src.http_client import ShopifyHttpClient  # noqa: E402
from src.shopify_scraper import extract_store_products, variant_sort_key  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser(description="Live Shopify smoke batch check on allbirds.com")
    ap.add_argument("--store-url", default="https://www.allbirds.com")
    ap.add_argument("--max-products", type=int, default=50)
    ap.add_argument("--out", default=str(ROOT / "evidence" / "smoke_live.json"))
    args = ap.parse_args()

    proc = psutil.Process(os.getpid())
    rss_start_mb = round(proc.memory_info().rss / (1024 * 1024), 2)

    client = ShopifyHttpClient()
    t0 = time.monotonic()
    res = extract_store_products(
        client,
        args.store_url,
        max_products=args.max_products,
        include_body_html=False,
    )
    elapsed = round(time.monotonic() - t0, 3)
    rss_after_mb = round(proc.memory_info().rss / (1024 * 1024), 2)

    schema_errors: list[str] = []
    seen_pids: set[str] = set()
    for prod in res.products:
        pid = str(prod.get("product_id") or "")
        if not pid:
            schema_errors.append("missing product_id")
        elif pid in seen_pids:
            schema_errors.append(f"duplicate product_id {pid}")
        seen_pids.add(pid)
        if prod.get("record_type") != "product":
            schema_errors.append(f"bad record_type for {pid}")
        if "body_html" in prod:
            schema_errors.append(f"unexpected body_html in {pid}")
        raw_blob = json.dumps(prod)
        if "inventory_quantity" in raw_blob:
            schema_errors.append(f"forbidden inventory_quantity found in {pid}")
        variants = prod.get("variants") or []
        vids = [v.get("variant_id", "") for v in variants]
        if vids != sorted(vids, key=variant_sort_key):
            schema_errors.append(f"variants not sorted by variant_id in {pid}")
        for var in variants:
            if not isinstance(var.get("available"), bool):
                schema_errors.append(f"non-bool available in variant {var.get('variant_id')}")
            if var.get("compare_at_price") is None:
                schema_errors.append(f"null compare_at_price in variant {var.get('variant_id')}")
            try:
                Decimal(str(var.get("price")))
            except Exception:
                schema_errors.append(f"invalid Decimal price in variant {var.get('variant_id')}")

    report = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "store_url": res.store_url,
        "store_domain": res.store_domain,
        "status": res.status,
        "tier": res.tier,
        "tier3_reason": res.tier3_reason,
        "error": res.error,
        "products_returned": len(res.products),
        "truncated": res.truncated,
        "elapsed_secs": elapsed,
        "rss_start_mb": rss_start_mb,
        "rss_after_mb": rss_after_mb,
        "rss_within_96mb": rss_after_mb <= 96.0,
        "schema_errors": schema_errors,
        "sample_product": res.products[0] if res.products else None,
    }
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    summary = {k: v for k, v in report.items() if k != "sample_product"}
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    ok = (
        res.status == "extracted"
        and len(res.products) == args.max_products
        and not schema_errors
        and report["rss_within_96mb"]
    )
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
