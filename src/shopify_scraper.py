#!/usr/bin/env python3
"""3-Tier Shopify catalog & price/availability extractor with Decimal normalization and XXE/memory guards."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
import hashlib
import html as html_lib
import json
import re
import time
from typing import Any
import urllib.parse
import xml.etree.ElementTree as ET

from .http_client import (
    PayloadTooLargeError,
    RateLimitedError,
    SecurityBlockedError,
    ShopifyHttpClient,
    ShopifyHttpError,
    WAFBlockedError,
)
from .robots import RobotsPolicy
from .security import contains_xxe_declaration, is_domain_opted_out, normalize_store_url

TIER1_PAGE_LIMIT = 250
TIER1_MAX_PAGES = 400  # 100,000 products; guards against stores that loop/ignore ?page=
TIER2_DEFAULT_MAX_PRODUCTS = 300
TIER2_MAX_PRODUCTS_CAP = 1000
STANDBY_DEFAULT_MAX_PRODUCTS = 100
STANDBY_MAX_PRODUCTS_CAP = 250
MAX_SITEMAP_INDEX_CHILDREN = 5

_JSONLD_SCRIPT_RE = re.compile(
    r'<script\b[^>]*type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
_HYDROGEN_MARKER_RE = re.compile(r"shopify-hydrogen|__remixContext|__NEXT_DATA__", re.IGNORECASE)


class _InvalidShopifyCatalogError(RuntimeError):
    """Raised when a 200 response does not match Shopify JSON catalog schema (e.g., Hydrogen HTML)."""


@dataclass
class StoreExtractionResult:
    """Result of scraping a single Shopify storefront."""

    input_raw: str
    store_url: str
    store_domain: str
    status: str  # "extracted" | "tier3_blocked" | "empty"
    tier: str    # "tier1_products_json" | "tier2_sitemap" | "tier3_halt"
    products: list[dict[str, Any]] = field(default_factory=list)
    total_products_returned: int = 0
    truncated: bool = False
    deadline_reached: bool = False
    tier3_reason: str | None = None
    error: str | None = None
    elapsed_secs: float = 0.0
    pages_fetched: int = 0
    # Why the scan is NOT a complete catalog snapshot (set whenever ``truncated`` is True), e.g.
    # 'page_2:upstream_5xx', 'deadline_reached', 'max_products_reached', 'product_fetch_failed:3'.
    incomplete_reason: str | None = None


def format_decimal_price(value: Decimal) -> str:
    """Format finite non-negative Decimal deterministically (minimum 2 decimal places, no scientific notation)."""
    if not value.is_finite():
        raise ValueError(f"Non-finite price Decimal: {value!r}")
    if value < 0:
        raise ValueError(f"Negative price Decimal: {value!r}")
    norm = value.normalize()
    if norm.as_tuple().exponent > -2:
        return format(value.quantize(Decimal("0.01")), "f")
    return format(norm, "f")


def normalize_decimal_price(
    raw: Any,
    *,
    cents: bool = False,
    allow_empty: bool = False,
) -> str:
    """Normalize a raw Shopify price or compare_at_price into a canonical Decimal string.

    ``compare_at_price`` of None / '' / 'null' normalizes strictly to ''.
    When ``cents=True`` and ``raw`` is a plain integer (Shopify `/products/{handle}.js`), divides by 100.
    """
    if raw is None or isinstance(raw, bool):
        if allow_empty:
            return ""
        return "0.00"

    if isinstance(raw, Decimal):
        return format_decimal_price(raw)

    if isinstance(raw, int):
        d = (Decimal(raw) / Decimal(100)) if cents else Decimal(raw)
        return format_decimal_price(d)

    if isinstance(raw, float):
        if raw != raw:  # NaN
            if allow_empty:
                return ""
            raise ValueError("NaN price")
        d = Decimal(str(raw))
        return format_decimal_price(d)

    text = str(raw).strip()
    if not text or text.lower() in ("null", "none"):
        if allow_empty:
            return ""
        return "0.00"

    # Strip currency symbols or commas if present (e.g. "$1,299.00" -> "1299.00")
    cleaned = re.sub(r"[,$\s€£¥]", "", text)
    if not cleaned:
        return "" if allow_empty else "0.00"
    try:
        d = Decimal(cleaned)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid price value: {raw!r}") from exc
    return format_decimal_price(d)


def variant_sort_key(variant_id: str) -> tuple[int, int | str]:
    """Deterministic sort key for variant IDs (numeric integer order first, then lexical)."""
    clean = str(variant_id or "").strip()
    if clean.isdigit():
        return (0, int(clean))
    return (1, clean)


def product_sort_key(product_id: str) -> tuple[int, int | str]:
    """Deterministic sort key for product IDs."""
    clean = str(product_id or "").strip()
    if clean.isdigit():
        return (0, int(clean))
    return (1, clean)


def _extract_primary_image_url(raw_prod: dict[str, Any]) -> str:
    """Return original CDN image URL string without downloading or rehosting."""
    featured = raw_prod.get("featured_image")
    if isinstance(featured, str) and featured.strip():
        url = featured.strip()
        return f"https:{url}" if url.startswith("//") else url
    if isinstance(featured, dict) and isinstance(featured.get("src"), str):
        url = featured["src"].strip()
        return f"https:{url}" if url.startswith("//") else url
    images = raw_prod.get("images")
    if isinstance(images, list) and images:
        first = images[0]
        if isinstance(first, str) and first.strip():
            url = first.strip()
            return f"https:{url}" if url.startswith("//") else url
        if isinstance(first, dict) and isinstance(first.get("src"), str):
            url = first["src"].strip()
            return f"https:{url}" if url.startswith("//") else url
    image = raw_prod.get("image")
    if isinstance(image, str) and image.strip():
        url = image.strip()
        return f"https:{url}" if url.startswith("//") else url
    if isinstance(image, dict) and isinstance(image.get("src"), str):
        url = image["src"].strip()
        return f"https:{url}" if url.startswith("//") else url
    return ""


def _normalize_tags(raw_tags: Any) -> list[str]:
    if isinstance(raw_tags, list):
        return [str(t).strip() for t in raw_tags if str(t).strip()]
    if isinstance(raw_tags, str):
        return [t.strip() for t in raw_tags.split(",") if t.strip()]
    return []


def normalize_shopify_product(
    raw_prod: dict[str, Any],
    *,
    store_url: str,
    store_domain: str,
    extraction_tier: str,
    cents_pricing: bool = False,
    include_body_html: bool = False,
) -> dict[str, Any] | None:
    """Normalize a Shopify /products.json or /products/{handle}.js product dict.

    Drops body_html by default, never rehosts images, never emits inventory_quantity,
    reports available: bool strictly via .get(), normalizes prices via Decimal, and sorts variants by variant.id.
    """
    if not isinstance(raw_prod, dict):
        return None
    raw_id = raw_prod.get("id")
    handle = str(raw_prod.get("handle") or "").strip()
    if raw_id is None and not handle:
        return None
    product_id = str(raw_id) if raw_id is not None else handle

    raw_variants = raw_prod.get("variants")
    if not isinstance(raw_variants, list):
        raw_variants = []

    norm_variants: list[dict[str, Any]] = []
    seen_vids: set[str] = set()
    for idx, rv in enumerate(raw_variants):
        if not isinstance(rv, dict):
            continue
        vid_raw = rv.get("id")
        vid = str(vid_raw).strip() if vid_raw is not None and str(vid_raw).strip() else f"{product_id}:v{idx}"
        if vid in seen_vids:
            continue
        seen_vids.add(vid)

        price_str = normalize_decimal_price(rv.get("price"), cents=cents_pricing, allow_empty=False)
        compare_str = normalize_decimal_price(
            rv.get("compare_at_price"), cents=cents_pricing, allow_empty=True
        )
        # Strictly boolean via .get(); inventory_quantity is intentionally NEVER extracted or emitted.
        avail = bool(rv.get("available", False))

        norm_variants.append(
            {
                "variant_id": vid,
                "title": str(rv.get("title") or "Default Title"),
                "sku": str(rv.get("sku") or ""),
                "price": price_str,
                "compare_at_price": compare_str,
                "available": avail,
                "option1": rv.get("option1"),
                "option2": rv.get("option2"),
                "option3": rv.get("option3"),
            }
        )

    norm_variants.sort(key=lambda v: variant_sort_key(v["variant_id"]))

    if norm_variants:
        prices = [Decimal(v["price"]) for v in norm_variants]
        min_price = format_decimal_price(min(prices))
        max_price = format_decimal_price(max(prices))
        any_available = any(v["available"] for v in norm_variants)
    else:
        min_price = "0.00"
        max_price = "0.00"
        any_available = False

    product_url = f"{store_url.rstrip('/')}/products/{urllib.parse.quote(handle, safe='-_.~')}" if handle else store_url
    out: dict[str, Any] = {
        "record_type": "product",
        "store_domain": store_domain,
        "product_id": product_id,
        "handle": handle,
        "title": str(raw_prod.get("title") or ""),
        "vendor": str(raw_prod.get("vendor") or ""),
        "product_type": str(raw_prod.get("product_type") or raw_prod.get("type") or ""),
        "tags": _normalize_tags(raw_prod.get("tags")),
        "product_url": product_url,
        "image_url": _extract_primary_image_url(raw_prod),
        "created_at": raw_prod.get("created_at"),
        "updated_at": raw_prod.get("updated_at"),
        "published_at": raw_prod.get("published_at"),
        "min_price": min_price,
        "max_price": max_price,
        "any_available": any_available,
        "variants_count": len(norm_variants),
        "variants": norm_variants,
        "extraction_tier": extraction_tier,
    }
    if include_body_html:
        out["body_html"] = str(raw_prod.get("body_html") or raw_prod.get("description") or "")
    return out


def _stable_fallback_id(seed: str) -> str:
    digest = hashlib.sha256(seed.encode("utf-8")).hexdigest()[:12]
    return str(int(digest, 16))


def _availability_from_schema_org(raw_avail: Any) -> bool:
    txt = str(raw_avail or "").strip().lower()
    if not txt:
        return False
    if "outofstock" in txt or "soldout" in txt or "discontinued" in txt:
        return False
    return "instock" in txt or "preorder" in txt or "onlineonly" in txt or "limitedavailability" in txt


def _iter_jsonld_objects(node: Any) -> list[dict[str, Any]]:
    found: list[dict[str, Any]] = []
    if isinstance(node, dict):
        node_type = node.get("@type")
        types = [node_type] if isinstance(node_type, str) else (node_type if isinstance(node_type, list) else [])
        norm_types = {str(t).strip().lower() for t in types}
        if "product" in norm_types or "productgroup" in norm_types:
            found.append(node)
        graph = node.get("@graph")
        if isinstance(graph, list):
            for item in graph:
                found.extend(_iter_jsonld_objects(item))
    elif isinstance(node, list):
        for item in node:
            found.extend(_iter_jsonld_objects(item))
    return found


def parse_jsonld_product_html(
    html_text: str,
    *,
    handle: str,
    store_url: str,
    store_domain: str,
    include_body_html: bool = False,
) -> dict[str, Any] | None:
    """Extract normalized product record from HTML <script type='application/ld+json'> blocks."""
    product_obj: dict[str, Any] | None = None
    for match in _JSONLD_SCRIPT_RE.finditer(html_text or ""):
        raw_block = html_lib.unescape(match.group(1)).strip()
        if not raw_block:
            continue
        try:
            parsed = json.loads(raw_block)
        except json.JSONDecodeError:
            continue
        candidates = _iter_jsonld_objects(parsed)
        if candidates:
            product_obj = candidates[0]
            break

    if product_obj is None:
        return None

    pid = str(product_obj.get("productID") or product_obj.get("sku") or "").strip()
    if not pid:
        pid = _stable_fallback_id(f"{store_domain}:{handle}")

    brand_raw = product_obj.get("brand")
    vendor = (
        str(brand_raw.get("name") or "")
        if isinstance(brand_raw, dict)
        else str(brand_raw or "")
    )
    img_raw = product_obj.get("image")
    image_url = ""
    if isinstance(img_raw, str):
        image_url = img_raw.strip()
    elif isinstance(img_raw, list) and img_raw:
        first_img = img_raw[0]
        image_url = first_img.get("url", "") if isinstance(first_img, dict) else str(first_img or "")
    elif isinstance(img_raw, dict):
        image_url = str(img_raw.get("url") or "")

    offers_raw = product_obj.get("offers")
    offer_list: list[dict[str, Any]] = []
    if isinstance(offers_raw, dict):
        if isinstance(offers_raw.get("offers"), list):
            offer_list = [o for o in offers_raw["offers"] if isinstance(o, dict)]
        else:
            offer_list = [offers_raw]
    elif isinstance(offers_raw, list):
        offer_list = [o for o in offers_raw if isinstance(o, dict)]

    # Support ProductGroup hasVariant if present
    has_variants = product_obj.get("hasVariant")
    if not offer_list and isinstance(has_variants, list):
        for hv in has_variants:
            if isinstance(hv, dict) and isinstance(hv.get("offers"), dict):
                offer_copy = dict(hv["offers"])
                offer_copy.setdefault("name", hv.get("name"))
                offer_copy.setdefault("sku", hv.get("sku"))
                offer_copy.setdefault("productID", hv.get("productID"))
                offer_list.append(offer_copy)

    norm_variants: list[dict[str, Any]] = []
    seen_vids: set[str] = set()
    for idx, off in enumerate(offer_list):
        vid = ""
        off_url = str(off.get("url") or off.get("@id") or "")
        if "variant=" in off_url:
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(off_url).query)
            if qs.get("variant"):
                vid = qs["variant"][0].strip()
        if not vid:
            vid = str(off.get("productID") or off.get("sku") or "").strip()
        if not vid:
            vid = _stable_fallback_id(f"{pid}:{idx}:{off.get('name', '')}")
        if vid in seen_vids:
            continue
        seen_vids.add(vid)

        raw_p = off.get("price") if off.get("price") is not None else off.get("lowPrice")
        price_str = normalize_decimal_price(raw_p, cents=False, allow_empty=False)
        avail = _availability_from_schema_org(off.get("availability"))

        norm_variants.append(
            {
                "variant_id": vid,
                "title": str(off.get("name") or "Default Title"),
                "sku": str(off.get("sku") or ""),
                "price": price_str,
                "compare_at_price": "",
                "available": avail,
                "option1": None,
                "option2": None,
                "option3": None,
            }
        )

    norm_variants.sort(key=lambda v: variant_sort_key(v["variant_id"]))
    if norm_variants:
        prices = [Decimal(v["price"]) for v in norm_variants]
        min_price = format_decimal_price(min(prices))
        max_price = format_decimal_price(max(prices))
        any_available = any(v["available"] for v in norm_variants)
    else:
        min_price = "0.00"
        max_price = "0.00"
        any_available = False

    product_url = f"{store_url.rstrip('/')}/products/{urllib.parse.quote(handle, safe='-_.~')}"
    out: dict[str, Any] = {
        "record_type": "product",
        "store_domain": store_domain,
        "product_id": pid,
        "handle": handle,
        "title": str(product_obj.get("name") or handle),
        "vendor": vendor,
        "product_type": str(product_obj.get("category") or ""),
        "tags": [],
        "product_url": product_url,
        "image_url": image_url,
        "created_at": None,
        "updated_at": None,
        "published_at": None,
        "min_price": min_price,
        "max_price": max_price,
        "any_available": any_available,
        "variants_count": len(norm_variants),
        "variants": norm_variants,
        "extraction_tier": "tier2_sitemap_jsonld",
    }
    if include_body_html:
        out["body_html"] = str(product_obj.get("description") or "")
    return out


def parse_product_handles_from_sitemap(xml_bytes: bytes, *, store_domain: str) -> tuple[list[str], list[str]]:
    """Parse product handles and any child product-sitemap URLs from XML bytes after strict XXE guard.

    Returns ``(handles, child_sitemap_urls)``. Raises SecurityBlockedError if <!DOCTYPE or <!ENTITY is present.
    """
    if contains_xxe_declaration(xml_bytes):
        raise SecurityBlockedError("Blocked XML containing <!DOCTYPE or <!ENTITY declaration (XXE protection)")

    text = xml_bytes.decode("utf-8", errors="replace").lstrip("\ufeff \t\r\n")
    if not text or not text.startswith("<"):
        return [], []
    try:
        root = ET.fromstring(text)
    except ET.ParseError as exc:
        raise _InvalidShopifyCatalogError(f"Invalid sitemap XML: {exc}") from exc

    handles: list[str] = []
    seen_handles: set[str] = set()
    child_sitemaps: list[str] = []

    root_tag = root.tag.rsplit("}", 1)[-1].lower()
    if root_tag == "sitemapindex":
        for loc_el in root.iter():
            if loc_el.tag.rsplit("}", 1)[-1].lower() == "loc" and loc_el.text:
                loc = loc_el.text.strip()
                if "sitemap_products" in loc.lower():
                    child_sitemaps.append(loc)
        return handles, child_sitemaps[:MAX_SITEMAP_INDEX_CHILDREN]

    for loc_el in root.iter():
        if loc_el.tag.rsplit("}", 1)[-1].lower() != "loc" or not loc_el.text:
            continue
        loc = loc_el.text.strip()
        parsed = urllib.parse.urlparse(loc)
        path = urllib.parse.unquote(parsed.path or "").rstrip("/")
        # Match /products/<handle> or /<locale>/products/<handle>
        m = re.search(r"/products/([^/?#]+)$", path)
        if not m:
            continue
        handle = m.group(1).strip()
        if not handle or ".." in handle or "/" in handle:
            continue
        if handle not in seen_handles:
            seen_handles.add(handle)
            handles.append(handle)

    return handles, child_sitemaps


def _fetch_robots_policy(http_client: ShopifyHttpClient, store_url: str) -> RobotsPolicy:
    resp = http_client.get_bytes(f"{store_url}/robots.txt", accept="text/plain", accept_404=True)
    if resp.status in (404, 410):
        return RobotsPolicy.allow_everyone()
    text = resp.body.decode("utf-8", errors="replace")
    del resp
    return RobotsPolicy.parse(text)


def _tier3_halt(
    *,
    input_raw: str,
    store_url: str,
    store_domain: str,
    reason: str,
    error: str,
    t0: float,
    pages_fetched: int = 0,
) -> StoreExtractionResult:
    return StoreExtractionResult(
        input_raw=input_raw,
        store_url=store_url,
        store_domain=store_domain,
        status="tier3_blocked",
        tier="tier3_halt",
        products=[],
        total_products_returned=0,
        truncated=False,
        deadline_reached=False,
        tier3_reason=reason,
        error=error,
        elapsed_secs=round(time.monotonic() - t0, 4),
        pages_fetched=pages_fetched,
    )


def _classify_http_exception(exc: Exception) -> tuple[str, str]:
    if isinstance(exc, RateLimitedError):
        return "rate_limited_429", str(exc)
    if isinstance(exc, WAFBlockedError):
        return "waf_or_forbidden_403", str(exc)
    if isinstance(exc, SecurityBlockedError):
        msg = str(exc)
        if "XXE" in msg or "DOCTYPE" in msg or "ENTITY" in msg:
            return "xxe_blocked", msg
        if "opt-out" in msg.lower():
            return "merchant_optout", msg
        return "security_blocked", msg
    if isinstance(exc, PayloadTooLargeError):
        return "payload_too_large_35mb", str(exc)
    if isinstance(exc, ShopifyHttpError):
        if exc.status == 403:
            return "waf_or_forbidden_403", str(exc)
        if exc.status == 429:
            return "rate_limited_429", str(exc)
        if exc.status >= 500:
            return "upstream_5xx", str(exc)
    return "hydrogen_or_no_public_catalog", str(exc)


def _extract_tier2_sitemap(
    http_client: ShopifyHttpClient,
    robots: RobotsPolicy,
    *,
    input_raw: str,
    store_url: str,
    store_domain: str,
    max_products: int | None,
    include_body_html: bool,
    deadline: float | None,
    on_page: Callable[[list[dict[str, Any]]], bool] | None,
    t0: float,
    pages_fetched: int,
) -> StoreExtractionResult:
    """Tier-2 extraction via /sitemap_products_1.xml + (/products/{handle}.js or JSON-LD)."""
    sitemap_path = "/sitemap_products_1.xml"
    if not robots.is_allowed(sitemap_path):
        return _tier3_halt(
            input_raw=input_raw,
            store_url=store_url,
            store_domain=store_domain,
            reason="robots_disallowed",
            error=f"robots.txt disallows {sitemap_path}",
            t0=t0,
            pages_fetched=pages_fetched,
        )

    try:
        sm_resp = http_client.get_bytes(f"{store_url}{sitemap_path}", accept="application/xml,text/xml", accept_404=True)
    except Exception as exc:
        reason, msg = _classify_http_exception(exc)
        return _tier3_halt(
            input_raw=input_raw,
            store_url=store_url,
            store_domain=store_domain,
            reason=reason,
            error=msg,
            t0=t0,
            pages_fetched=pages_fetched,
        )

    pages_fetched += 1
    if sm_resp.status == 404:
        return _tier3_halt(
            input_raw=input_raw,
            store_url=store_url,
            store_domain=store_domain,
            reason="hydrogen_or_no_public_catalog",
            error="Both /products.json and /sitemap_products_1.xml returned HTTP 404",
            t0=t0,
            pages_fetched=pages_fetched,
        )

    try:
        handles, child_sitemaps = parse_product_handles_from_sitemap(sm_resp.body, store_domain=store_domain)
    except Exception as exc:
        reason, msg = _classify_http_exception(exc)
        return _tier3_halt(
            input_raw=input_raw,
            store_url=store_url,
            store_domain=store_domain,
            reason=reason,
            error=msg,
            t0=t0,
            pages_fetched=pages_fetched,
        )
    finally:
        del sm_resp

    # Follow child product sitemaps if sitemap_products_1.xml is a sitemapindex
    sitemap_incomplete = False
    for child_url in child_sitemaps:
        if deadline is not None and time.monotonic() >= deadline:
            sitemap_incomplete = True
            break
        child_path = urllib.parse.urlparse(child_url).path or "/"
        if not robots.is_allowed(child_path):
            sitemap_incomplete = True
            continue
        try:
            c_resp = http_client.get_bytes(child_url, accept="application/xml,text/xml", accept_404=True)
            pages_fetched += 1
            if c_resp.status == 200:
                sub_handles, _ = parse_product_handles_from_sitemap(c_resp.body, store_domain=store_domain)
                existing = set(handles)
                for h in sub_handles:
                    if h not in existing:
                        existing.add(h)
                        handles.append(h)
            del c_resp
        except Exception as exc:
            reason, msg = _classify_http_exception(exc)
            if reason in ("xxe_blocked", "waf_or_forbidden_403", "rate_limited_429", "security_blocked"):
                return _tier3_halt(
                    input_raw=input_raw,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason=reason,
                    error=msg,
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            sitemap_incomplete = True  # a child sitemap could not be read => handle list is partial

    if not handles:
        return _tier3_halt(
            input_raw=input_raw,
            store_url=store_url,
            store_domain=store_domain,
            reason="hydrogen_or_no_public_catalog",
            error="No product handles found in /sitemap_products_1.xml",
            t0=t0,
            pages_fetched=pages_fetched,
        )

    effective_max = TIER2_DEFAULT_MAX_PRODUCTS if max_products is None else min(max_products, TIER2_MAX_PRODUCTS_CAP)
    truncated = len(handles) > effective_max or (max_products is not None and max_products > TIER2_MAX_PRODUCTS_CAP and len(handles) >= TIER2_MAX_PRODUCTS_CAP)
    target_handles = handles[:effective_max]

    products: list[dict[str, Any]] = []
    seen_product_ids: set[str] = set()
    deadline_reached = False
    saw_robots_skip = False
    used_js = False
    used_jsonld = False
    incomplete_reason: str | None = "sitemap_incomplete" if sitemap_incomplete else None
    failed_handles = 0
    if sitemap_incomplete:
        truncated = True

    for handle in target_handles:
        if deadline is not None and time.monotonic() >= deadline:
            deadline_reached = True
            truncated = True
            incomplete_reason = "deadline_reached"
            break

        js_path = f"/products/{urllib.parse.quote(handle, safe='-_.~')}.js"
        html_path = f"/products/{urllib.parse.quote(handle, safe='-_.~')}"
        prod_doc: dict[str, Any] | None = None
        handle_failed = False

        if robots.is_allowed(js_path):
            try:
                js_resp = http_client.get_json(f"{store_url}{js_path}", accept_404=True)
                pages_fetched += 1
                if js_resp.status == 200 and isinstance(js_resp.data, dict):
                    prod_doc = normalize_shopify_product(
                        js_resp.data,
                        store_url=store_url,
                        store_domain=store_domain,
                        extraction_tier="tier2_sitemap_js",
                        cents_pricing=True,
                        include_body_html=include_body_html,
                    )
                    if prod_doc is not None:
                        used_js = True
                del js_resp
            except (RateLimitedError, WAFBlockedError, SecurityBlockedError, PayloadTooLargeError) as exc:
                reason, msg = _classify_http_exception(exc)
                return _tier3_halt(
                    input_raw=input_raw,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason=reason,
                    error=msg,
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            except ShopifyHttpError:
                prod_doc = None
                handle_failed = True
        else:
            saw_robots_skip = True

        if prod_doc is None and robots.is_allowed(html_path):
            try:
                html_resp = http_client.get_bytes(f"{store_url}{html_path}", accept="text/html", accept_404=True)
                pages_fetched += 1
                if html_resp.status == 200:
                    html_txt = html_resp.body.decode("utf-8", errors="replace")
                    prod_doc = parse_jsonld_product_html(
                        html_txt,
                        handle=handle,
                        store_url=store_url,
                        store_domain=store_domain,
                        include_body_html=include_body_html,
                    )
                    if prod_doc is not None:
                        used_jsonld = True
                    else:
                        handle_failed = True
                del html_resp
            except (RateLimitedError, WAFBlockedError, SecurityBlockedError, PayloadTooLargeError) as exc:
                reason, msg = _classify_http_exception(exc)
                return _tier3_halt(
                    input_raw=input_raw,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason=reason,
                    error=msg,
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            except ShopifyHttpError:
                prod_doc = None
                handle_failed = True

        if prod_doc is None and handle_failed:
            failed_handles += 1

        if prod_doc is not None:
            pid = prod_doc["product_id"]
            if pid in seen_product_ids:
                continue
            seen_product_ids.add(pid)
            if on_page is not None:
                keep_going = on_page([prod_doc])
                if not keep_going:
                    truncated = True
                    incomplete_reason = "consumer_stopped"
                    break
            else:
                products.append(prod_doc)

    if failed_handles and not truncated:
        # Some sitemap handles could not be fetched/parsed (5xx, network, unparsable HTML): the snapshot is partial.
        truncated = True
        incomplete_reason = f"product_fetch_failed:{failed_handles}"
    if truncated and incomplete_reason is None:
        incomplete_reason = "max_products_reached"

    if not seen_product_ids:
        reason = "robots_disallowed" if saw_robots_skip else "hydrogen_or_no_public_catalog"
        return _tier3_halt(
            input_raw=input_raw,
            store_url=store_url,
            store_domain=store_domain,
            reason=reason,
            error="Tier-2 sitemap fallback produced 0 extractable products",
            t0=t0,
            pages_fetched=pages_fetched,
        )

    tier_label = "tier2_sitemap_jsonld" if (used_jsonld and not used_js) else "tier2_sitemap_js"
    return StoreExtractionResult(
        input_raw=input_raw,
        store_url=store_url,
        store_domain=store_domain,
        status="extracted",
        tier=tier_label,
        products=products,
        total_products_returned=len(seen_product_ids),
        truncated=truncated,
        deadline_reached=deadline_reached,
        incomplete_reason=incomplete_reason,
        elapsed_secs=round(time.monotonic() - t0, 4),
        pages_fetched=pages_fetched,
    )


def extract_store_products(
    http_client: ShopifyHttpClient,
    raw_store_url: str,
    *,
    max_products: int | None = None,
    include_body_html: bool = False,
    deadline: float | None = None,
    optout_path: Any | None = None,
    on_page: Callable[[list[dict[str, Any]]], bool] | None = None,
) -> StoreExtractionResult:
    """Extract products from a Shopify store using Tier-1 (/products.json), Tier-2 (sitemap), or Tier-3 halt.

    When ``on_page`` is provided (streaming batch mode), each normalized page is handed to ``on_page(page_products)``
    and NOT retained in ``result.products``, keeping memory footprint minimal (<= 96MB).
    """
    t0 = time.monotonic()
    try:
        store_url = normalize_store_url(raw_store_url)
    except ValueError as exc:
        return _tier3_halt(
            input_raw=raw_store_url,
            store_url="",
            store_domain="",
            reason="security_blocked",
            error=str(exc),
            t0=t0,
        )

    store_domain = (urllib.parse.urlparse(store_url).hostname or "").lower()

    # Tier-3 Check 1: merchant opt-out list (0 requests, < 5ms).
    resolved_optout = optout_path if optout_path is not None else http_client._optout_path
    if is_domain_opted_out(store_domain, optout_path=resolved_optout):
        return _tier3_halt(
            input_raw=raw_store_url,
            store_url=store_url,
            store_domain=store_domain,
            reason="merchant_optout",
            error=f"Domain {store_domain!r} is listed in data/merchant_optout_domains.txt",
            t0=t0,
        )

    # Fetch RFC 9309 robots.txt
    try:
        robots = _fetch_robots_policy(http_client, store_url)
    except Exception as exc:
        reason, msg = _classify_http_exception(exc)
        return _tier3_halt(
            input_raw=raw_store_url,
            store_url=store_url,
            store_domain=store_domain,
            reason=reason,
            error=msg,
            t0=t0,
        )

    # Check Tier-1 robots permission BEFORE touching /products.json
    first_page_path = f"/products.json?limit={TIER1_PAGE_LIMIT}&page=1"
    if not robots.is_allowed("/products.json") or not robots.is_allowed(first_page_path):
        return _tier3_halt(
            input_raw=raw_store_url,
            store_url=store_url,
            store_domain=store_domain,
            reason="robots_disallowed",
            error="robots.txt disallows /products.json",
            t0=t0,
        )

    products: list[dict[str, Any]] = []
    seen_product_ids: set[str] = set()
    pages_fetched = 0
    truncated = False
    deadline_reached = False
    incomplete_reason: str | None = None
    scan_complete = False  # True ONLY when Shopify itself signalled the end of the catalog (empty / short page)
    page = 1

    def _page_failure(page_no: int, reason: str) -> str:
        return f"page_{page_no}:{reason}"

    while True:
        if deadline is not None and time.monotonic() >= deadline:
            deadline_reached = True
            truncated = True
            incomplete_reason = "deadline_reached"
            break

        if page > TIER1_MAX_PAGES:
            truncated = True
            incomplete_reason = "max_pages_reached"
            break

        page_limit = TIER1_PAGE_LIMIT
        if max_products is not None:
            remaining = max_products - len(seen_product_ids)
            if remaining <= 0:
                truncated = True
                incomplete_reason = "max_products_reached"
                break

        page_path = f"/products.json?limit={page_limit}&page={page}"
        if not robots.is_allowed(page_path):
            if page == 1:
                return _tier3_halt(
                    input_raw=raw_store_url,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason="robots_disallowed",
                    error=f"robots.txt disallows {page_path}",
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            truncated = True
            incomplete_reason = _page_failure(page, "robots_disallowed")
            break

        def _process_page(raw_doc: Any) -> tuple[list[dict[str, Any]], int]:
            if not isinstance(raw_doc, dict) or not isinstance(raw_doc.get("products"), list):
                raise _InvalidShopifyCatalogError("Response JSON missing 'products' list")
            raw_list = raw_doc["products"]
            raw_len = len(raw_list)
            normalized: list[dict[str, Any]] = []
            for rp in raw_list:
                norm = normalize_shopify_product(
                    rp,
                    store_url=store_url,
                    store_domain=store_domain,
                    extraction_tier="tier1_products_json",
                    cents_pricing=False,
                    include_body_html=include_body_html,
                )
                if norm is not None:
                    normalized.append(norm)
            return normalized, raw_len

        try:
            resp = http_client.get_json(
                f"{store_url}{page_path}",
                accept_404=(page == 1),
                process_fn=_process_page,
            )
        except _InvalidShopifyCatalogError as exc:
            if page == 1:
                return _tier3_halt(
                    input_raw=raw_store_url,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason="hydrogen_or_no_public_catalog",
                    error=str(exc),
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            # Mid-scan garbage (HTML / schema change): the scan is NOT complete.
            truncated = True
            incomplete_reason = _page_failure(page, "invalid_catalog_response")
            break
        except ShopifyHttpError as exc:
            # Invalid JSON on HTTP 200 (e.g. HTML Hydrogen SPA or Shopify password page)
            if page == 1 and exc.status == 200:
                return _tier3_halt(
                    input_raw=raw_store_url,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason="hydrogen_or_no_public_catalog",
                    error=str(exc),
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            reason, msg = _classify_http_exception(exc)
            if page == 1:
                return _tier3_halt(
                    input_raw=raw_store_url,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason=reason,
                    error=msg,
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            # Page >= 2 failed (5xx / 403 / 429 / oversize / invalid JSON): earlier pages were already handed to
            # the caller, so stop immediately and report an INCOMPLETE scan (never a full one).
            truncated = True
            incomplete_reason = _page_failure(page, reason)
            break
        except Exception as exc:  # noqa: BLE001
            reason, msg = _classify_http_exception(exc)
            if page == 1:
                return _tier3_halt(
                    input_raw=raw_store_url,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason=reason,
                    error=msg,
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            truncated = True
            incomplete_reason = _page_failure(page, reason)
            break

        pages_fetched += 1

        # Password-protected Shopify store redirects to /password
        if urllib.parse.urlparse(resp.final_url).path.rstrip("/") == "/password":
            if page == 1:
                return _tier3_halt(
                    input_raw=raw_store_url,
                    store_url=store_url,
                    store_domain=store_domain,
                    reason="waf_or_forbidden_403",
                    error="Storefront is password-protected (/password)",
                    t0=t0,
                    pages_fetched=pages_fetched,
                )
            truncated = True
            incomplete_reason = _page_failure(page, "password_page")
            break

        # Tier-2 runs ONLY when Tier-1 returns HTTP 404 on page 1.
        if resp.status == 404 and page == 1:
            return _extract_tier2_sitemap(
                http_client,
                robots,
                input_raw=raw_store_url,
                store_url=store_url,
                store_domain=store_domain,
                max_products=max_products,
                include_body_html=include_body_html,
                deadline=deadline,
                on_page=on_page,
                t0=t0,
                pages_fetched=pages_fetched,
            )

        if not isinstance(resp.data, tuple):
            truncated = True
            incomplete_reason = _page_failure(page, "invalid_catalog_response")
            break
        page_products, raw_len = resp.data
        del resp

        if raw_len == 0:
            scan_complete = True
            break

        page_deduped: list[dict[str, Any]] = []
        hit_cap = False
        for prod in page_products:
            pid = prod["product_id"]
            if pid in seen_product_ids:
                continue
            if max_products is not None and len(seen_product_ids) >= max_products:
                hit_cap = True
                truncated = True
                incomplete_reason = "max_products_reached"
                break
            seen_product_ids.add(pid)
            page_deduped.append(prod)

        del page_products

        if page_deduped:
            if on_page is not None:
                keep_going = on_page(page_deduped)
                if not keep_going:
                    truncated = True
                    incomplete_reason = "consumer_stopped"
                    del page_deduped
                    break
            else:
                products.extend(page_deduped)
        stalled = not page_deduped and raw_len >= page_limit and not hit_cap
        del page_deduped

        if hit_cap:
            break
        if stalled:
            # A full page without a single new product id means the store ignores ?page= (or loops):
            # never claim completeness and never spin forever.
            truncated = True
            incomplete_reason = _page_failure(page, "pagination_not_advancing")
            break
        if raw_len < page_limit:
            scan_complete = True
            break
        if max_products is not None and len(seen_product_ids) >= max_products:
            # Stopped right on page boundary at maxProducts with a full 250-item page.
            truncated = True
            incomplete_reason = "max_products_reached"
            break
        page += 1

    if not scan_complete:
        # Every non-complete exit path above sets truncated=True; keep this invariant explicit.
        truncated = True

    if not seen_product_ids:
        return StoreExtractionResult(
            input_raw=raw_store_url,
            store_url=store_url,
            store_domain=store_domain,
            status="empty",
            tier="tier1_products_json",
            products=[],
            total_products_returned=0,
            truncated=truncated,
            deadline_reached=deadline_reached,
            incomplete_reason=incomplete_reason,
            elapsed_secs=round(time.monotonic() - t0, 4),
            pages_fetched=pages_fetched,
        )

    return StoreExtractionResult(
        input_raw=raw_store_url,
        store_url=store_url,
        store_domain=store_domain,
        status="extracted",
        tier="tier1_products_json",
        products=products,
        total_products_returned=len(seen_product_ids),
        truncated=truncated,
        deadline_reached=deadline_reached,
        incomplete_reason=incomplete_reason,
        elapsed_secs=round(time.monotonic() - t0, 4),
        pages_fetched=pages_fetched,
    )
