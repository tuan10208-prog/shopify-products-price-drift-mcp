#!/usr/bin/env python3
"""Offline unit tests for Tier-1, Tier-2 (.js & JSON-LD), Tier-3 Hydrogen, Decimal normalization & schema rules."""

from __future__ import annotations

import json
from pathlib import Path
import socket
import sys
import unittest
from unittest.mock import patch

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src import security as sec_mod  # noqa: E402
from src.http_client import PerHostRateLimiter, ShopifyHttpClient  # noqa: E402
from src.shopify_scraper import extract_store_products, normalize_decimal_price  # noqa: E402


def _reader(payload: bytes):
    pos = [0]

    def read_fn(n: int) -> bytes:
        out = payload[pos[0] : pos[0] + n]
        pos[0] += len(out)
        return out

    return read_fn


class DecimalAndSchemaTests(unittest.TestCase):
    def test_decimal_normalization_and_compare_at_null_equivalence(self) -> None:
        self.assertEqual(normalize_decimal_price("98"), "98.00")
        self.assertEqual(normalize_decimal_price("98.0"), "98.00")
        self.assertEqual(normalize_decimal_price("98.00"), "98.00")
        self.assertEqual(normalize_decimal_price("98.5"), "98.50")
        self.assertEqual(normalize_decimal_price("98.1250"), "98.125")
        self.assertEqual(normalize_decimal_price(13000, cents=True), "130.00")
        self.assertEqual(normalize_decimal_price(None, allow_empty=True), "")
        self.assertEqual(normalize_decimal_price("", allow_empty=True), "")
        self.assertEqual(normalize_decimal_price("null", allow_empty=True), "")

    def test_tier1_dedupes_products_sorts_variants_drops_body_html_and_hides_inventory_qty(self) -> None:
        fake_dns = lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731
        page1 = {
            "products": [
                {
                    "id": 200,
                    "handle": "runner",
                    "title": "Runner",
                    "body_html": "<p>SECRET HTML</p>",
                    "images": [{"src": "https://cdn.shopify.com/runner.jpg"}],
                    "variants": [
                        {"id": 30, "title": "L", "price": "98.0", "compare_at_price": None, "available": True, "inventory_quantity": 99},
                        {"id": 10, "title": "S", "price": "98", "compare_at_price": "120", "available": False, "inventory_quantity": 0},
                    ],
                }
            ]
            + [
                {
                    "id": 1000 + i,
                    "handle": f"item-{i}",
                    "title": f"Item {i}",
                    "variants": [{"id": 5000 + i, "price": "10.00", "compare_at_price": None, "available": True}],
                }
                for i in range(249)
            ]
        }
        # Page 2 contains duplicate id=200 plus 1 unique id=9999
        page2 = {
            "products": [
                page1["products"][0],
                {
                    "id": 9999,
                    "handle": "sock",
                    "title": "Sock",
                    "variants": [{"id": 99991, "price": "15.00", "compare_at_price": "", "available": True}],
                },
            ]
        }

        def transport(url, headers, timeout, pinned_targets=()):
            if url.endswith("/robots.txt"):
                return 200, {}, _reader(b"User-agent: *\n"), lambda: None
            if "page=1" in url:
                return 200, {}, _reader(json.dumps(page1).encode("utf-8")), lambda: None
            if "page=2" in url:
                return 200, {}, _reader(json.dumps(page2).encode("utf-8")), lambda: None
            return 404, {}, _reader(b""), lambda: None

        with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
            client = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=transport)
            res = extract_store_products(client, "https://shop.example.com")

        self.assertEqual(res.status, "extracted")
        self.assertEqual(res.tier, "tier1_products_json")
        self.assertEqual(len(res.products), 251)
        first = res.products[0]
        self.assertNotIn("body_html", first)
        self.assertEqual(first["image_url"], "https://cdn.shopify.com/runner.jpg")
        self.assertEqual([v["variant_id"] for v in first["variants"]], ["10", "30"])
        self.assertEqual(first["variants"][0]["price"], "98.00")
        self.assertEqual(first["variants"][0]["compare_at_price"], "120.00")
        self.assertEqual(first["variants"][1]["compare_at_price"], "")
        self.assertIs(first["variants"][0]["available"], False)
        self.assertIs(first["variants"][1]["available"], True)
        self.assertNotIn("inventory_quantity", json.dumps(res.products))


class Tier2FallbackAndHydrogenTests(unittest.TestCase):
    def test_tier2_activates_only_on_404_uses_js_and_jsonld_and_marks_truncated(self) -> None:
        fake_dns = lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731
        handles = [f"prod-{i}" for i in range(1005)]
        locs = "".join(f"<url><loc>https://tier2.example.com/products/{h}</loc></url>" for h in handles)
        sitemap_xml = f'<?xml version="1.0" encoding="UTF-8"?><urlset>{locs}</urlset>'.encode("utf-8")

        jsonld_html = b"""
        <html><head>
        <script type="application/ld+json">
        {
          "@context": "https://schema.org/",
          "@type": "Product",
          "productID": "777",
          "name": "JSON-LD Jacket",
          "brand": {"@type": "Brand", "name": "TestBrand"},
          "offers": [
            {"@type": "Offer", "url": "https://tier2.example.com/products/prod-1?variant=8882", "price": "149.5", "availability": "https://schema.org/OutOfStock"},
            {"@type": "Offer", "url": "https://tier2.example.com/products/prod-1?variant=8881", "price": "149.50", "availability": "https://schema.org/InStock"}
          ]
        }
        </script>
        </head></html>
        """

        def transport(url, headers, timeout, pinned_targets=()):
            if url.endswith("/robots.txt"):
                return 200, {}, _reader(b"User-agent: *\n"), lambda: None
            if "/products.json" in url:
                return 404, {}, _reader(b"Not Found"), lambda: None
            if url.endswith("/sitemap_products_1.xml"):
                return 200, {}, _reader(sitemap_xml), lambda: None
            if url.endswith("/products/prod-0.js"):
                doc = {
                    "id": 555,
                    "handle": "prod-0",
                    "title": "JS Tee",
                    "variants": [{"id": 5551, "price": 4500, "compare_at_price": 6000, "available": True, "inventory_quantity": 7}],
                }
                return 200, {}, _reader(json.dumps(doc).encode("utf-8")), lambda: None
            if url.endswith("/products/prod-1.js"):
                return 404, {}, _reader(b""), lambda: None
            if url.endswith("/products/prod-1"):
                return 200, {}, _reader(jsonld_html), lambda: None
            return 404, {}, _reader(b""), lambda: None

        with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
            client = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=transport)
            # Test cap at 1000 when 1005 handles exist and caller asks for 1500
            res = extract_store_products(client, "https://tier2.example.com", max_products=1500)

        self.assertEqual(res.status, "extracted")
        self.assertTrue(res.truncated)
        self.assertEqual(len(res.products), 2)
        self.assertEqual(res.products[0]["variants"][0]["price"], "45.00")
        self.assertEqual(res.products[0]["variants"][0]["compare_at_price"], "60.00")
        self.assertEqual([v["variant_id"] for v in res.products[1]["variants"]], ["8881", "8882"])
        self.assertEqual(res.products[1]["variants"][0]["price"], "149.50")
        self.assertIs(res.products[1]["variants"][0]["available"], True)
        self.assertIs(res.products[1]["variants"][1]["available"], False)
        self.assertNotIn("inventory_quantity", json.dumps(res.products))

    def test_hydrogen_without_public_catalog_halts_tier3_zero_charge(self) -> None:
        fake_dns = lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731

        def transport(url, headers, timeout, pinned_targets=()):
            if url.endswith("/robots.txt"):
                return 200, {}, _reader(b"User-agent: *\n"), lambda: None
            return 404, {}, _reader(b"<html>Hydrogen</html>"), lambda: None

        with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
            client = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=transport)
            res = extract_store_products(client, "https://hydrogen.example.com")

        self.assertEqual(res.status, "tier3_blocked")
        self.assertEqual(res.tier3_reason, "hydrogen_or_no_public_catalog")
        self.assertEqual(res.products, [])

    def test_robots_disallow_products_json_halts_tier3_before_fetching_catalog(self) -> None:
        fake_dns = lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731

        def transport(url, headers, timeout, pinned_targets=()):
            if url.endswith("/robots.txt"):
                return 200, {}, _reader(b"User-agent: *\nDisallow: /products.json\n"), lambda: None
            raise AssertionError(f"Must not fetch {url} when robots.txt disallows /products.json")

        with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
            client = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=transport)
            res = extract_store_products(client, "https://blocked-robots.example.com")

        self.assertEqual(res.status, "tier3_blocked")
        self.assertEqual(res.tier3_reason, "robots_disallowed")
        self.assertLess(res.elapsed_secs, 2.0)


if __name__ == "__main__":
    unittest.main()
