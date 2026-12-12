#!/usr/bin/env python3
"""Offline unit tests for SSRF pinning, redirect allowlist, RFC 9309 robots.txt, XXE, 35MB cap, and 429 rate limit."""

from __future__ import annotations

import ast
import io
from pathlib import Path
import socket
import sys
import tempfile
import unittest
from unittest.mock import patch
import zlib

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from src import security as sec_mod  # noqa: E402
from src.http_client import (  # noqa: E402
    USER_AGENT,
    PayloadTooLargeError,
    PerHostRateLimiter,
    RateLimitedError,
    SecurityBlockedError,
    ShopifyHttpClient,
    WAFBlockedError,
    decompress_and_read_stream,
)
from src.robots import RobotsPolicy  # noqa: E402
from src.shopify_scraper import extract_store_products  # noqa: E402


def _reader(payload: bytes):
    pos = [0]

    def read_fn(n: int) -> bytes:
        out = payload[pos[0] : pos[0] + n]
        pos[0] += len(out)
        return out

    return read_fn


class RobotsRfc9309Tests(unittest.TestCase):
    def test_no_urllib_robotparser_in_src(self) -> None:
        for py_file in (ROOT / "src").rglob("*.py"):
            tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
            for node in ast.walk(tree):
                if isinstance(node, ast.Import):
                    for alias in node.names:
                        self.assertNotIn("robotparser", alias.name)
                elif isinstance(node, ast.ImportFrom):
                    mod = node.module or ""
                    self.assertNotIn("robotparser", mod)

    def test_wildcard_and_dollar_anchor_matching(self) -> None:
        robots_txt = """
        User-agent: *
        Disallow: /collections/*/products*
        Disallow: /*.json$
        Allow: /products.json
        Disallow: /private/
        """
        pol = RobotsPolicy.parse(robots_txt)
        # Required spec test case: Disallow: /collections/*/products*
        self.assertFalse(pol.is_allowed("/collections/mens/products/wool-runner"))
        self.assertFalse(pol.is_allowed("/collections/all/products"))
        self.assertFalse(pol.is_allowed("/collections/summer/products.json"))
        self.assertTrue(pol.is_allowed("/collections/summer"))

        # $ end anchor vs prefix Allow precedence
        self.assertFalse(pol.is_allowed("/cart.json"))
        self.assertTrue(pol.is_allowed("/products.json"))
        self.assertTrue(pol.is_allowed("/products.json?limit=250&page=1"))
        self.assertFalse(pol.is_allowed("/private/secret"))

    def test_longest_match_and_allow_tiebreak_and_ua_specificity(self) -> None:
        robots_txt = """
        User-agent: *
        Disallow: /

        User-agent: AureliaShopifyMonitor
        Disallow: /products/
        Allow: /products/public-item
        """
        pol = RobotsPolicy.parse(robots_txt)
        self.assertTrue(pol.is_allowed("/products.json"))
        self.assertFalse(pol.is_allowed("/products/secret-item"))
        self.assertTrue(pol.is_allowed("/products/public-item"))


class SecuritySsrfAndRedirectsTests(unittest.TestCase):
    def test_blocks_schemes_private_linklocal_and_ipv4_mapped_ipv6(self) -> None:
        for bad_url in (
            "file:///etc/passwd",
            "gopher://127.0.0.1:6379/_INFO",
            "http://www.allbirds.com",
            "https://user:pass@www.allbirds.com",
            "https://www.allbirds.com:8443/products.json",
        ):
            ok, reason, _ = sec_mod.validate_and_resolve_shopify_url(bad_url)
            self.assertFalse(ok, f"Expected block for {bad_url}: {reason}")

        for bad_ip in (
            "127.0.0.1",
            "10.0.0.5",
            "172.16.0.1",
            "192.168.1.10",
            "169.254.169.254",
            "::1",
            "::ffff:127.0.0.1",
            "::ffff:169.254.169.254",
        ):
            with patch.object(
                sec_mod,
                "DNS_RESOLVER",
                lambda h, p, f, s, ip=bad_ip: [(socket.AF_INET6 if ":" in ip else socket.AF_INET, 1, 6, "", (ip, 443))],
            ):
                ok, _, _ = sec_mod.validate_and_resolve_shopify_url("https://ssrf-test.example.com/products.json")
                self.assertFalse(ok, f"Expected SSRF block for resolved IP {bad_ip}")

    def test_redirect_allowlist_max_3_hops_and_repin_each_hop(self) -> None:
        seen_pins: list[tuple[str, str]] = []

        def fake_dns(host, port, family, socktype):
            if host == "evil.com":
                return [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]
            if host == "rebind.myshopify.com":
                return [(socket.AF_INET, 1, 6, "", ("169.254.169.254", 443))]
            return [(socket.AF_INET, 1, 6, "", ("23.227.38.65" if "myshopify" in host else "104.16.1.1", 443))]

        # 1) Valid 3-hop redirect: apex -> www -> shop.myshopify.com -> www (each hop pinned)
        def ok_transport(url, headers, timeout, pinned_targets=()):
            self.assertEqual(headers["User-Agent"], USER_AGENT)
            seen_pins.append((url, pinned_targets[0][3][0]))
            if url == "https://brand.co.uk/products.json":
                return 301, {"location": "https://www.brand.co.uk/products.json"}, _reader(b""), lambda: None
            if url == "https://www.brand.co.uk/products.json":
                return 302, {"location": "https://brand-uk.myshopify.com/products.json"}, _reader(b""), lambda: None
            if url == "https://brand-uk.myshopify.com/products.json":
                return 307, {"location": "https://shop.brand.co.uk/products.json"}, _reader(b""), lambda: None
            return 200, {"content-type": "application/json"}, _reader(b'{"products":[]}'), lambda: None

        with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
            client = ShopifyHttpClient(
                rate_limiter=PerHostRateLimiter(max_rps=1000.0),
                transport=ok_transport,
            )
            res = client.get_json("https://brand.co.uk/products.json")
            self.assertEqual(res.status, 200)
            self.assertEqual(len(seen_pins), 4)
            self.assertEqual(seen_pins[2][1], "23.227.38.65")
            self.assertEqual(seen_pins[3][1], "104.16.1.1")

            # 2) Exceeding 3 hops (>3) is blocked
            def four_hops(url, headers, timeout, pinned_targets=()):
                return 302, {"location": "https://www.brand.co.uk/products.json"}, _reader(b""), lambda: None

            c4 = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=four_hops)
            with self.assertRaises(SecurityBlockedError):
                c4.get_json("https://brand.co.uk/products.json")

            # 3) Cross-domain redirect to evil.com is blocked
            def evil_redirect(url, headers, timeout, pinned_targets=()):
                return 302, {"location": "https://evil.com/products.json"}, _reader(b""), lambda: None

            c_evil = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=evil_redirect)
            with self.assertRaises(SecurityBlockedError):
                c_evil.get_json("https://brand.co.uk/products.json")

            # 4) Redirect to bare myshopify.com (not *.myshopify.com) is blocked
            def bare_myshopify(url, headers, timeout, pinned_targets=()):
                return 302, {"location": "https://myshopify.com/products.json"}, _reader(b""), lambda: None

            c_bare = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=bare_myshopify)
            with self.assertRaises(SecurityBlockedError):
                c_bare.get_json("https://brand.co.uk/products.json")

            # 5) DNS rebinding on hop 2 to 169.254.169.254 is blocked
            def rebind_hop(url, headers, timeout, pinned_targets=()):
                return 302, {"location": "https://rebind.myshopify.com/products.json"}, _reader(b""), lambda: None

            c_rebind = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=rebind_hop)
            with self.assertRaises(SecurityBlockedError):
                c_rebind.get_json("https://brand.co.uk/products.json")


class XxeCompressionAndRateLimitTests(unittest.TestCase):
    def test_blocks_xxe_doctype_and_entity_in_sitemap(self) -> None:
        fake_dns = lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731
        xxe_xml = (
            b'<?xml version="1.0"?>'
            b'<!DOCTYPE urlset [<!ENTITY xxe SYSTEM "file:///etc/passwd">]>'
            b"<urlset><url><loc>https://store.example.com/products/a</loc></url></urlset>"
        )

        def transport(url, headers, timeout, pinned_targets=()):
            if url.endswith("/robots.txt"):
                return 404, {}, _reader(b""), lambda: None
            if "/products.json" in url:
                return 404, {}, _reader(b""), lambda: None
            if url.endswith("/sitemap_products_1.xml"):
                return 200, {"content-type": "application/xml"}, _reader(xxe_xml), lambda: None
            return 404, {}, _reader(b""), lambda: None

        with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
            client = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=transport)
            res = extract_store_products(client, "https://store.example.com")
            self.assertEqual(res.status, "tier3_blocked")
            self.assertEqual(res.tier3_reason, "xxe_blocked")

    def test_decompression_bomb_capped_at_35mb(self) -> None:
        bomb = zlib.compress(b"A" * (36 * 1024 * 1024), level=9)
        buf = io.BytesIO(bomb)
        with self.assertRaises(PayloadTooLargeError):
            decompress_and_read_stream(buf.read, content_encoding="deflate")

    def test_rate_limiter_1rps_and_429_retries_then_tier3(self) -> None:
        now = [0.0]
        sleeps: list[float] = []

        def fake_clock() -> float:
            return now[0]

        def fake_sleep(dt: float) -> None:
            sleeps.append(dt)
            now[0] += dt

        limiter = PerHostRateLimiter(max_rps=1.0, clock=fake_clock, sleeper=fake_sleep)
        limiter.acquire("shop.example.com")
        limiter.acquire("shop.example.com")
        self.assertGreaterEqual(now[0], 1.0)

        fake_dns = lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731
        calls = [0]
        backoff_sleeps: list[float] = []

        def transport_429(url, headers, timeout, pinned_targets=()):
            if url.endswith("/robots.txt"):
                return 200, {}, _reader(b"User-agent: *\n"), lambda: None
            calls[0] += 1
            return 429, {"retry-after": "0.1"}, _reader(b""), lambda: None

        with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
            client = ShopifyHttpClient(
                rate_limiter=PerHostRateLimiter(max_rps=1000.0),
                sleeper=lambda dt: backoff_sleeps.append(dt),
                transport=transport_429,
            )
            res = extract_store_products(client, "https://shop.example.com")
            self.assertEqual(res.status, "tier3_blocked")
            self.assertEqual(res.tier3_reason, "rate_limited_429")
            # Initial attempt + MAX_429_RETRIES=2 => 3 total attempts
            self.assertEqual(calls[0], 3)
            self.assertEqual(backoff_sleeps, [0.1, 0.1])

    def test_merchant_optout_domain_halts_with_zero_network_calls(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            opt_file = Path(tmp) / "optout.txt"
            opt_file.write_text("# comment\nnoscrape.com\n", encoding="utf-8")

            def fail_if_called(*args, **kwargs):
                raise AssertionError("Opt-out domain must never perform network calls")

            client = ShopifyHttpClient(optout_path=opt_file, transport=fail_if_called)
            res = extract_store_products(client, "https://www.noscrape.com", optout_path=opt_file)
            self.assertEqual(res.status, "tier3_blocked")
            self.assertEqual(res.tier3_reason, "merchant_optout")
            self.assertLess(res.elapsed_secs, 2.0)

    def test_403_waf_never_falls_back_to_tier2(self) -> None:
        fake_dns = lambda h, p, f, s: [(socket.AF_INET, 1, 6, "", ("93.184.216.34", 443))]  # noqa: E731
        requested_urls: list[str] = []

        def transport_403(url, headers, timeout, pinned_targets=()):
            requested_urls.append(url)
            if url.endswith("/robots.txt"):
                return 200, {}, _reader(b"User-agent: *\n"), lambda: None
            if "/products.json" in url:
                return 403, {}, _reader(b"Forbidden"), lambda: None
            raise AssertionError(f"Tier-2 {url} must NOT be called after 403!")

        with patch.object(sec_mod, "DNS_RESOLVER", fake_dns):
            client = ShopifyHttpClient(rate_limiter=PerHostRateLimiter(max_rps=1000.0), transport=transport_403)
            res = extract_store_products(client, "https://waf.example.com")
            self.assertEqual(res.status, "tier3_blocked")
            self.assertEqual(res.tier3_reason, "waf_or_forbidden_403")
            self.assertFalse(any("sitemap" in u for u in requested_urls))


if __name__ == "__main__":
    unittest.main()
