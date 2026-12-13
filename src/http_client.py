#!/usr/bin/env python3
"""Polite, SSRF-pinned, 3-hop redirect-safe HTTP client with 1 req/s/host limiter & 35MB decompression cap."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import http.client
import inspect
import json
from pathlib import Path
import re
import socket
import ssl
import threading
import time
from typing import Any
import urllib.parse
import zlib

from .security import (
    MAX_REDIRECT_HOPS,
    ResolvedTarget,
    is_domain_opted_out,
    validate_and_resolve_shopify_url,
    validate_redirect_hop,
)

try:
    import certifi  # type: ignore[import-not-found]

    _SSL_CTX = ssl.create_default_context(cafile=certifi.where())
except Exception:
    _SSL_CTX = ssl.create_default_context()

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36 (AureliaShopifyMonitor/1.0)"
)

MAX_REQUESTS_PER_SEC_PER_HOST = 1.0
MAX_DECOMPRESSED_BYTES = 35 * 1024 * 1024  # 35 MB hard decompressed ceiling
MAX_COMPRESSED_BYTES = 35 * 1024 * 1024    # 35 MB wire ceiling
STREAM_CHUNK_BYTES = 64 * 1024             # 64 KB chunks
MAX_RETRY_AFTER_SECS = 30.0  # absolute ceiling for a single honoured Retry-After (never exceeded)
MAX_429_RETRIES = 2
# Total time a single request may sleep on 429/503+Retry-After. Keeps the Tier-3 halt well under ~2s of
# deliberate sleeping: a Retry-After that does not fit in the remaining budget halts immediately instead of waiting.
MAX_429_SLEEP_BUDGET_SECS = 1.9


class ShopifyHttpError(RuntimeError):
    """Base HTTP/transport error for Shopify requests."""

    def __init__(self, message: str, *, status: int = 0, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


class SecurityBlockedError(ShopifyHttpError):
    """Raised when SSRF, unsafe scheme, opt-out domain, XXE, or illegal redirect is blocked."""


class PayloadTooLargeError(ShopifyHttpError):
    """Raised mid-stream if compressed or decompressed response exceeds 35MB."""


class WAFBlockedError(ShopifyHttpError):
    """Raised when store returns HTTP 403/WAF block or Shopify password challenge."""


class RateLimitedError(ShopifyHttpError):
    """Raised when HTTP 429 persists after MAX_429_RETRIES or excessive Retry-After."""


@dataclass(frozen=True)
class HttpResponse:
    """Decoded streaming HTTP response."""

    status: int
    headers: dict[str, str]
    final_url: str
    body: bytes
    compressed_bytes: int
    decompressed_bytes: int


@dataclass(frozen=True)
class HttpJsonResponse:
    """Decoded JSON HTTP response with streaming size telemetry."""

    status: int
    headers: dict[str, str]
    final_url: str
    data: Any
    compressed_bytes: int
    decompressed_bytes: int


def parse_retry_after(raw_value: str | None, *, now_epoch: float | None = None) -> float | None:
    """Parse HTTP Retry-After header (delta-seconds or RFC 7231 HTTP-date)."""
    if not raw_value:
        return None
    text = raw_value.strip()
    if not text:
        return None
    if re.fullmatch(r"\d+(?:\.\d+)?", text):
        return max(0.0, float(text))
    try:
        dt = parsedate_to_datetime(text)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        now_ts = now_epoch if now_epoch is not None else time.time()
        return max(0.0, dt.timestamp() - now_ts)
    except Exception:
        return None


class PerHostRateLimiter:
    """Thread-safe strict <= 1 req/s/host rate limiter with shared Retry-After backoff propagation."""

    def __init__(
        self,
        max_rps: float = MAX_REQUESTS_PER_SEC_PER_HOST,
        *,
        clock: Callable[[], float] | None = None,
        sleeper: Callable[[float], None] | None = None,
    ) -> None:
        if max_rps <= 0:
            raise ValueError("max_rps must be positive")
        # Slight safety margin (+1%) guarantees <= 1 request start per 1.000s window.
        self._min_interval = (1.0 / max_rps) * 1.01
        self._clock = clock or time.monotonic
        self._sleeper = sleeper or time.sleep
        self._lock = threading.Lock()
        self._next_allowed: dict[str, float] = {}

    def acquire(self, host: str) -> float:
        """Wait until `host` is eligible for a request; returns seconds slept."""
        slept = 0.0
        norm_host = (host or "").strip().lower()
        while True:
            with self._lock:
                now = self._clock()
                ready_at = self._next_allowed.get(norm_host, now)
                if now >= ready_at:
                    self._next_allowed[norm_host] = now + self._min_interval
                    return slept
                wait_for = ready_at - now
            self._sleeper(wait_for)
            slept += wait_for

    def apply_backoff(self, host: str, delay_seconds: float) -> None:
        """Push back `next_allowed` for all threads targeting `host` (e.g. after 429 Retry-After)."""
        if delay_seconds <= 0:
            return
        norm_host = (host or "").strip().lower()
        with self._lock:
            now = self._clock()
            target = now + delay_seconds
            current = self._next_allowed.get(norm_host, 0.0)
            if target > current:
                self._next_allowed[norm_host] = target


def _connect_pinned(targets: tuple[ResolvedTarget, ...], timeout: float) -> socket.socket:
    last_err: OSError | None = None
    for af, socktype, proto, sockaddr in targets:
        sock: socket.socket | None = None
        try:
            sock = socket.socket(af, socktype, proto)
            sock.settimeout(timeout)
            sock.connect(sockaddr)
            return sock
        except OSError as exc:
            last_err = exc
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
    if last_err is not None:
        raise last_err
    raise OSError("No validated public IP targets available")


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPSConnection pinned to SSRF-validated IP targets with SNI + certifi SSL context."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        pinned_targets: tuple[ResolvedTarget, ...],
        timeout: float,
    ) -> None:
        super().__init__(host, port=port, timeout=timeout, context=_SSL_CTX)
        self._pinned_targets = pinned_targets

    def connect(self) -> None:
        raw_sock = _connect_pinned(self._pinned_targets, float(self.timeout or 20.0))
        try:
            raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        self.sock = self._context.wrap_socket(raw_sock, server_hostname=self.host)


def decompress_and_read_stream(
    read_chunk: Callable[[int], bytes],
    *,
    content_encoding: str,
    max_decompressed_bytes: int = MAX_DECOMPRESSED_BYTES,
    max_compressed_bytes: int = MAX_COMPRESSED_BYTES,
) -> tuple[bytes, int, int]:
    """Stream-read and decompress response body via zlib.decompressobj with strict 35MB ceiling."""
    enc = (content_encoding or "").strip().lower()
    decomp: Any = None
    if enc == "gzip":
        decomp = zlib.decompressobj(16 + zlib.MAX_WBITS)
    elif enc == "deflate":
        decomp = zlib.decompressobj(zlib.MAX_WBITS)

    chunks: list[bytes] = []
    compressed_total = 0
    decompressed_total = 0

    while True:
        chunk = read_chunk(STREAM_CHUNK_BYTES)
        if not chunk:
            break
        compressed_total += len(chunk)
        if compressed_total > max_compressed_bytes:
            raise PayloadTooLargeError(
                f"Compressed stream exceeded {max_compressed_bytes} byte cap",
                status=413,
            )

        if decomp is None:
            remaining = max_decompressed_bytes - decompressed_total
            if len(chunk) > remaining:
                raise PayloadTooLargeError(
                    f"Response body exceeded {max_decompressed_bytes} byte cap",
                    status=413,
                )
            chunks.append(chunk)
            decompressed_total += len(chunk)
        else:
            remaining = max_decompressed_bytes - decompressed_total
            if remaining <= 0:
                raise PayloadTooLargeError(
                    f"Decompressed payload exceeded {max_decompressed_bytes} byte cap",
                    status=413,
                )
            try:
                out = decomp.decompress(chunk, remaining)
            except zlib.error:
                if enc == "deflate" and compressed_total == len(chunk):
                    decomp = zlib.decompressobj(-zlib.MAX_WBITS)
                    out = decomp.decompress(chunk, remaining)
                else:
                    raise
            if out:
                chunks.append(out)
                decompressed_total += len(out)
            if decomp.unconsumed_tail:
                raise PayloadTooLargeError(
                    f"Decompressed payload exceeded {max_decompressed_bytes} byte cap",
                    status=413,
                )

    if decomp is not None:
        remaining = max_decompressed_bytes - decompressed_total
        tail = decomp.flush(remaining) if remaining > 0 else b""
        if tail:
            chunks.append(tail)
            decompressed_total += len(tail)
        if decompressed_total > max_decompressed_bytes:
            raise PayloadTooLargeError(
                f"Decompressed payload exceeded {max_decompressed_bytes} byte cap",
                status=413,
            )

    raw_payload = b"".join(chunks)
    chunks.clear()
    del chunks
    return raw_payload, compressed_total, decompressed_total


class ShopifyHttpClient:
    """SSRF-pinned, 3-hop validated-redirect, rate-limited HTTP client for Shopify storefronts."""

    def __init__(
        self,
        *,
        rate_limiter: PerHostRateLimiter | None = None,
        timeout: float = 20.0,
        user_agent: str = USER_AGENT,
        sleeper: Callable[[float], None] | None = None,
        optout_path: Path | None = None,
        transport: Callable[..., tuple[int, dict[str, str], Callable[[int], bytes], Callable[[], None]]] | None = None,
    ) -> None:
        self.rate_limiter = rate_limiter or PerHostRateLimiter()
        self.timeout = timeout
        self.user_agent = user_agent
        self._sleeper = sleeper or time.sleep
        self._optout_path = optout_path
        self._transport = transport

    @staticmethod
    def _transport_supports_kwarg(fn: Callable[..., Any], kwarg_name: str) -> bool:
        try:
            sig = inspect.signature(fn)
        except (TypeError, ValueError):
            return False
        for name, param in sig.parameters.items():
            if name == kwarg_name or param.kind == inspect.Parameter.VAR_KEYWORD:
                return True
        return False

    def _open_pinned_connection(
        self,
        url: str,
        headers: dict[str, str],
        timeout: float,
        *,
        pinned_targets: tuple[ResolvedTarget, ...],
        method: str = "GET",
    ) -> tuple[int, dict[str, str], Callable[[int], bytes], Callable[[], None]]:
        parsed = urllib.parse.urlparse(url)
        host = (parsed.hostname or "").strip().lower()
        path_query = (parsed.path or "/") + (f"?{parsed.query}" if parsed.query else "")
        conn = _PinnedHTTPSConnection(host, 443, pinned_targets=pinned_targets, timeout=timeout)
        try:
            conn.request(method, path_query, body=None, headers=headers)
            resp = conn.getresponse()
        except Exception:
            conn.close()
            raise
        resp_headers = {k.lower(): v for k, v in resp.getheaders()}
        return int(resp.status), resp_headers, resp.read, conn.close

    def _call_hop(
        self,
        url: str,
        req_headers: dict[str, str],
        pinned_targets: tuple[ResolvedTarget, ...],
    ) -> tuple[int, dict[str, str], Callable[[int], bytes], Callable[[], None]]:
        if self._transport is None:
            return self._open_pinned_connection(
                url,
                req_headers,
                self.timeout,
                pinned_targets=pinned_targets,
                method="GET",
            )
        kwargs: dict[str, Any] = {}
        if self._transport_supports_kwarg(self._transport, "pinned_targets"):
            kwargs["pinned_targets"] = pinned_targets
        if self._transport_supports_kwarg(self._transport, "method"):
            kwargs["method"] = "GET"
        if kwargs:
            return self._transport(url, req_headers, self.timeout, **kwargs)
        return self._transport(url, req_headers, self.timeout)

    def get_bytes(
        self,
        url: str,
        *,
        accept: str = "application/json,text/plain,application/xml,text/html;q=0.8,*/*;q=0.5",
        accept_404: bool = False,
    ) -> HttpResponse:
        """Fetch URL with SSRF IP pinning, <= 3 validated redirects, 1 req/s/host, 429 retry, and 35MB cap."""
        if is_domain_opted_out(url, optout_path=self._optout_path):
            raise SecurityBlockedError(f"Merchant opt-out domain blocked: {url}", status=0)

        ok, reason, pinned = validate_and_resolve_shopify_url(url, optout_path=self._optout_path)
        if not ok:
            raise SecurityBlockedError(f"SSRF/URL blocked for {url}: {reason}", status=0)

        initial_parsed = urllib.parse.urlparse(url)
        initial_host = (initial_parsed.hostname or "").strip().lower()

        req_headers = {
            "User-Agent": self.user_agent,
            "Accept": accept,
            "Accept-Encoding": "gzip, deflate",
            "Connection": "close",
        }

        current_url = url
        current_pinned = pinned
        redirects_used = 0
        retry_429_count = 0
        slept_429_secs = 0.0
        transient_err_count = 0

        while True:
            cur_host = (urllib.parse.urlparse(current_url).hostname or "").strip().lower()
            self.rate_limiter.acquire(cur_host)
            close_fn: Callable[[], None] = lambda: None
            try:
                status, resp_headers, read_chunk, close_fn = self._call_hop(
                    current_url,
                    req_headers,
                    current_pinned,
                )

                if status in (301, 302, 303, 307, 308):
                    if redirects_used >= MAX_REDIRECT_HOPS:
                        raise SecurityBlockedError(
                            f"Exceeded max redirect hops ({MAX_REDIRECT_HOPS}) starting from {url}",
                            status=status,
                        )
                    loc = resp_headers.get("location", "")
                    hop_ok, hop_reason, next_url, next_pinned = validate_redirect_hop(
                        initial_host,
                        current_url,
                        loc,
                        optout_path=self._optout_path,
                    )
                    if not hop_ok:
                        raise SecurityBlockedError(f"Blocked redirect from {current_url}: {hop_reason}", status=status)
                    redirects_used += 1
                    current_url = next_url
                    current_pinned = next_pinned
                    continue

                if status == 429 or (status == 503 and "retry-after" in resp_headers):
                    retry_after = parse_retry_after(resp_headers.get("retry-after"))
                    delay = (
                        retry_after
                        if retry_after is not None
                        else min(0.5 * (retry_429_count + 1), MAX_RETRY_AFTER_SECS)
                    )
                    if (
                        delay > MAX_RETRY_AFTER_SECS
                        or retry_429_count >= MAX_429_RETRIES
                        or slept_429_secs + delay > MAX_429_SLEEP_BUDGET_SECS
                    ):
                        raise RateLimitedError(
                            f"Rate limited by {cur_host} after {retry_429_count} retries (HTTP {status}, Retry-After={delay:.1f}s)",
                            status=status,
                            retry_after=delay,
                        )
                    retry_429_count += 1
                    slept_429_secs += delay
                    self.rate_limiter.apply_backoff(cur_host, delay)
                    self._sleeper(delay)
                    continue

                if status == 403:
                    raise WAFBlockedError(f"HTTP 403 / WAF blocked from {cur_host}", status=403)

                if status == 404 and accept_404:
                    return HttpResponse(
                        status=404,
                        headers=resp_headers,
                        final_url=current_url,
                        body=b"",
                        compressed_bytes=0,
                        decompressed_bytes=0,
                    )

                raw_payload, comp_bytes, decomp_bytes = decompress_and_read_stream(
                    read_chunk,
                    content_encoding=resp_headers.get("content-encoding", ""),
                )

                if status >= 400:
                    snippet = raw_payload[:240].decode("utf-8", errors="replace")
                    del raw_payload
                    raise ShopifyHttpError(f"HTTP {status} from {cur_host}: {snippet}", status=status)

                return HttpResponse(
                    status=status,
                    headers=resp_headers,
                    final_url=current_url,
                    body=raw_payload,
                    compressed_bytes=comp_bytes,
                    decompressed_bytes=decomp_bytes,
                )
            except (SecurityBlockedError, PayloadTooLargeError, WAFBlockedError, RateLimitedError):
                raise
            except ShopifyHttpError as exc:
                if exc.status in (400, 401, 403, 404, 410, 429):
                    raise
                transient_err_count += 1
                if transient_err_count > MAX_429_RETRIES:
                    raise
                self._sleeper(0.5 * transient_err_count)
            except (OSError, TimeoutError, ssl.SSLError, http.client.HTTPException) as exc:
                transient_err_count += 1
                if transient_err_count > MAX_429_RETRIES:
                    raise ShopifyHttpError(f"Network error from {cur_host}: {exc}", status=0) from exc
                self._sleeper(0.5 * transient_err_count)
            finally:
                try:
                    close_fn()
                except Exception:
                    pass

    def get_json(
        self,
        url: str,
        *,
        accept_404: bool = False,
        process_fn: Callable[[Any], Any] | None = None,
    ) -> HttpJsonResponse:
        """Fetch JSON endpoint; when process_fn is given, immediately deletes parsed payload after transformation."""
        resp = self.get_bytes(url, accept="application/json", accept_404=accept_404)
        final_url = resp.final_url
        resp_headers = resp.headers
        comp_bytes = resp.compressed_bytes
        decomp_bytes = resp.decompressed_bytes
        if resp.status == 404 and accept_404:
            return HttpJsonResponse(
                status=404,
                headers=resp_headers,
                final_url=final_url,
                data=None,
                compressed_bytes=0,
                decompressed_bytes=0,
            )
        try:
            parsed = json.loads(resp.body)
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ShopifyHttpError(f"Invalid JSON from {final_url}: {exc}", status=resp.status) from exc
        finally:
            del resp

        if process_fn is not None:
            result_data = process_fn(parsed)
            del parsed
        else:
            result_data = parsed

        return HttpJsonResponse(
            status=200,
            headers=resp_headers,
            final_url=final_url,
            data=result_data,
            compressed_bytes=comp_bytes,
            decompressed_bytes=decomp_bytes,
        )
