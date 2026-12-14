#!/usr/bin/env python3
"""Security, SSRF public-IP pinning, redirect allowlisting, opt-out domain enforcement, and XXE guard."""

from __future__ import annotations

import importlib.resources
import ipaddress
from pathlib import Path
import re
import socket
from typing import Any
import urllib.parse

ResolvedTarget = tuple[int, int, int, tuple[Any, ...]]
DNS_RESOLVER: Any = None

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_OPTOUT_PATH = PROJECT_ROOT / "data" / "merchant_optout_domains.txt"

MAX_REDIRECT_HOPS = 3

_CCTLD_SECOND_LEVEL_LABELS: frozenset[str] = frozenset(
    {
        "ac",
        "biz",
        "co",
        "com",
        "edu",
        "go",
        "gov",
        "gr",
        "id",
        "info",
        "lg",
        "me",
        "mil",
        "ne",
        "net",
        "nic",
        "or",
        "org",
        "sch",
    }
)

_BLOCKED_HOST_SUFFIXES: tuple[str, ...] = (
    ".localhost",
    ".local",
    ".internal",
    ".arpa",
    ".localdomain",
)

_XXE_DECL_RE = re.compile(rb"<!\s*(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)
_XXE_TEXT_RE = re.compile(r"<!\s*(?:DOCTYPE|ENTITY)\b", re.IGNORECASE)


def contains_xxe_declaration(payload: bytes | str) -> bool:
    """Return True if XML payload contains <!DOCTYPE or <!ENTITY declarations (XXE defense)."""
    if isinstance(payload, bytes):
        return bool(_XXE_DECL_RE.search(payload))
    return bool(_XXE_TEXT_RE.search(payload))


def extract_registrable_domain(raw_url_or_host: str) -> str:
    """Extract lowercase registrable domain (handling ccTLDs like co.uk, com.vn)."""
    text = (raw_url_or_host or "").strip()
    if not text:
        return ""
    if "://" not in text:
        text = f"https://{text}"
    parsed = urllib.parse.urlparse(text)
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        return ""
    if host.startswith("www.") and len(host) > 4:
        host = host[4:]
    parts = [p for p in host.split(".") if p]
    if len(parts) >= 3 and len(parts[-1]) == 2 and parts[-2] in _CCTLD_SECOND_LEVEL_LABELS:
        return ".".join(parts[-3:])
    if len(parts) >= 2:
        return ".".join(parts[-2:])
    return host


def is_myshopify_subdomain(host: str) -> bool:
    """Return True iff host is strictly a subdomain of myshopify.com (*.myshopify.com)."""
    norm = (host or "").strip().lower().rstrip(".")
    if not norm or norm == "myshopify.com" or "\n" in norm or "\r" in norm:
        return False
    return norm.endswith(".myshopify.com") and len(norm) > len(".myshopify.com")


def load_optout_domains(optout_path: Path | None = None) -> frozenset[str]:
    """Load lowercase opt-out domains from data/merchant_optout_domains.txt (or packaged src fallback)."""
    if optout_path is not None:
        if not optout_path.is_file():
            return frozenset()
        raw_text = optout_path.read_text(encoding="utf-8", errors="replace")
    elif DEFAULT_OPTOUT_PATH.is_file():
        raw_text = DEFAULT_OPTOUT_PATH.read_text(encoding="utf-8", errors="replace")
    else:
        packaged = Path(__file__).resolve().with_name("merchant_optout_domains.txt")
        if packaged.is_file():
            raw_text = packaged.read_text(encoding="utf-8", errors="replace")
        else:
            try:
                res = importlib.resources.files("src").joinpath("merchant_optout_domains.txt")
                raw_text = res.read_text(encoding="utf-8", errors="replace")
            except (FileNotFoundError, ModuleNotFoundError, OSError):
                return frozenset()

    domains: set[str] = set()
    for raw_line in raw_text.splitlines():
        line = raw_line.split("#", 1)[0].strip().lower().rstrip(".")
        if not line:
            continue
        if "://" in line:
            line = (urllib.parse.urlparse(line).hostname or "").strip().lower().rstrip(".")
        if line:
            domains.add(line)
    return frozenset(domains)


def is_domain_opted_out(url_or_host: str, *, optout_path: Path | None = None) -> bool:
    """Return True if host or its registrable/parent domain is listed in merchant_optout_domains.txt."""
    raw = (url_or_host or "").strip()
    if not raw:
        return False
    parsed = urllib.parse.urlparse(raw if "://" in raw else f"https://{raw}")
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        return False
    optouts = load_optout_domains(optout_path)
    if not optouts:
        return False
    host_no_www = host[4:] if host.startswith("www.") and len(host) > 4 else host
    for entry in optouts:
        entry_no_www = entry[4:] if entry.startswith("www.") and len(entry) > 4 else entry
        if host == entry or host.endswith("." + entry):
            return True
        if host_no_www == entry_no_www or host_no_www.endswith("." + entry_no_www):
            return True
    return False


def _is_global_public_ip(ip_obj: ipaddress.IPv4Address | ipaddress.IPv6Address) -> bool:
    """Return True iff IP is globally routable public unicast (blocking loopback/private/CGNAT/link-local/mapped)."""
    if isinstance(ip_obj, ipaddress.IPv6Address):
        if ip_obj.ipv4_mapped is not None and not _is_global_public_ip(ip_obj.ipv4_mapped):
            return False
        if ip_obj.sixtofour is not None and not _is_global_public_ip(ip_obj.sixtofour):
            return False
        if ip_obj.teredo is not None:
            for peer in ip_obj.teredo:
                if not _is_global_public_ip(peer):
                    return False
    return bool(
        ip_obj.is_global
        and not ip_obj.is_multicast
        and not ip_obj.is_private
        and not ip_obj.is_loopback
        and not ip_obj.is_link_local
        and not ip_obj.is_reserved
        and not ip_obj.is_unspecified
    )


def normalize_store_url(raw_url: str) -> str:
    """Normalize a Shopify storefront input into canonical https://host URL without path/query noise.

    Rejects unsafe schemes (file:/gopher:/ftp:/http:/javascript:/data:) and embedded credentials.
    """
    cleaned = (raw_url or "").strip()
    if not cleaned:
        raise ValueError("Empty storeUrl")
    if any(ch.isspace() for ch in cleaned):
        raise ValueError(f"Invalid storeUrl containing whitespace: {raw_url!r}")

    if "://" in cleaned:
        parsed = urllib.parse.urlparse(cleaned)
        scheme = (parsed.scheme or "").lower()
        if scheme != "https":
            raise ValueError(f"Blocked non-HTTPS scheme {scheme!r} in storeUrl: {raw_url!r}")
    else:
        # Reject scheme-like prefixes without '://' such as 'file:/etc/passwd' or 'gopher:127.0.0.1'
        prefix_match = re.match(r"^([A-Za-z][A-Za-z0-9+.-]*):", cleaned)
        if prefix_match:
            raise ValueError(f"Blocked URL scheme {prefix_match.group(1)!r} in storeUrl: {raw_url!r}")
        parsed = urllib.parse.urlparse(f"https://{cleaned}")

    if parsed.username is not None or parsed.password is not None:
        raise ValueError("Embedded URL credentials are forbidden")
    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host or "\n" in host or "\r" in host:
        raise ValueError(f"Missing or invalid hostname in storeUrl: {raw_url!r}")
    try:
        explicit_port = parsed.port
    except ValueError as exc:
        raise ValueError(f"Invalid port in storeUrl: {exc}") from exc
    if explicit_port is not None and explicit_port != 443:
        raise ValueError(f"Non-443 port {explicit_port} is blocked")
    return f"https://{host}"


def _resolve_and_pin_host(host: str, port: int = 443) -> tuple[bool, str, tuple[ResolvedTarget, ...]]:
    norm = (host or "").strip().lower().rstrip(".")
    if not norm or "\n" in norm or "\r" in norm:
        return False, "Missing hostname", ()
    if norm == "localhost" or any(norm.endswith(sfx) for sfx in _BLOCKED_HOST_SUFFIXES):
        return False, f"Blocked internal/local hostname: {norm!r}", ()

    stripped_ip = norm.strip("[]").split("%")[0]
    try:
        lit_ip = ipaddress.ip_address(stripped_ip)
    except ValueError:
        lit_ip = None
    if lit_ip is not None and not _is_global_public_ip(lit_ip):
        return False, f"Blocked non-global literal IP {stripped_ip}", ()

    try:
        infos = (DNS_RESOLVER or socket.getaddrinfo)(norm, port, 0, socket.SOCK_STREAM)
    except Exception as exc:
        return False, f"DNS resolution failed for {norm}: {exc}", ()

    if not infos:
        return False, f"DNS resolution returned no addresses for {norm}", ()

    validated: list[ResolvedTarget] = []
    seen: set[tuple[int, str, int]] = set()
    for family, socktype, proto, _, sockaddr in infos:
        ip_str = str(sockaddr[0]).split("%")[0]
        try:
            ip_obj = ipaddress.ip_address(ip_str)
        except ValueError:
            return False, f"Invalid resolved IP: {ip_str}", ()
        if not _is_global_public_ip(ip_obj):
            return False, f"Blocked non-public IP {ip_str} for {norm}", ()
        dedup_key = (family, ip_str, int(sockaddr[1]) if len(sockaddr) > 1 else port)
        if dedup_key not in seen:
            seen.add(dedup_key)
            validated.append((family, socktype, proto, sockaddr))

    validated.sort(key=lambda item: 0 if item[0] == socket.AF_INET else 1)
    return True, "", tuple(validated)


def validate_and_resolve_shopify_url(
    url: str,
    *,
    optout_path: Path | None = None,
) -> tuple[bool, str, tuple[ResolvedTarget, ...]]:
    """Enforce HTTPS (port 443), opt-out list, and DNS public-IP resolution (SSRF-safe)."""
    try:
        parsed = urllib.parse.urlparse(url)
    except Exception as exc:
        return False, f"Invalid URL: {exc}", ()

    if parsed.scheme.lower() != "https":
        return False, f"Only HTTPS is permitted, got scheme={parsed.scheme!r}", ()
    if parsed.username is not None or parsed.password is not None:
        return False, "Embedded URL credentials are forbidden", ()

    host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not host:
        return False, "URL missing hostname", ()

    if is_domain_opted_out(host, optout_path=optout_path):
        return False, f"Domain {host!r} is in merchant opt-out list", ()

    try:
        explicit_port = parsed.port
    except ValueError as exc:
        return False, f"Invalid port: {exc}", ()
    port = explicit_port if explicit_port is not None else 443
    if port != 443:
        return False, f"Non-443 port {port} blocked", ()

    return _resolve_and_pin_host(host, port)


def validate_redirect_hop(
    initial_host: str,
    current_url: str,
    location: str,
    *,
    optout_path: Path | None = None,
) -> tuple[bool, str, str, tuple[ResolvedTarget, ...]]:
    """Validate and re-pin a redirect target: same registrable domain or *.myshopify.com, HTTPS, public IP."""
    loc = (location or "").strip()
    if not loc:
        return False, "Empty Location header on redirect", "", ()
    next_url = urllib.parse.urljoin(current_url, loc)
    try:
        parsed = urllib.parse.urlparse(next_url)
    except Exception as exc:
        return False, f"Invalid redirect URL: {exc}", next_url, ()

    if parsed.scheme.lower() != "https":
        return False, f"Redirect to non-HTTPS scheme {parsed.scheme!r} blocked", next_url, ()
    if parsed.username is not None or parsed.password is not None:
        return False, "Redirect with embedded credentials blocked", next_url, ()

    target_host = (parsed.hostname or "").strip().lower().rstrip(".")
    if not target_host:
        return False, "Redirect target missing hostname", next_url, ()

    init_reg = extract_registrable_domain(initial_host)
    target_reg = extract_registrable_domain(target_host)
    if target_reg != init_reg and not is_myshopify_subdomain(target_host):
        return (
            False,
            f"Redirect cross-domain target {target_host!r} not same registrable domain ({init_reg!r}) or *.myshopify.com",
            next_url,
            (),
        )

    ok, reason, pinned = validate_and_resolve_shopify_url(next_url, optout_path=optout_path)
    if not ok:
        return False, reason, next_url, ()
    return True, "", next_url, pinned
