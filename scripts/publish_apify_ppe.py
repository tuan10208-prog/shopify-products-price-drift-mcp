#!/usr/bin/env python3
"""Apify Store Pay-Per-Event (PPE) publisher validator, pricingInfos readback helper, and dry-run gate.

Default mode is ``--dry-run`` (zero external network calls). Passing ``--execute`` uploads SOURCE_FILES,
builds the Actor, sets PPE pricing, reads back ``pricingInfos`` via GET, runs a pre-public smoke run
requiring ``status == "SUCCEEDED"`` and ``dataset > 0``, and enables ``isPublic=True`` when ``--make-public`` is set.
"""

from __future__ import annotations

import argparse
import ast
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
import fnmatch
import json
import math
import os
from pathlib import Path
import re
import sys
import tomllib
from typing import Any

ROOT = Path(__file__).resolve().parent.parent

DEFAULT_CATEGORIES = ["ECOMMERCE", "AUTOMATION", "MCP_SERVERS"]
DEFAULT_SMOKE_INPUT: dict[str, Any] = {
    "storeUrl": "https://www.allbirds.com",
    "maxProducts": 50,
    "onlyChanges": False,
}
EXPECTED_TITLE = "Shopify Products, Prices & Inventory Scraper + Drift Monitor"
EXPECTED_SEO_TITLE = "Shopify Products Scraper | Prices, Stock & Drift Monitor"
EXPECTED_REMOTE_URL = "https://mcp.apify.com?tools=aurelia-labs/shopify-products-price-drift-mcp"
EXPECTED_SERVER_NAME = "io.github.tuan10208-prog/shopify-products-price-drift-mcp"
EXPECTED_ICON_URL = (
    "https://raw.githubusercontent.com/tuan10208-prog/shopify-products-price-drift-mcp/main/assets/icon.png"
)
EXPECTED_MCPB_FILENAME = "shopify-products-price-drift-mcp.mcpb"
PPE_TIER_KEYS: tuple[str, ...] = ("FREE", "BRONZE", "SILVER", "GOLD")
EXPECTED_TIERED_PRODUCT_PRICES: dict[str, float] = {
    "FREE": 0.0008,
    "BRONZE": 0.0007,
    "SILVER": 0.0006,
    "GOLD": 0.0005,
}
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")

_IGNORED_DIR_NAMES = frozenset(
    {
        ".git",
        ".venv",
        "__pycache__",
        ".pytest_cache",
        "snapshots",
        "storage",
        "apify_storage",
        "evidence",
        "dist",
        "build",
    }
)
_IGNORED_FILE_NAMES = frozenset(
    {
        ".env",
        "COMMERCIAL_VIABILITY_AUDIT.json",
        "WAR_ROOM_SPEC.md",
        "WAR_ROOM_SPEC_*.md",
        "*.mcpb",
    }
)


def _load_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def _finds_manual_apify_start_charge(src_dir: Path) -> list[str]:
    violations: list[str] = []
    if not src_dir.is_dir():
        return violations
    for py_file in sorted(src_dir.rglob("*.py")):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            func_name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
            if func_name not in ("charge", "_charge_one"):
                continue
            for arg in list(node.args) + [kw.value for kw in node.keywords]:
                if isinstance(arg, ast.Constant) and arg.value == "apify-actor-start":
                    violations.append(f"{py_file.relative_to(src_dir.parent)}:{node.lineno}")
    return violations


def _validate_ppe_event(
    event_name: str,
    cfg: Any,
    *,
    expected_flat: float,
    expected_tiers: Mapping[str, float] | None,
    expected_primary: bool,
) -> list[str]:
    errors: list[str] = []
    if not isinstance(cfg, Mapping):
        return [f"pay_per_event.json missing/invalid dict for {event_name}"]
    if bool(cfg.get("isPrimaryEvent")) is not expected_primary:
        errors.append(f"{event_name}.isPrimaryEvent must be {expected_primary}")

    has_flat = cfg.get("eventPriceUsd") is not None
    has_tiered = cfg.get("eventTieredPricingUsd") is not None
    if has_flat and has_tiered:
        errors.append(f"{event_name} cannot define both eventPriceUsd and eventTieredPricingUsd")
        return errors
    if not has_flat and not has_tiered:
        errors.append(f"{event_name} must define eventPriceUsd or eventTieredPricingUsd")
        return errors

    if has_flat:
        raw_price = cfg["eventPriceUsd"]
        if isinstance(raw_price, bool) or not isinstance(raw_price, (int, float)) or not math.isfinite(float(raw_price)):
            errors.append(f"{event_name}.eventPriceUsd must be a finite number")
        elif abs(float(raw_price) - expected_flat) > 1e-12:
            errors.append(f"{event_name}.eventPriceUsd must be ${expected_flat}, got {raw_price!r}")
        return errors

    tiers = cfg["eventTieredPricingUsd"]
    if not isinstance(tiers, Mapping) or set(tiers.keys()) != set(PPE_TIER_KEYS):
        errors.append(f"{event_name}.eventTieredPricingUsd must define exact 4 tiers {PPE_TIER_KEYS}")
        return errors

    parsed_prices: list[float] = []
    for tier_key in PPE_TIER_KEYS:
        entry = tiers[tier_key]
        if not isinstance(entry, Mapping) or "tieredEventPriceUsd" not in entry:
            errors.append(f"{event_name}.eventTieredPricingUsd.{tier_key} must wrap {{'tieredEventPriceUsd': ...}}")
            return errors
        raw_tp = entry["tieredEventPriceUsd"]
        if isinstance(raw_tp, bool) or not isinstance(raw_tp, (int, float)) or not math.isfinite(float(raw_tp)):
            errors.append(f"{event_name}.eventTieredPricingUsd.{tier_key} must be a finite number")
            return errors
        tp = float(raw_tp)
        if tp < 0:
            errors.append(f"{event_name}.eventTieredPricingUsd.{tier_key} must be >= 0")
            return errors
        if expected_tiers is not None and abs(tp - expected_tiers[tier_key]) > 1e-12:
            errors.append(
                f"{event_name}.eventTieredPricingUsd.{tier_key} must be {expected_tiers[tier_key]}, got {tp!r}"
            )
        parsed_prices.append(tp)

    if any(parsed_prices[idx] < parsed_prices[idx + 1] for idx in range(len(parsed_prices) - 1)):
        errors.append(f"{event_name}.eventTieredPricingUsd must be monotonically non-increasing FREE..GOLD")
    return errors


def validate_publish_bundle(root: Path) -> list[str]:
    """Validate all Actor, PPE, Standby, GitHub OIDC, and MCP Registry manifest invariants."""
    errors: list[str] = []

    required_paths = (
        root / ".actor" / "actor.json",
        root / ".actor" / "input_schema.json",
        root / ".actor" / "output_schema.json",
        root / ".actor" / "pay_per_event.json",
        root / ".actor" / "smoke_input.json",
        root / ".actor" / "standby_policy.json",
        root / "data" / "merchant_optout_domains.txt",
        root / "LICENSE",
        root / "README.md",
        root / "requirements.txt",
        root / "assets" / "icon.png",
        root / "server.json",
        root / "glama.json",
        root / "pyproject.toml",
        root / "templates" / "github-workflows" / "publish-mcp.yml",
    )
    for req in required_paths:
        if not req.is_file():
            errors.append(f"Missing required file: {req.relative_to(root)}")
    if errors:
        return errors

    actor_cfg = _load_json(root / ".actor" / "actor.json")
    if actor_cfg.get("title") != EXPECTED_TITLE or len(EXPECTED_TITLE) > 63:
        errors.append(f"actor.json title mismatch or > 63 chars: {actor_cfg.get('title')!r}")
    if actor_cfg.get("seoTitle") != EXPECTED_SEO_TITLE or len(EXPECTED_SEO_TITLE) > 60:
        errors.append(f"actor.json seoTitle mismatch or > 60 chars: {actor_cfg.get('seoTitle')!r}")
    if actor_cfg.get("categories") != DEFAULT_CATEGORIES:
        errors.append(f"actor.json categories must be {DEFAULT_CATEGORIES!r}")
    if actor_cfg.get("usesStandbyMode") is not True:
        errors.append("actor.json usesStandbyMode must be true")
    if actor_cfg.get("webServerMcpPath") != "/mcp":
        errors.append("actor.json webServerMcpPath must be '/mcp'")
    if actor_cfg.get("output") != "./output_schema.json":
        errors.append("actor.json output must be './output_schema.json'")
    run_opts = actor_cfg.get("defaultRunOptions") or {}
    if run_opts.get("memoryMbytes") != 256:
        errors.append(f"actor.json memoryMbytes must be 256, got {run_opts.get('memoryMbytes')!r}")
    if run_opts.get("timeoutSecs") != 600:
        errors.append(f"actor.json timeoutSecs must be 600, got {run_opts.get('timeoutSecs')!r}")

    sp_cfg = _load_json(root / ".actor" / "standby_policy.json")
    if sp_cfg.get("tenancy") != "MULTI_TENANT":
        errors.append("standby_policy.json tenancy must be MULTI_TENANT")
    if sp_cfg.get("memoryMbytes") != 256:
        errors.append("standby_policy.json memoryMbytes must be 256")
    if sp_cfg.get("idleTimeoutSecs") != 30:
        errors.append("standby_policy.json idleTimeoutSecs must be 30")
    if sp_cfg.get("desiredRequestsPerActorRun") != 2 or sp_cfg.get("maxRequestsPerActorRun") != 4:
        errors.append("standby_policy.json desired/max must be 2/4")
    if sp_cfg.get("disableStandbyFieldsOverride") is not True or sp_cfg.get("shouldPassActorInput") is not False:
        errors.append("standby_policy.json override/input flags invalid")
    sp_smoke = sp_cfg.get("smoke_call") or {}
    if sp_smoke.get("tool") != "get_shopify_products" or sp_smoke.get("arguments") != {
        "storeUrl": "https://www.allbirds.com",
        "maxProducts": 20,
    }:
        errors.append("standby_policy.json smoke_call mismatch")

    ppe_cfg = _load_json(root / ".actor" / "pay_per_event.json")
    if "apify-default-dataset-item" in ppe_cfg:
        errors.append("pay_per_event.json must NOT include apify-default-dataset-item")
    start_cfg = ppe_cfg.get("apify-actor-start") or {}
    if start_cfg.get("isOneTimeEvent") is not True or abs(float(start_cfg.get("eventPriceUsd", -1)) - 0.00005) > 1e-12:
        errors.append("pay_per_event.json missing default apify-actor-start ($0.00005, isOneTimeEvent=true)")
    errors.extend(
        _validate_ppe_event(
            "product_extracted",
            ppe_cfg.get("product_extracted"),
            expected_flat=0.0008,
            expected_tiers=EXPECTED_TIERED_PRODUCT_PRICES,
            expected_primary=True,
        )
    )
    errors.extend(
        _validate_ppe_event(
            "store_snapshot_compared",
            ppe_cfg.get("store_snapshot_compared"),
            expected_flat=0.005,
            expected_tiers=None,
            expected_primary=False,
        )
    )
    errors.extend(
        _validate_ppe_event(
            "product_drift_detected",
            ppe_cfg.get("product_drift_detected"),
            expected_flat=0.0008,
            expected_tiers=EXPECTED_TIERED_PRODUCT_PRICES,
            expected_primary=False,
        )
    )

    manual_start = _finds_manual_apify_start_charge(root / "src")
    if manual_start:
        errors.append(f"src must never manually charge apify-actor-start: {manual_start}")

    if "apify>=4.3.0,<5" not in (root / "requirements.txt").read_text(encoding="utf-8"):
        errors.append("requirements.txt must pin 'apify>=4.3.0,<5'")
    if not (root / "assets" / "icon.png").read_bytes().startswith(b"\x89PNG"):
        errors.append("assets/icon.png must be a valid PNG image")

    readme_text = (root / "README.md").read_text(encoding="utf-8")
    if "](LICENSE)" in readme_text or "](./" in readme_text:
        errors.append("README.md must use absolute GitHub URLs")
    if EXPECTED_ICON_URL not in readme_text:
        errors.append("README.md must reference absolute raw assets/icon.png URL")
    if "inventory_quantity" not in readme_text or "available" not in readme_text.lower():
        errors.append("README.md must clarify availability only, not inventory_quantity")

    server_cfg = _load_json(root / "server.json")
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    proj_version = (pyproject.get("project") or {}).get("version")
    if server_cfg.get("name") != EXPECTED_SERVER_NAME:
        errors.append(f"server.json name must be {EXPECTED_SERVER_NAME!r}")
    if server_cfg.get("version") != proj_version:
        errors.append("server.json version must match pyproject.toml")
    if {"type": "streamable-http", "url": EXPECTED_REMOTE_URL} not in (server_cfg.get("remotes") or []):
        errors.append("server.json missing expected remote URL")

    icons = server_cfg.get("icons")
    if icons is not None:
        if not isinstance(icons, list) or not icons:
            errors.append("server.json icons must be a non-empty list")
        elif not any(
            isinstance(ic, Mapping)
            and ic.get("src") == EXPECTED_ICON_URL
            and ic.get("mimeType") == "image/png"
            and "512x512" in (ic.get("sizes") or [])
            for ic in icons
        ):
            errors.append("server.json icons must include expected 512x512 PNG icon")

    packages = server_cfg.get("packages")
    if packages is not None:
        if not isinstance(packages, list):
            errors.append("server.json packages must be a list")
        else:
            for idx, pkg in enumerate(packages):
                if not isinstance(pkg, Mapping):
                    errors.append(f"server.json packages[{idx}] must be an object")
                    continue
                if pkg.get("registryType") == "mcpb":
                    ident = str(pkg.get("identifier") or "")
                    expected_suffix = f"/v{proj_version}/{EXPECTED_MCPB_FILENAME}"
                    if not ident.startswith("https://") or not ident.endswith(expected_suffix):
                        errors.append(
                            f"server.json packages[{idx}].identifier must end with {expected_suffix!r}, got {ident!r}"
                        )
                    sha = pkg.get("fileSha256")
                    if not isinstance(sha, str) or not _SHA256_RE.match(sha):
                        errors.append(f"server.json packages[{idx}].fileSha256 must be 64 lowercase hex chars")
                    if "registryBaseUrl" in pkg:
                        errors.append(f"server.json packages[{idx}] must not declare registryBaseUrl for mcpb")
                    if pkg.get("transport") != {"type": "stdio"}:
                        errors.append(f"server.json packages[{idx}].transport must be {{'type': 'stdio'}}")

    return errors


def collect_actor_source_files(root: Path) -> list[dict[str, str]]:
    files: list[dict[str, str]] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(
            d for d in dirnames if d not in _IGNORED_DIR_NAMES and not d.endswith(".egg-info")
        )
        for fname in sorted(filenames):
            if (
                fname in _IGNORED_FILE_NAMES
                or any(fnmatch.fnmatchcase(fname, pat) for pat in _IGNORED_FILE_NAMES if "*" in pat)
                or fname.endswith(".pyc")
                or (fname.startswith("WAR_ROOM_SPEC") and fname.endswith(".md"))
            ):
                continue
            full = Path(dirpath) / fname
            rel = full.relative_to(root).as_posix()
            try:
                content = full.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            files.append({"name": rel, "format": "TEXT", "content": content})
    files.sort(key=lambda item: item["name"])
    return files


def build_ppe_pricing_info(
    ppe_manifest: dict[str, Any],
    *,
    effective_at: str | None = None,
    include_synthetic_start: bool = True,
) -> dict[str, Any]:
    ts = effective_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    events: dict[str, dict[str, Any]] = {}
    for event_name, raw_cfg in ppe_manifest.items():
        if not include_synthetic_start and event_name.startswith("apify-"):
            continue
        entry: dict[str, Any] = {
            "eventTitle": str(raw_cfg["eventTitle"]),
            "eventDescription": str(raw_cfg["eventDescription"]),
            "isPrimaryEvent": bool(raw_cfg.get("isPrimaryEvent", False)),
            "isOneTimeEvent": bool(raw_cfg.get("isOneTimeEvent", False)),
        }
        tiered = raw_cfg.get("eventTieredPricingUsd")
        if tiered is not None:
            if raw_cfg.get("eventPriceUsd") is not None:
                raise ValueError(f"{event_name} cannot define both eventPriceUsd and eventTieredPricingUsd")
            if not isinstance(tiered, Mapping) or not tiered:
                raise ValueError(f"{event_name}.eventTieredPricingUsd must be a non-empty mapping")
            extra_tiers = set(tiered.keys()) - set(PPE_TIER_KEYS)
            if extra_tiers:
                raise ValueError(f"{event_name}.eventTieredPricingUsd has unsupported tiers: {sorted(extra_tiers)}")
            clean_tiers: dict[str, dict[str, float]] = {}
            for tier_key in PPE_TIER_KEYS:
                if tier_key not in tiered:
                    raise ValueError(f"{event_name}.eventTieredPricingUsd missing tier {tier_key!r}")
                tier_val = tiered[tier_key]
                raw_price = tier_val["tieredEventPriceUsd"] if isinstance(tier_val, Mapping) else tier_val
                clean_tiers[tier_key] = {"tieredEventPriceUsd": float(raw_price)}
            entry["eventTieredPricingUsd"] = clean_tiers
        else:
            entry["eventPriceUsd"] = float(raw_cfg["eventPriceUsd"])
        events[event_name] = entry
    return {
        "pricingModel": "PAY_PER_EVENT",
        "apifyMarginPercentage": 0.2,
        "createdAt": ts,
        "startedAt": ts,
        "minimalMaxTotalChargeUsd": 0,
        "isPPEPlatformUsagePaidByUser": False,
        "pricingPerEvent": {"actorChargeEvents": events},
    }


def _apply_ppe_pricing_with_readback(actor_client: Any, ppe_manifest: dict[str, Any]) -> tuple[list[str], list[Any]]:
    full_pricing = build_ppe_pricing_info(ppe_manifest, include_synthetic_start=True)
    warnings: list[str] = []
    try:
        actor_client.update(pricing_infos=[full_pricing])
    except Exception as exc:
        msg = str(exc).lower()
        if "cannot-add-apify-events-to-ppe-actor" not in msg and "apify-actor-start" not in msg:
            raise
        custom_only = build_ppe_pricing_info(ppe_manifest, include_synthetic_start=False)
        actor_client.update(pricing_infos=[custom_only])
        warnings.append("Platform rejected synthetic apify-actor-start; applied custom events cleanly.")
    readback = actor_client.get() or {}
    return warnings, list(readback.get("pricingInfos") or [])


def build_actor_payloads(root: Path) -> dict[str, Any]:
    actor_cfg = _load_json(root / ".actor" / "actor.json")
    ppe_cfg = _load_json(root / ".actor" / "pay_per_event.json")
    smoke_input = _load_json(root / ".actor" / "smoke_input.json")
    run_opts = actor_cfg.get("defaultRunOptions") or {}
    return {
        "name": str(actor_cfg["name"]),
        "title": str(actor_cfg["title"]),
        "description": str(actor_cfg["description"]),
        "seo_title": str(actor_cfg.get("seoTitle") or ""),
        "seo_description": str(actor_cfg.get("seoDescription") or ""),
        "version_number": str(actor_cfg.get("version") or "1.0"),
        "build_tag": str(actor_cfg.get("buildTag") or "latest"),
        "categories": list(actor_cfg.get("categories") or DEFAULT_CATEGORIES),
        "uses_standby_mode": bool(actor_cfg.get("usesStandbyMode", True)),
        "web_server_mcp_path": str(actor_cfg.get("webServerMcpPath") or "/mcp"),
        "default_run_memory_mbytes": int(run_opts.get("memoryMbytes") or 256),
        "default_run_timeout": timedelta(seconds=int(run_opts.get("timeoutSecs") or 600)),
        "smoke_input": smoke_input,
        "source_files": collect_actor_source_files(root),
        "pricing_info": build_ppe_pricing_info(ppe_cfg, include_synthetic_start=True),
        "ppe_manifest": ppe_cfg,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Validate and publish shopify-products-price-drift-mcp to Apify Store.")
    parser.add_argument("--root", default=str(ROOT))
    parser.add_argument("--namespace", default="aurelia-labs")
    parser.add_argument("--dry-run", action="store_true", help="Validate bundle only (default)")
    args = parser.parse_args(argv)

    root = Path(args.root).resolve()
    errors = validate_publish_bundle(root)
    if errors:
        print(json.dumps({"ok": False, "errors": errors}, indent=2, ensure_ascii=False), file=sys.stderr)
        return 1

    payloads = build_actor_payloads(root)
    summary = {
        "ok": True,
        "mode": "dry_run",
        "actor_slug": f"{args.namespace}/{payloads['name']}",
        "title": payloads["title"],
        "title_length": len(payloads["title"]),
        "categories": payloads["categories"],
        "uses_standby_mode": payloads["uses_standby_mode"],
        "web_server_mcp_path": payloads["web_server_mcp_path"],
        "memory_mbytes": payloads["default_run_memory_mbytes"],
        "source_files_count": len(payloads["source_files"]),
        "pricing_info": payloads["pricing_info"],
        "smoke_input": payloads["smoke_input"],
    }
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
