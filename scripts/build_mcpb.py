#!/usr/bin/env python3
"""Deterministic .mcpb packager using an explicit file allowlist (zero repo scanning)."""

from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import tomllib
from typing import Any
import zipfile

FIXED_ZIP_TIME = (2026, 1, 1, 0, 0, 0)
ARCHIVE_FILENAME = "shopify-products-price-drift-mcp.mcpb"
STATIC_ALLOWLIST: tuple[str, ...] = (
    "pyproject.toml",
    "requirements.txt",
    "LICENSE",
    "README.md",
    "assets/icon.png",
    "data/merchant_optout_domains.txt",
    "src/merchant_optout_domains.txt",
)
BINARY_ALLOWLIST: frozenset[str] = frozenset({"assets/icon.png"})


def _read_normalized_bytes(path: Path, rel: str) -> bytes:
    raw = path.read_bytes()
    if rel in BINARY_ALLOWLIST:
        return raw
    return raw.replace(b"\r\n", b"\n")


def _read_project_meta(project_root: Path) -> tuple[str, str, str]:
    pyproject = tomllib.loads((project_root / "pyproject.toml").read_text(encoding="utf-8"))
    proj = pyproject.get("project") or {}
    name = str(proj.get("name") or "shopify-products-price-drift-mcp").strip()
    version = str(proj.get("version") or "1.1.0").strip()
    description = str(proj.get("description") or "Shopify Products, Prices & Drift Monitor MCP Server").strip()
    return name, version, description


def build_manifest_dict(project_root: Path) -> dict[str, Any]:
    """Generate deterministic MCPB manifest.json in RAM from pyproject.toml metadata."""
    name, version, _description = _read_project_meta(project_root)
    return {
        "manifest_version": "0.4",
        "name": name,
        "display_name": "Shopify Products, Prices & Inventory Scraper + Drift Monitor",
        "version": version,
        "description": (
            "Pure-HTTP Shopify products, Decimal-accurate prices, boolean availability extractor "
            "(never inventory_quantity) and batch KV drift monitor MCP server."
        ),
        "author": {
            "name": "AURELIA Labs",
            "url": "https://apify.com/aurelia-labs/shopify-products-price-drift-mcp",
        },
        "repository": {
            "type": "git",
            "url": "https://github.com/tuan10208-prog/shopify-products-price-drift-mcp",
        },
        "homepage": "https://apify.com/aurelia-labs/shopify-products-price-drift-mcp",
        "license": "MIT",
        "icon": "assets/icon.png",
        "server": {
            "type": "uv",
            "entry_point": "src/mcp_server.py",
            "mcp_config": {
                "command": "uv",
                "args": [
                    "run",
                    "--directory",
                    "${__dirname}",
                    "src/mcp_server.py",
                ],
            },
        },
        "tools": [
            {
                "name": "get_shopify_products",
                "description": (
                    "Extract normalized Shopify products, Decimal-normalized prices, compare-at prices, "
                    "and boolean stock availability (`available: true/false`, never inventory counts) "
                    "from a public Shopify storefront."
                ),
            }
        ],
    }


def collect_allowlist_entries(project_root: Path) -> list[tuple[str, bytes]]:
    """Collect explicit allowlisted archive entries sorted deterministically (excludes server.json, .venv, specs)."""
    entries: dict[str, bytes] = {}
    manifest_bytes = (json.dumps(build_manifest_dict(project_root), indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    entries["manifest.json"] = manifest_bytes

    for rel in STATIC_ALLOWLIST:
        target = project_root / rel
        if not target.is_file():
            raise FileNotFoundError(f"Missing required allowlist file for .mcpb: {target}")
        entries[rel] = _read_normalized_bytes(target, rel)

    src_dir = project_root / "src"
    if not src_dir.is_dir():
        raise FileNotFoundError(f"Missing src/ directory for .mcpb: {src_dir}")
    py_files = sorted((p for p in src_dir.glob("*.py") if p.is_file()), key=lambda p: p.name)
    if not py_files:
        raise FileNotFoundError(f"No src/*.py files found in {src_dir}")
    for py_file in py_files:
        arcname = f"src/{py_file.name}"
        entries[arcname] = _read_normalized_bytes(py_file, arcname)

    return sorted(entries.items(), key=lambda kv: kv[0])


def build_mcpb(project_root: Path | None = None, output_path: Path | None = None) -> dict[str, Any]:
    """Build deterministic .mcpb archive and return path, SHA-256 hex, byte size, and archived file list."""
    root = (project_root or Path(__file__).resolve().parent.parent).resolve()
    out_path = (output_path or (root / "dist" / ARCHIVE_FILENAME)).resolve()
    out_path.parent.mkdir(parents=True, exist_ok=True)

    entries = collect_allowlist_entries(root)
    with zipfile.ZipFile(out_path, mode="w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        for arcname, data in entries:
            zinfo = zipfile.ZipInfo(filename=arcname, date_time=FIXED_ZIP_TIME)
            zinfo.compress_type = zipfile.ZIP_DEFLATED
            zinfo.create_system = 3
            zinfo.external_attr = 0o644 << 16
            zf.writestr(zinfo, data)

    archive_bytes = out_path.read_bytes()
    sha256_hex = hashlib.sha256(archive_bytes).hexdigest().lower()
    return {
        "ok": True,
        "output_path": str(out_path),
        "sha256": sha256_hex,
        "size_bytes": len(archive_bytes),
        "files": [arcname for arcname, _ in entries],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Build deterministic .mcpb bundle from explicit allowlist")
    parser.add_argument("--project-root", type=Path, default=None)
    parser.add_argument("--output", type=Path, default=None)
    args = parser.parse_args(argv)
    res = build_mcpb(project_root=args.project_root, output_path=args.output)
    print(json.dumps(res, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
