#!/usr/bin/env python3
"""Named Key-Value Store snapshot manager, 5,000-variant sharding, 2-strike removal, and pending_next protocol."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
import inspect
import re
from typing import Any, Mapping
import urllib.parse

from .shopify_scraper import product_sort_key, variant_sort_key

SNAPSHOT_KV_STORE_NAME = "shopify-drift-snapshots"
SHARD_SIZE = 5000

VariantSnapshot = tuple[str, str, bool]  # (price, compare_at_price, available)


@dataclass
class SnapshotState:
    """In-memory representation of a store's compact baseline snapshot."""

    store_domain: str
    variants: dict[str, VariantSnapshot] = field(default_factory=dict)
    variant_products: dict[str, str] = field(default_factory=dict)
    miss_streaks: dict[str, int] = field(default_factory=dict)
    updated_at: str = ""

    def copy(self) -> "SnapshotState":
        return SnapshotState(
            store_domain=self.store_domain,
            variants=dict(self.variants),
            variant_products=dict(self.variant_products),
            miss_streaks=dict(self.miss_streaks),
            updated_at=self.updated_at,
        )


@dataclass
class DriftComputation:
    """Computed product-level drift events and miss-streak adjustments against a baseline."""

    drift_events: list[dict[str, Any]]
    next_miss_streaks: dict[str, int]
    cleared_miss_vids: set[str]
    candidate_state: SnapshotState


def canonical_store_domain(raw_store_url_or_domain: str) -> str:
    """Canonicalize store host (stripping leading www.) for stable snapshot keys."""
    text = (raw_store_url_or_domain or "").strip().lower()
    if "://" not in text:
        text = f"https://{text}"
    host = (urllib.parse.urlparse(text).hostname or "").strip().lower().rstrip(".")
    if host.startswith("www.") and len(host) > 4:
        host = host[4:]
    return host


def safe_kv_prefix(monitor_key: str, store_domain: str) -> str:
    """Generate a safe Apify KV Store key prefix leaving room for shard/pending suffixes."""
    clean_mon = re.sub(r"[^A-Za-z0-9_.-]+", "_", (monitor_key or "default-shopify-drift").strip())
    clean_dom = re.sub(r"[^A-Za-z0-9_.-]+", "_", canonical_store_domain(store_domain))
    combined = f"{clean_mon}__{clean_dom}".strip("_") or "default"
    return combined[:96]


def baseline_manifest_key(prefix: str) -> str:
    return f"{prefix}__baseline"


def baseline_shard_key(prefix: str, idx: int) -> str:
    return f"{prefix}__baseline_shard_{idx:04d}"


def pending_manifest_key(prefix: str) -> str:
    return f"{prefix}__pending_next"


def pending_shard_key(prefix: str, idx: int) -> str:
    return f"{prefix}__pending_shard_{idx:04d}"


async def _kv_delete(kvs: Any, key: str) -> None:
    del_fn = getattr(kvs, "delete_value", None)
    if callable(del_fn):
        res = del_fn(key)
        if inspect.isawaitable(res):
            await res
        return
    set_fn = getattr(kvs, "set_value", None)
    if callable(set_fn):
        res = set_fn(key, None)
        if inspect.isawaitable(res):
            await res


async def _kv_get(kvs: Any, key: str) -> Any:
    res = kvs.get_value(key)
    if inspect.isawaitable(res):
        return await res
    return res


async def _kv_set(kvs: Any, key: str, value: Any) -> None:
    res = kvs.set_value(key, value)
    if inspect.isawaitable(res):
        await res


def encode_snapshot_shards(
    state: SnapshotState,
    *,
    shard_size: int = SHARD_SIZE,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Serialize SnapshotState into manifest + 5,000-variant shard documents (sorted by variant_id)."""
    sorted_vids = sorted(state.variants.keys(), key=variant_sort_key)
    shards: list[dict[str, Any]] = []
    for start in range(0, len(sorted_vids), shard_size):
        chunk_vids = sorted_vids[start : start + shard_size]
        variants_map: dict[str, list[Any]] = {}
        vp_map: dict[str, str] = {}
        for vid in chunk_vids:
            price, compare_at, avail = state.variants[vid]
            variants_map[vid] = [price, compare_at, bool(avail)]
            pid = state.variant_products.get(vid)
            if pid:
                vp_map[vid] = pid
        shards.append(
            {
                "schema_version": "1.0",
                "shard_index": len(shards),
                "variant_count": len(chunk_vids),
                "variants": variants_map,
                "variant_products": vp_map,
            }
        )

    now_iso = state.updated_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    manifest = {
        "schema_version": "1.0",
        "store_domain": state.store_domain,
        "shard_count": len(shards),
        "total_variants": len(sorted_vids),
        "miss_streaks": {vid: int(cnt) for vid, cnt in state.miss_streaks.items() if int(cnt) > 0},
        "updated_at": now_iso,
    }
    return manifest, shards


def decode_snapshot_shards(manifest: Mapping[str, Any], shard_docs: list[Any]) -> SnapshotState:
    """Reconstruct SnapshotState from manifest + shard KV records."""
    variants: dict[str, VariantSnapshot] = {}
    variant_products: dict[str, str] = {}
    for doc in shard_docs:
        if not isinstance(doc, Mapping):
            continue
        raw_vars = doc.get("variants")
        raw_vp = doc.get("variant_products") if isinstance(doc.get("variant_products"), Mapping) else {}
        if not isinstance(raw_vars, Mapping):
            continue
        for vid, triple in raw_vars.items():
            if not isinstance(triple, (list, tuple)) or len(triple) < 3:
                continue
            vid_s = str(vid)
            variants[vid_s] = (str(triple[0]), str(triple[1] or ""), bool(triple[2]))
            if vid_s in raw_vp and raw_vp[vid_s]:
                variant_products[vid_s] = str(raw_vp[vid_s])

    raw_streaks = manifest.get("miss_streaks")
    miss_streaks: dict[str, int] = {}
    if isinstance(raw_streaks, Mapping):
        for vid, cnt in raw_streaks.items():
            if isinstance(cnt, int) and not isinstance(cnt, bool) and cnt > 0:
                miss_streaks[str(vid)] = cnt

    return SnapshotState(
        store_domain=str(manifest.get("store_domain") or ""),
        variants=variants,
        variant_products=variant_products,
        miss_streaks=miss_streaks,
        updated_at=str(manifest.get("updated_at") or ""),
    )


async def load_baseline_snapshot(kvs: Any, prefix: str) -> tuple[SnapshotState | None, int]:
    """Load baseline SnapshotState + shard count from named KVS, or (None, 0) if absent."""
    manifest = await _kv_get(kvs, baseline_manifest_key(prefix))
    if not isinstance(manifest, Mapping):
        return None, 0
    shard_count = int(manifest.get("shard_count") or 0)
    shard_docs: list[Any] = []
    for idx in range(shard_count):
        shard_docs.append(await _kv_get(kvs, baseline_shard_key(prefix, idx)))
    return decode_snapshot_shards(manifest, shard_docs), shard_count


async def write_baseline_snapshot(
    kvs: Any,
    prefix: str,
    state: SnapshotState,
    *,
    previous_shard_count: int = 0,
    shard_size: int = SHARD_SIZE,
) -> int:
    """Persist baseline shards + manifest and remove any obsolete trailing shards."""
    manifest, shards = encode_snapshot_shards(state, shard_size=shard_size)
    for idx, doc in enumerate(shards):
        await _kv_set(kvs, baseline_shard_key(prefix, idx), doc)
    await _kv_set(kvs, baseline_manifest_key(prefix), manifest)
    for stale_idx in range(len(shards), previous_shard_count):
        await _kv_delete(kvs, baseline_shard_key(prefix, stale_idx))
    return len(shards)


async def write_pending_next(
    kvs: Any,
    prefix: str,
    candidate_state: SnapshotState,
    *,
    shard_size: int = SHARD_SIZE,
) -> int:
    """Write pending_next shards BEFORE pending_next manifest (atomic commit marker before charge)."""
    manifest, shards = encode_snapshot_shards(candidate_state, shard_size=shard_size)
    for idx, doc in enumerate(shards):
        await _kv_set(kvs, pending_shard_key(prefix, idx), doc)
    await _kv_set(kvs, pending_manifest_key(prefix), manifest)
    return len(shards)


async def clear_pending_next(kvs: Any, prefix: str, pending_shard_count: int) -> None:
    await _kv_delete(kvs, pending_manifest_key(prefix))
    for idx in range(pending_shard_count):
        await _kv_delete(kvs, pending_shard_key(prefix, idx))


async def recover_pending_next_if_present(kvs: Any, prefix: str) -> bool:
    """If pending_next exists at startup, promote it to baseline and return True (caller must NOT charge)."""
    pend_manifest = await _kv_get(kvs, pending_manifest_key(prefix))
    if not isinstance(pend_manifest, Mapping):
        return False

    pend_shards_count = int(pend_manifest.get("shard_count") or 0)
    pend_shards: list[Any] = []
    for idx in range(pend_shards_count):
        pend_shards.append(await _kv_get(kvs, pending_shard_key(prefix, idx)))
    recovered_state = decode_snapshot_shards(pend_manifest, pend_shards)

    old_manifest = await _kv_get(kvs, baseline_manifest_key(prefix))
    old_shard_count = int(old_manifest.get("shard_count") or 0) if isinstance(old_manifest, Mapping) else 0

    await write_baseline_snapshot(kvs, prefix, recovered_state, previous_shard_count=old_shard_count)
    await clear_pending_next(kvs, prefix, pend_shards_count)
    return True


def snapshot_from_products(store_domain: str, products: list[dict[str, Any]]) -> SnapshotState:
    """Build a compact SnapshotState containing ONLY variant_id -> (price, compare_at_price, available) + product map."""
    variants: dict[str, VariantSnapshot] = {}
    variant_products: dict[str, str] = {}
    for prod in products:
        pid = str(prod.get("product_id") or "")
        for var in prod.get("variants") or []:
            vid = str(var.get("variant_id") or "")
            if not vid:
                continue
            variants[vid] = (
                str(var.get("price") or "0.00"),
                str(var.get("compare_at_price") or ""),
                bool(var.get("available", False)),
            )
            if pid:
                variant_products[vid] = pid
    return SnapshotState(
        store_domain=canonical_store_domain(store_domain),
        variants=variants,
        variant_products=variant_products,
        miss_streaks={},
        updated_at=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
    )


def compute_store_drift(
    baseline: SnapshotState,
    current_products: list[dict[str, Any]],
    *,
    store_domain: str,
    truncated: bool = False,
) -> DriftComputation:
    """Compare current products against baseline with Decimal price check and 2-strike removal rule."""
    now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    current_variants: dict[str, VariantSnapshot] = {}
    product_meta: dict[str, dict[str, Any]] = {}
    changes_by_pid: dict[str, list[dict[str, Any]]] = {}
    cleared_miss_vids: set[str] = set()
    next_miss_streaks: dict[str, int] = {}

    for prod in current_products:
        pid = str(prod.get("product_id") or "")
        if not pid:
            continue
        product_meta[pid] = {
            "handle": str(prod.get("handle") or ""),
            "title": str(prod.get("title") or ""),
            "product_url": str(prod.get("product_url") or ""),
        }
        for var in prod.get("variants") or []:
            vid = str(var.get("variant_id") or "")
            if not vid:
                continue
            new_price = str(var.get("price") or "0.00")
            new_cap = str(var.get("compare_at_price") or "")
            new_avail = bool(var.get("available", False))
            current_variants[vid] = (new_price, new_cap, new_avail)

            if vid in baseline.miss_streaks:
                cleared_miss_vids.add(vid)

            if vid not in baseline.variants:
                changes_by_pid.setdefault(pid, []).append(
                    {
                        "variant_id": vid,
                        "variant_title": str(var.get("title") or ""),
                        "change_types": ["added"],
                        "old_price": None,
                        "new_price": new_price,
                        "old_compare_at_price": None,
                        "new_compare_at_price": new_cap,
                        "old_available": None,
                        "new_available": new_avail,
                    }
                )
            else:
                old_price, old_cap, old_avail = baseline.variants[vid]
                ctypes: list[str] = []
                if Decimal(old_price) != Decimal(new_price):
                    ctypes.append("price_changed")
                if old_cap != new_cap:
                    if not (old_cap and new_cap and Decimal(old_cap) == Decimal(new_cap)):
                        ctypes.append("compare_at_price_changed")
                if bool(old_avail) != bool(new_avail):
                    ctypes.append("availability_changed")
                if ctypes:
                    changes_by_pid.setdefault(pid, []).append(
                        {
                            "variant_id": vid,
                            "variant_title": str(var.get("title") or ""),
                            "change_types": ctypes,
                            "old_price": old_price,
                            "new_price": new_price,
                            "old_compare_at_price": old_cap,
                            "new_compare_at_price": new_cap,
                            "old_available": bool(old_avail),
                            "new_available": new_avail,
                        }
                    )

    # 2-strike removal check ONLY when scan completed untruncated.
    if not truncated:
        for vid in sorted(baseline.variants.keys(), key=variant_sort_key):
            if vid in current_variants:
                continue
            prev_streak = baseline.miss_streaks.get(vid, 0)
            new_streak = prev_streak + 1
            if new_streak < 2:
                next_miss_streaks[vid] = 1
            else:
                old_price, old_cap, old_avail = baseline.variants[vid]
                pid = baseline.variant_products.get(vid, f"unknown:{vid}")
                changes_by_pid.setdefault(pid, []).append(
                    {
                        "variant_id": vid,
                        "variant_title": "",
                        "change_types": ["removed"],
                        "old_price": old_price,
                        "new_price": None,
                        "old_compare_at_price": old_cap,
                        "new_compare_at_price": None,
                        "old_available": bool(old_avail),
                        "new_available": None,
                    }
                )

    drift_events: list[dict[str, Any]] = []
    for pid in sorted(changes_by_pid.keys(), key=product_sort_key):
        vc_list = sorted(changes_by_pid[pid], key=lambda vc: variant_sort_key(vc["variant_id"]))
        summary_types: list[str] = []
        for vc in vc_list:
            for ct in vc["change_types"]:
                if ct not in summary_types:
                    summary_types.append(ct)
        meta = product_meta.get(pid, {})
        drift_events.append(
            {
                "record_type": "product_drift",
                "store_domain": store_domain,
                "product_id": pid,
                "handle": meta.get("handle", ""),
                "title": meta.get("title", ""),
                "product_url": meta.get("product_url", ""),
                "change_summary": summary_types,
                "variant_changes": vc_list,
                "detected_at": now_iso,
            }
        )

    all_pids = {ev["product_id"] for ev in drift_events}
    candidate_state = apply_delivered_changes(
        baseline,
        drift_events,
        all_pids,
        next_miss_streaks=next_miss_streaks,
        cleared_miss_vids=cleared_miss_vids,
        updated_at=now_iso,
    )
    return DriftComputation(
        drift_events=drift_events,
        next_miss_streaks=next_miss_streaks,
        cleared_miss_vids=cleared_miss_vids,
        candidate_state=candidate_state,
    )


def apply_delivered_changes(
    baseline: SnapshotState,
    drift_events: list[dict[str, Any]],
    delivered_product_ids: set[str],
    *,
    next_miss_streaks: Mapping[str, int],
    cleared_miss_vids: set[str],
    updated_at: str = "",
) -> SnapshotState:
    """Promote baseline = old baseline + ONLY changes for products actually delivered & billed."""
    next_state = baseline.copy()
    next_state.updated_at = updated_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    for vid in cleared_miss_vids:
        next_state.miss_streaks.pop(vid, None)
    for vid, streak in next_miss_streaks.items():
        if streak == 1:
            next_state.miss_streaks[vid] = 1

    for ev in drift_events:
        pid = str(ev.get("product_id") or "")
        if pid not in delivered_product_ids:
            continue
        for vc in ev.get("variant_changes") or []:
            vid = str(vc.get("variant_id") or "")
            if not vid:
                continue
            if "removed" in (vc.get("change_types") or []):
                next_state.variants.pop(vid, None)
                next_state.variant_products.pop(vid, None)
                next_state.miss_streaks.pop(vid, None)
            else:
                next_state.variants[vid] = (
                    str(vc.get("new_price") or "0.00"),
                    str(vc.get("new_compare_at_price") or ""),
                    bool(vc.get("new_available", False)),
                )
                next_state.variant_products[vid] = pid
                next_state.miss_streaks.pop(vid, None)

    return next_state
