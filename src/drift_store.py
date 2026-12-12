#!/usr/bin/env python3
"""Named Key-Value Store snapshot manager, 5,000-variant sharding, 2-strike removal, and pending_next protocol."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
import inspect
import re
from typing import Any, Iterator, Mapping
import urllib.parse

from .shopify_scraper import product_sort_key, variant_sort_key

SNAPSHOT_KV_STORE_NAME = "shopify-drift-snapshots"
SHARD_SIZE = 5000
# Hard ceiling on variants held in RAM per store (baseline + scan working set). See README 'Memory envelope'.
DRIFT_MAX_VARIANTS = 60_000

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


# Compact per-variant change record kept in RAM until the product events are built lazily:
# (variant_id, variant_title, change_types, old_price, new_price, old_compare_at, new_compare_at, old_available, new_available)
_Change = tuple[str, str, tuple[str, ...], "str | None", "str | None", "str | None", "str | None", "bool | None", "bool | None"]


_CT_ADDED: tuple[str, ...] = ("added",)
_CT_REMOVED: tuple[str, ...] = ("removed",)
# Shared (interned) change-type tuples keyed by (price_changed, compare_at_changed, availability_changed).
_CHANGE_TYPE_COMBOS: dict[tuple[bool, bool, bool], tuple[str, ...]] = {
    (p, c, a): tuple(
        name
        for flag, name in ((p, "price_changed"), (c, "compare_at_price_changed"), (a, "availability_changed"))
        if flag
    )
    for p in (False, True)
    for c in (False, True)
    for a in (False, True)
}


class DriftComputation:
    """Product-level drift against a baseline, held as compact change tuples (events are built lazily per product)."""

    def __init__(
        self,
        *,
        baseline: SnapshotState,
        changes_by_pid: dict[str, list[_Change]],
        meta: dict[str, tuple[str, str, str]],
        next_miss_streaks: dict[str, int],
        cleared_miss_vids: set[str],
        store_domain: str,
        detected_at: str,
    ) -> None:
        self._baseline = baseline
        self._changes_by_pid = changes_by_pid
        self._meta = meta
        self.next_miss_streaks = next_miss_streaks
        self.cleared_miss_vids = cleared_miss_vids
        self.store_domain = store_domain
        self.detected_at = detected_at
        self.product_ids: list[str] = sorted(changes_by_pid.keys(), key=product_sort_key)

    @property
    def event_count(self) -> int:
        return len(self.product_ids)

    def _event_for(self, pid: str) -> dict[str, Any]:
        vc_tuples = sorted(self._changes_by_pid[pid], key=lambda c: variant_sort_key(c[0]))
        variant_changes: list[dict[str, Any]] = []
        summary_types: list[str] = []
        for vid, title, ctypes, old_p, new_p, old_c, new_c, old_a, new_a in vc_tuples:
            variant_changes.append(
                {
                    "variant_id": vid,
                    "variant_title": title,
                    "change_types": list(ctypes),
                    "old_price": old_p,
                    "new_price": new_p,
                    "old_compare_at_price": old_c,
                    "new_compare_at_price": new_c,
                    "old_available": old_a,
                    "new_available": new_a,
                }
            )
            for ct in ctypes:
                if ct not in summary_types:
                    summary_types.append(ct)
        handle, title, product_url = self._meta.get(pid, ("", "", ""))
        return {
            "record_type": "product_drift",
            "store_domain": self.store_domain,
            "product_id": pid,
            "handle": handle,
            "title": title,
            "product_url": product_url,
            "change_summary": summary_types,
            "variant_changes": variant_changes,
            "detected_at": self.detected_at,
        }

    def iter_events(self) -> Iterator[dict[str, Any]]:
        """Yield one product-level drift event at a time (sorted by product id), never all at once."""
        for pid in self.product_ids:
            yield self._event_for(pid)

    @property
    def drift_events(self) -> list[dict[str, Any]]:
        """Materialized event list (tests / small stores only; the batch Actor streams ``iter_events``)."""
        return list(self.iter_events())

    def build_candidate_state(self) -> SnapshotState:
        """Full candidate = baseline + ALL detected changes (written as pending_next BEFORE charging)."""
        return apply_compact_changes(
            self._baseline,
            self._changes_by_pid,
            set(self.product_ids),
            next_miss_streaks=self.next_miss_streaks,
            cleared_miss_vids=self.cleared_miss_vids,
            updated_at=self.detected_at,
        )

    def promote(self, delivered_product_ids: set[str]) -> SnapshotState:
        """In-place promotion: baseline = old baseline + ONLY changes of products that were billed and delivered."""
        return apply_compact_changes(
            self._baseline,
            self._changes_by_pid,
            delivered_product_ids,
            next_miss_streaks=self.next_miss_streaks,
            cleared_miss_vids=self.cleared_miss_vids,
            inplace=True,
        )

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


def _snapshot_manifest(state: SnapshotState, *, shard_count: int, total_variants: int) -> dict[str, Any]:
    now_iso = state.updated_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    return {
        "schema_version": "1.0",
        "store_domain": state.store_domain,
        "shard_count": shard_count,
        "total_variants": total_variants,
        "miss_streaks": {vid: int(cnt) for vid, cnt in state.miss_streaks.items() if int(cnt) > 0},
        "updated_at": now_iso,
    }


def iter_snapshot_shards(
    state: SnapshotState,
    *,
    shard_size: int = SHARD_SIZE,
) -> Iterator[dict[str, Any]]:
    """Lazily yield 5,000-variant shard documents (sorted by variant_id) so only ONE shard is materialized at a time."""
    sorted_vids = sorted(state.variants.keys(), key=variant_sort_key)
    for shard_idx, start in enumerate(range(0, len(sorted_vids), shard_size)):
        chunk_vids = sorted_vids[start : start + shard_size]
        variants_map: dict[str, list[Any]] = {}
        vp_map: dict[str, str] = {}
        for vid in chunk_vids:
            price, compare_at, avail = state.variants[vid]
            variants_map[vid] = [price, compare_at, bool(avail)]
            pid = state.variant_products.get(vid)
            if pid:
                vp_map[vid] = pid
        yield {
            "schema_version": "1.0",
            "shard_index": shard_idx,
            "variant_count": len(chunk_vids),
            "variants": variants_map,
            "variant_products": vp_map,
        }


def encode_snapshot_shards(
    state: SnapshotState,
    *,
    shard_size: int = SHARD_SIZE,
) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    """Serialize SnapshotState into manifest + 5,000-variant shard documents (sorted by variant_id)."""
    shards = list(iter_snapshot_shards(state, shard_size=shard_size))
    return _snapshot_manifest(state, shard_count=len(shards), total_variants=len(state.variants)), shards


class CorruptSnapshotError(RuntimeError):
    """Raised when a stored baseline/pending snapshot is incomplete (missing shard or variant-count mismatch)."""


class _SnapshotDecoder:
    """Incremental shard decoder: feed ONE shard at a time so the raw KV JSON is never held twice in RAM."""

    def __init__(self) -> None:
        self.variants: dict[str, VariantSnapshot] = {}
        self.variant_products: dict[str, str] = {}
        # De-duplicate repeated price / product-id strings: a 100k-variant baseline then shares a few thousand str objects.
        self._pool: dict[str, str] = {}

    def _s(self, value: Any) -> str:
        text = str(value)
        return self._pool.setdefault(text, text)

    def add_shard(self, doc: Any) -> bool:
        if not isinstance(doc, Mapping):
            return False
        raw_vars = doc.get("variants")
        raw_vp = doc.get("variant_products") if isinstance(doc.get("variant_products"), Mapping) else {}
        if not isinstance(raw_vars, Mapping):
            return False
        for vid, triple in raw_vars.items():
            if not isinstance(triple, (list, tuple)) or len(triple) < 3:
                continue
            vid_s = str(vid)
            self.variants[vid_s] = (self._s(triple[0]), self._s(triple[1] or ""), bool(triple[2]))
            if vid_s in raw_vp and raw_vp[vid_s]:
                self.variant_products[vid_s] = self._s(raw_vp[vid_s])
        return True

    def build(self, manifest: Mapping[str, Any]) -> SnapshotState:
        raw_streaks = manifest.get("miss_streaks")
        miss_streaks: dict[str, int] = {}
        if isinstance(raw_streaks, Mapping):
            for vid, cnt in raw_streaks.items():
                if isinstance(cnt, int) and not isinstance(cnt, bool) and cnt > 0:
                    miss_streaks[str(vid)] = cnt
        return SnapshotState(
            store_domain=str(manifest.get("store_domain") or ""),
            variants=self.variants,
            variant_products=self.variant_products,
            miss_streaks=miss_streaks,
            updated_at=str(manifest.get("updated_at") or ""),
        )


def _verify_decoded(manifest: Mapping[str, Any], state: SnapshotState, shards_ok: bool) -> None:
    expected = manifest.get("total_variants")
    if not shards_ok or (isinstance(expected, int) and not isinstance(expected, bool) and expected != len(state.variants)):
        raise CorruptSnapshotError(
            f"Snapshot is incomplete: expected {expected!r} variants, decoded {len(state.variants)} "
            f"(missing or malformed shard)."
        )


def decode_snapshot_shards(manifest: Mapping[str, Any], shard_docs: list[Any]) -> SnapshotState:
    """Reconstruct SnapshotState from manifest + shard KV records (lenient: malformed shards are skipped)."""
    dec = _SnapshotDecoder()
    for doc in shard_docs:
        dec.add_shard(doc)
    return dec.build(manifest)


async def _load_snapshot(kvs: Any, manifest: Mapping[str, Any], shard_key_fn: Any, prefix: str) -> SnapshotState:
    dec = _SnapshotDecoder()
    shard_count = int(manifest.get("shard_count") or 0)
    shards_ok = True
    for idx in range(shard_count):
        doc = await _kv_get(kvs, shard_key_fn(prefix, idx))
        if not dec.add_shard(doc):
            shards_ok = False
        del doc
    state = dec.build(manifest)
    _verify_decoded(manifest, state, shards_ok)
    return state


async def load_baseline_snapshot(kvs: Any, prefix: str) -> tuple[SnapshotState | None, int]:
    """Load baseline SnapshotState + shard count from named KVS, or (None, 0) if absent.

    Raises ``CorruptSnapshotError`` when the manifest exists but a shard is missing/malformed, so a damaged
    baseline can never be mistaken for a (smaller) valid one and bill phantom 'added' events.
    """
    manifest = await _kv_get(kvs, baseline_manifest_key(prefix))
    if not isinstance(manifest, Mapping):
        return None, 0
    shard_count = int(manifest.get("shard_count") or 0)
    state = await _load_snapshot(kvs, manifest, baseline_shard_key, prefix)
    return state, shard_count

async def read_baseline_manifest(kvs: Any, prefix: str) -> Mapping[str, Any] | None:
    """Return the stored baseline manifest (shard_count, total_variants, ...) WITHOUT loading any shard."""
    manifest = await _kv_get(kvs, baseline_manifest_key(prefix))
    return manifest if isinstance(manifest, Mapping) else None


async def baseline_shard_count(kvs: Any, prefix: str) -> int | None:
    """Return the stored baseline shard count by reading ONLY the manifest (None when no baseline exists)."""
    manifest = await read_baseline_manifest(kvs, prefix)
    return None if manifest is None else int(manifest.get("shard_count") or 0)


async def write_baseline_snapshot(
    kvs: Any,
    prefix: str,
    state: SnapshotState,
    *,
    previous_shard_count: int = 0,
    shard_size: int = SHARD_SIZE,
) -> int:
    """Persist baseline shards + manifest and remove any obsolete trailing shards."""
    shard_count = 0
    for idx, doc in enumerate(iter_snapshot_shards(state, shard_size=shard_size)):
        await _kv_set(kvs, baseline_shard_key(prefix, idx), doc)
        shard_count += 1
        del doc
    manifest = _snapshot_manifest(state, shard_count=shard_count, total_variants=len(state.variants))
    await _kv_set(kvs, baseline_manifest_key(prefix), manifest)
    for stale_idx in range(shard_count, previous_shard_count):
        await _kv_delete(kvs, baseline_shard_key(prefix, stale_idx))
    return shard_count


async def write_pending_next(
    kvs: Any,
    prefix: str,
    candidate_state: SnapshotState,
    *,
    shard_size: int = SHARD_SIZE,
) -> int:
    """Write pending_next shards BEFORE pending_next manifest (atomic commit marker before charge)."""
    shard_count = 0
    for idx, doc in enumerate(iter_snapshot_shards(candidate_state, shard_size=shard_size)):
        await _kv_set(kvs, pending_shard_key(prefix, idx), doc)
        shard_count += 1
        del doc
    manifest = _snapshot_manifest(candidate_state, shard_count=shard_count, total_variants=len(candidate_state.variants))
    await _kv_set(kvs, pending_manifest_key(prefix), manifest)
    return shard_count


async def clear_pending_next(kvs: Any, prefix: str, pending_shard_count: int) -> None:
    await _kv_delete(kvs, pending_manifest_key(prefix))
    for idx in range(pending_shard_count):
        await _kv_delete(kvs, pending_shard_key(prefix, idx))


async def recover_pending_next_if_present(kvs: Any, prefix: str) -> bool:
    """If pending_next exists at startup, promote it to baseline and return True (caller must NOT charge).

    A pending snapshot that is itself incomplete (missing/malformed shard) cannot be trusted: it is discarded
    (baseline untouched) and False is returned so the normal comparison path runs against the last good baseline.
    """
    pend_manifest = await _kv_get(kvs, pending_manifest_key(prefix))
    if not isinstance(pend_manifest, Mapping):
        return False

    pend_shards_count = int(pend_manifest.get("shard_count") or 0)
    try:
        recovered_state = await _load_snapshot(kvs, pend_manifest, pending_shard_key, prefix)
    except CorruptSnapshotError:
        await clear_pending_next(kvs, prefix, pend_shards_count)
        return False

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


class DriftAccumulator:
    """Streaming drift comparison: feed Tier-1 pages one by one, keep only compact state (no product list).

    Retained per run: the set of variant ids seen, compact change tuples for changed products, and a tiny
    (handle, title, url) meta tuple per changed product. Hard-capped at ``max_variants`` seen variants; hitting the cap
    stops the scan (``add_page`` returns False) and the comparison is then treated as truncated (no removals).
    """

    def __init__(self, baseline: SnapshotState, *, store_domain: str, max_variants: int = DRIFT_MAX_VARIANTS) -> None:
        self.baseline = baseline
        self.store_domain = store_domain
        self.max_variants = max_variants
        self.capped = False
        self.variants_seen = 0
        self._seen_vids: set[str] = set()
        self._meta: dict[str, tuple[str, str, str]] = {}
        self._changes_by_pid: dict[str, list[_Change]] = {}
        self._cleared_miss_vids: set[str] = set()
        self._pool: dict[str, str] = {}  # de-duplicates repeated titles / prices across changed variants

    def add_page(self, products: list[dict[str, Any]]) -> bool:
        """Compare one page of normalized products against the baseline. Returns False when the cap is reached."""
        baseline = self.baseline
        base_vars = baseline.variants
        pool = self._pool
        for prod in products:
            if len(self._seen_vids) >= self.max_variants:
                self.capped = True
                return False
            pid = str(prod.get("product_id") or "")
            if not pid:
                continue
            changed_here = False
            for var in prod.get("variants") or []:
                vid = str(var.get("variant_id") or "")
                if not vid:
                    continue
                raw_price = str(var.get("price") or "0.00")
                raw_cap = str(var.get("compare_at_price") or "")
                new_price = pool.setdefault(raw_price, raw_price)
                new_cap = pool.setdefault(raw_cap, raw_cap)
                new_avail = bool(var.get("available", False))
                self._seen_vids.add(vid)

                if vid in baseline.miss_streaks:
                    self._cleared_miss_vids.add(vid)

                old = base_vars.get(vid)
                change: _Change | None = None
                if old is None:
                    title_raw = str(var.get("title") or "")
                    change = (vid, pool.setdefault(title_raw, title_raw), _CT_ADDED, None, new_price, None, new_cap, None, new_avail)
                else:
                    old_price, old_cap, old_avail = old
                    price_changed = old_price != new_price and Decimal(old_price) != Decimal(new_price)
                    cap_changed = old_cap != new_cap and not (old_cap and new_cap and Decimal(old_cap) == Decimal(new_cap))
                    avail_changed = bool(old_avail) != new_avail
                    if price_changed or cap_changed or avail_changed:
                        title_raw = str(var.get("title") or "")
                        change = (
                            vid,
                            pool.setdefault(title_raw, title_raw),
                            _CHANGE_TYPE_COMBOS[(price_changed, cap_changed, avail_changed)],
                            old_price,
                            new_price,
                            old_cap,
                            new_cap,
                            bool(old_avail),
                            new_avail,
                        )
                if change is not None:
                    self._changes_by_pid.setdefault(pid, []).append(change)
                    changed_here = True
            if changed_here and pid not in self._meta:
                self._meta[pid] = (
                    str(prod.get("handle") or ""),
                    str(prod.get("title") or ""),
                    str(prod.get("product_url") or ""),
                )
        self.variants_seen = len(self._seen_vids)
        return True

    def finalize(self, *, truncated: bool = False) -> DriftComputation:
        """Apply the 2-strike removal rule (ONLY for a complete, uncapped scan) and return the computation."""
        baseline = self.baseline
        now_iso = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
        changes_by_pid = self._changes_by_pid
        next_miss_streaks: dict[str, int] = {}
        complete = not truncated and not self.capped

        if complete:
            seen = self._seen_vids
            for vid in baseline.variants:
                if vid in seen:
                    continue
                new_streak = baseline.miss_streaks.get(vid, 0) + 1
                if new_streak < 2:
                    next_miss_streaks[vid] = 1
                    continue
                old_price, old_cap, old_avail = baseline.variants[vid]
                pid = baseline.variant_products.get(vid, f"unknown:{vid}")
                changes_by_pid.setdefault(pid, []).append(
                    (vid, "", _CT_REMOVED, old_price, None, old_cap, None, bool(old_avail), None)
                )

        comp = DriftComputation(
            baseline=baseline,
            changes_by_pid=changes_by_pid,
            meta=self._meta,
            next_miss_streaks=next_miss_streaks,
            cleared_miss_vids=self._cleared_miss_vids,
            store_domain=self.store_domain,
            detected_at=now_iso,
        )
        # Release the per-scan working set; only compact changes + meta remain inside ``comp``.
        self._seen_vids = set()
        self._changes_by_pid = {}
        self._meta = {}
        return comp


def compute_store_drift(
    baseline: SnapshotState,
    current_products: list[dict[str, Any]],
    *,
    store_domain: str,
    truncated: bool = False,
) -> DriftComputation:
    """Compare a fully materialized product list against the baseline (tests / local CLI convenience wrapper)."""
    acc = DriftAccumulator(baseline, store_domain=store_domain, max_variants=10**12)
    acc.add_page(current_products)
    return acc.finalize(truncated=truncated)


def apply_compact_changes(
    baseline: SnapshotState,
    changes_by_pid: Mapping[str, list[_Change]],
    delivered_product_ids: set[str],
    *,
    next_miss_streaks: Mapping[str, int],
    cleared_miss_vids: set[str],
    updated_at: str = "",
    inplace: bool = False,
) -> SnapshotState:
    """Promote baseline = old baseline + ONLY changes for products actually delivered & billed.

    ``inplace=True`` mutates and returns ``baseline`` (no dict copies) for the final promotion step on large stores.
    """
    next_state = baseline if inplace else baseline.copy()
    next_state.updated_at = updated_at or datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")

    for vid in cleared_miss_vids:
        next_state.miss_streaks.pop(vid, None)
    for vid, streak in next_miss_streaks.items():
        if streak == 1:
            next_state.miss_streaks[vid] = 1

    for pid in delivered_product_ids:
        for vid, _title, ctypes, _op, new_p, _oc, new_c, _oa, new_a in changes_by_pid.get(pid, ()):
            if not vid:
                continue
            if "removed" in ctypes:
                next_state.variants.pop(vid, None)
                next_state.variant_products.pop(vid, None)
                next_state.miss_streaks.pop(vid, None)
            else:
                next_state.variants[vid] = (str(new_p or "0.00"), str(new_c or ""), bool(new_a))
                next_state.variant_products[vid] = pid
                next_state.miss_streaks.pop(vid, None)
    return next_state


def apply_delivered_changes(
    baseline: SnapshotState,
    drift_events: list[dict[str, Any]],
    delivered_product_ids: set[str],
    *,
    next_miss_streaks: Mapping[str, int],
    cleared_miss_vids: set[str],
    updated_at: str = "",
    inplace: bool = False,
) -> SnapshotState:
    """Event-list flavour of :func:`apply_compact_changes` (kept for callers holding materialized drift events)."""
    compact: dict[str, list[_Change]] = {}
    for ev in drift_events:
        pid = str(ev.get("product_id") or "")
        compact[pid] = [
            (
                str(vc.get("variant_id") or ""),
                str(vc.get("variant_title") or ""),
                tuple(vc.get("change_types") or ()),
                vc.get("old_price"),
                vc.get("new_price"),
                vc.get("old_compare_at_price"),
                vc.get("new_compare_at_price"),
                vc.get("old_available"),
                vc.get("new_available"),
            )
            for vc in ev.get("variant_changes") or []
        ]
    return apply_compact_changes(
        baseline,
        compact,
        delivered_product_ids,
        next_miss_streaks=next_miss_streaks,
        cleared_miss_vids=cleared_miss_vids,
        updated_at=updated_at,
        inplace=inplace,
    )