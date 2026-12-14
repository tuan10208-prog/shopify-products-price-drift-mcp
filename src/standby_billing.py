#!/usr/bin/env python3
"""Charge-before-deliver billing for the Apify Standby MCP endpoint.

Contract (stateless MULTI_TENANT Standby):
  * Every billable item (`product_extracted`) is charged BEFORE it is returned in the HTTP response.
  * Delivered items never exceed `charged_count` confirmed by `Actor.charge`.
  * In single-tenant runs, remaining budget is reserved under `_lock` before `Actor.charge` runs outside the lock,
    then settled/refunded under `_lock`.
  * In multi-tenant runs (`is_multi_tenant=True`), no shared `_spent`/`_max_total` cap is applied across
    `request_id` values; missing `X-Actor-Request-ID` or unreadable/failed charges fail closed via BillingError.
  * Synthetic `apify-*` events are never manually charged.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterable, Mapping
from decimal import Decimal
import inspect
import threading
from typing import Any

PRODUCT_EVENT = "product_extracted"
BILLABLE_EVENTS = (PRODUCT_EVENT,)
CHARGE_TIMEOUT_SECS = 30.0


class BillingError(RuntimeError):
    """Raised when a charge cannot be confirmed; guarded data MUST NOT be delivered."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code


def _supports_kwarg(fn: Callable[..., Any], kwarg_name: str) -> bool:
    try:
        sig = inspect.signature(fn)
    except (TypeError, ValueError):
        return False
    for name, param in sig.parameters.items():
        if param.kind == inspect.Parameter.VAR_KEYWORD:
            return True
        if name == kwarg_name and param.kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            return True
    return False


def _read_charge_result(charge_res: Any) -> tuple[int, bool]:
    if charge_res is None:
        return 0, False
    if isinstance(charge_res, Mapping):
        raw_count = charge_res.get("charged_count", 0)
        raw_limit = charge_res.get("event_charge_limit_reached", False)
    else:
        raw_count = getattr(charge_res, "charged_count", 0)
        raw_limit = getattr(charge_res, "event_charge_limit_reached", False)
    try:
        count = max(0, int(raw_count))
    except (TypeError, ValueError):
        count = 0
    return count, bool(raw_limit)


class StandbyBilling:
    """Per-server billing state shared by concurrent Standby MCP requests."""

    def __init__(
        self,
        actor_obj: Any,
        loop: asyncio.AbstractEventLoop | None,
        *,
        required: bool,
        configured_events: set[str],
        event_prices: Mapping[str, Decimal],
        tier_priced_events: Iterable[str] = (),
        max_total_charge_usd: Decimal | None,
        timeout: float = CHARGE_TIMEOUT_SECS,
    ) -> None:
        self._actor = actor_obj
        self._loop = loop
        self.required = required
        self._tier_priced: set[str] = {str(ev) for ev in tier_priced_events if isinstance(ev, str) and ev}
        self._configured = set(configured_events) | self._tier_priced
        self._prices = dict(event_prices)
        self._max_total = max_total_charge_usd
        self._timeout = timeout
        self._spent = Decimal(0)
        self._reserved = Decimal(0)
        self._lock = threading.Lock()

    def _get_charging_manager(self) -> Any:
        get_cm = getattr(self._actor, "get_charging_manager", None)
        if not callable(get_cm):
            return None
        return get_cm()

    @property
    def is_multi_tenant(self) -> bool:
        try:
            cm = self._get_charging_manager()
        except Exception:  # noqa: BLE001
            return False
        return getattr(cm, "is_multi_tenant", False) is True

    def is_event_billable(self, event_name: str) -> bool:
        if str(event_name or "").startswith("apify-"):
            return False
        return self.required and ((not self._configured) or event_name in self._configured)

    def is_ready(self) -> bool:
        """True iff PPE charging is configured and Standby billable events have valid flat or multi-tenant tier prices."""
        if not self.required:
            return False
        is_mt = self.is_multi_tenant
        return all(
            (ev in self._prices and self._prices[ev].is_finite() and self._prices[ev] >= 0)
            or (is_mt and ev in self._tier_priced)
            for ev in BILLABLE_EVENTS
        )

    def session(self, request_id: str) -> "BillingSession":
        return BillingSession(self, request_id)

    def _affordable_locked(self, cm: Any, event_name: str, wanted: int) -> int:
        limit: int | None = None
        price = self._prices.get(event_name)
        if cm is not None:
            reached = getattr(cm, "is_event_charge_limit_reached", None)
            if callable(reached) and reached(event_name):
                return 0
            get_cm_max = getattr(cm, "get_max_total_charge_usd", None)
            get_cm_spent = getattr(cm, "calculate_total_charged_amount", None)
            if callable(get_cm_max) and callable(get_cm_spent) and price is not None and price > 0:
                cm_max = get_cm_max()
                cm_spent = get_cm_spent()
                if isinstance(cm_max, Decimal) and cm_max.is_finite() and isinstance(cm_spent, Decimal):
                    rem_cm = max(Decimal(0), cm_max - cm_spent - self._reserved)
                    cm_local = int(rem_cm // price)
                    limit = cm_local if limit is None else min(limit, cm_local)
            else:
                max_fn = getattr(cm, "calculate_max_event_charge_count_within_limit", None)
                if callable(max_fn):
                    cm_limit = max_fn(event_name)
                    if isinstance(cm_limit, int) and not isinstance(cm_limit, bool):
                        if price is not None and price > 0 and self._reserved > 0:
                            rem_usd = max(Decimal(0), Decimal(cm_limit) * price - self._reserved)
                            cm_limit = int(rem_usd // price)
                        limit = max(0, cm_limit) if limit is None else min(limit, max(0, cm_limit))
        if self._max_total is not None and price is not None and price > 0:
            local = int(max(Decimal(0), self._max_total - self._spent - self._reserved) // price)
            limit = local if limit is None else min(limit, local)
        return wanted if limit is None else max(0, min(wanted, limit))

    def charge(
        self,
        event_name: str,
        count: int,
        request_id: str,
        *,
        idempotency_key: str | None = None,
    ) -> int:
        if str(event_name or "").startswith("apify-"):
            raise BillingError("forbidden_event", f"Synthetic event '{event_name}' must never be manually charged")
        if count <= 0:
            return 0
        if self._loop is None or not hasattr(self._actor, "charge"):
            raise BillingError("billing_unavailable", "billing is required but no Actor charging channel is available")

        clean_req_id = str(request_id or "").strip()
        reserved_usd = Decimal(0)
        price = self._prices.get(event_name)

        with self._lock:
            try:
                cm = self._get_charging_manager()
            except BillingError:
                raise
            except Exception as exc:  # noqa: BLE001
                raise BillingError("billing_failed", f"get_charging_manager() failed: {type(exc).__name__}: {exc}") from exc

            is_mt = getattr(cm, "is_multi_tenant", False) is True
            if is_mt:
                if not clean_req_id:
                    raise BillingError(
                        "missing_request_id",
                        "Multi-tenant billing requires a non-empty X-Actor-Request-ID header",
                    )
                if not _supports_kwarg(self._actor.charge, "request_id"):
                    raise BillingError(
                        "billing_unavailable",
                        "Multi-tenant Actor.charge must accept request_id",
                    )
                allowed = count
            else:
                try:
                    allowed = self._affordable_locked(cm, event_name, count)
                except BillingError:
                    raise
                except Exception as exc:  # noqa: BLE001
                    raise BillingError("billing_failed", f"budget check failed: {type(exc).__name__}: {exc}") from exc
                if allowed <= 0:
                    return 0
                if price is not None and price > 0:
                    reserved_usd = price * allowed
                    self._reserved += reserved_usd

        charge_kwargs: dict[str, Any] = {"count": allowed}
        if clean_req_id and _supports_kwarg(self._actor.charge, "request_id"):
            charge_kwargs["request_id"] = clean_req_id
        clean_idem = str(idempotency_key).strip() if idempotency_key is not None else ""
        if clean_idem and _supports_kwarg(self._actor.charge, "idempotency_key"):
            charge_kwargs["idempotency_key"] = clean_idem

        res: Any = None
        call_exc: BaseException | None = None
        try:
            fut = asyncio.run_coroutine_threadsafe(
                self._actor.charge(event_name, **charge_kwargs),
                self._loop,
            )
            try:
                res = fut.result(timeout=self._timeout)
            except BaseException:
                fut.cancel()
                raise
        except BaseException as exc:
            call_exc = exc

        if call_exc is not None:
            if reserved_usd > 0:
                with self._lock:
                    self._reserved = max(Decimal(0), self._reserved - reserved_usd)
            if isinstance(call_exc, BillingError):
                raise call_exc
            if isinstance(call_exc, Exception):
                raise BillingError(
                    "billing_failed",
                    f"charge({event_name}) failed: {type(call_exc).__name__}: {call_exc}",
                ) from call_exc
            raise call_exc

        if is_mt and (res is None or (not isinstance(res, Mapping) and not hasattr(res, "charged_count"))):
            raise BillingError("billing_failed", f"charge({event_name}) returned unreadable result in multi-tenant mode")

        charged, _limit = _read_charge_result(res)
        charged = min(charged, allowed)

        with self._lock:
            if not is_mt:
                if reserved_usd > 0:
                    self._reserved = max(Decimal(0), self._reserved - reserved_usd)
                if price is not None and price > 0 and charged > 0:
                    self._spent += price * charged

        return charged


class BillingSession:
    """Billing handle for ONE Standby tools/call (one X-Actor-Request-ID)."""

    def __init__(self, billing: StandbyBilling, request_id: str) -> None:
        self._billing = billing
        self.request_id = str(request_id or "").strip()
        self.budget_exhausted = False
        self._seq = 0
        self._seq_lock = threading.Lock()

    def _next_idempotency_key(self, event_name: str) -> str | None:
        with self._seq_lock:
            self._seq += 1
            seq = self._seq
        if not self.request_id:
            return None
        return f"{self.request_id}:{event_name}:{seq}"

    def charge_products(self, count: int) -> int:
        if count <= 0:
            return 0
        if not self._billing.is_event_billable(PRODUCT_EVENT):
            return count
        if self.budget_exhausted:
            return 0
        idem_key = self._next_idempotency_key(PRODUCT_EVENT)
        charged = self._billing.charge(PRODUCT_EVENT, count, self.request_id, idempotency_key=idem_key)
        if charged < count:
            self.budget_exhausted = True
        return charged
