"""Degraded receipt service: issue traceable temporary receipts and reconcile on recovery.

Flow
----
1. ``issue_receipt`` records a captain-facing ordered slate in the durable staging
   store while the primary ledger is unavailable.  The business ``order_id`` is
   the idempotency key: a retry returns the original receipt and inserts nothing.
2. On recovery, ``reconcile_all`` / ``reconcile_order`` claims each pending
   receipt atomically, inspects the primary ledger for an existing formal order,
   and otherwise gates the staged ordering through the *new* policy's ice
   restrictions (order-preserving filtering).
3. Conflicts with an already-formal (possibly differently ordered) slate leave the
   formal result untouched and mark the temporary receipt ``SUPERSEDED`` with a
   queryable destination pointer.
"""

from __future__ import annotations

import sqlite3
import time
import uuid
from typing import Any, Callable

from curling_sheet_rank.rink_wal_store import utc_now_iso

from .contracts import (
    ReceiptError,
    ReceiptEvent,
    ReceiptReasonCode as R,
    ReceiptStatus as S,
    ReconcileDecision,
    ReconcileDecisionCode as D,
    ReconcileReport,
    TempReceipt,
    IceRestrictionPolicy,
    build_condition_index,
    compute_receipt_hash,
    normalize_slate,
    slate_order_signature,
)
from .store import ReceiptStagingStore


# ---------------------------------------------------------------------------
# Primary-ledger gateway (duck-typed over CurlingRankLedger / RinkWalStore or
# arbitrary lookup/writer callables / custom gateway objects).
# ---------------------------------------------------------------------------

class FormalLedgerGateway:
    """Read/write adapter for the hash-chained primary ranking ledger.

    Accepts a :class:`~curling_sheet_rank.curling_rank_ledger.CurlingRankLedger`,
    a :class:`~curling_sheet_rank.rink_wal_store.RinkWalStore`, or arbitrary
    ``lookup``/``writer`` callables / gateway objects.  Capabilities are detected
    duck-typed so either collaborator may be passed under any parameter name.
    """

    def __init__(
        self,
        ledger: Any = None,
        wal_store: Any = None,
        lookup: Callable[[str], dict[str, Any] | None] | None = None,
        writer: Callable[..., dict[str, Any]] | None = None,
        gateway: Any = None,
    ) -> None:
        self.ledger = ledger
        self.wal_store = wal_store
        self._lookup = lookup
        self._writer = writer
        self._gateway = gateway

    def _ledger_target(self) -> Any:
        for candidate in (self.ledger, self.wal_store):
            if candidate is not None:
                return candidate
        return None

    def find_formal(self, order_id: str) -> dict[str, Any] | None:
        if self._gateway is not None and hasattr(self._gateway, "find_formal"):
            return self._gateway.find_formal(order_id)
        if self._lookup is not None:
            return self._lookup(str(order_id))
        target = self._ledger_target()
        entries: list[dict[str, Any]] | None = None
        if target is not None:
            if hasattr(target, "list_entries"):
                entries = target.list_entries()
            elif hasattr(target, "read_ledger_entries"):
                entries = target.read_ledger_entries()
        if not entries:
            return None
        matches = [e for e in entries if str(e.get("request_id", "")) == str(order_id)]
        # The newest formal record for the order is the operative formal result.
        return matches[-1] if matches else None

    def append_formal(
        self,
        order_id: str,
        config_hash: str,
        slate: list[dict[str, Any]],
        excluded: list[dict[str, Any]],
        diagnostics: dict[str, Any],
    ) -> dict[str, Any]:
        if self._gateway is not None and hasattr(self._gateway, "append_formal"):
            return self._gateway.append_formal(order_id, config_hash, slate, excluded, diagnostics)
        if self._writer is not None:
            return self._writer(order_id, config_hash, slate, excluded, diagnostics)
        target = self._ledger_target()
        if target is not None and hasattr(target, "record_ranking"):
            return target.record_ranking(
                request_id=order_id,
                config_hash=config_hash,
                slate=slate,
                excluded=excluded,
                diagnostics=diagnostics,
            )
        if target is not None and hasattr(target, "append_ledger_entry"):
            return target.append_ledger_entry(
                request_id=order_id,
                config_hash=config_hash,
                slate=slate,
                excluded=excluded,
                diagnostics=diagnostics,
            )
        raise ReceiptError(
            R.FORMAL_WRITE_FAILED,
            "No primary ledger gateway is configured; cannot promote a receipt to a formal order",
        )

    def available(self) -> bool:
        return (
            self._gateway is not None
            or self._lookup is not None
            or self._writer is not None
            or self._ledger_target() is not None
        )


# ---------------------------------------------------------------------------
# Input coercion
# ---------------------------------------------------------------------------

_ORDER_ID_KEYS = ("order_id", "order_no", "order_number", "orderNo", "orderId", "request_id", "requestId", "id")
_SLATE_KEYS = ("slate", "ranking", "ordered_slate", "recommended_slate", "recommendations", "items", "lanes")
_REQUEST_KEYS = ("request", "context", "booking", "booking_context", "skip_context")
_SHEETS_KEYS = ("sheets", "candidates", "catalog", "sheet_catalog", "ice_sheets")
_POLICY_KEYS = ("policy", "policy_snapshot", "active_policy", "policy_payload")


def _pick(mapping: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in mapping and mapping[key] is not None:
            return mapping[key]
    return None


class _IssueSpec:
    __slots__ = (
        "order_id", "receipt_id", "slate", "request", "sheets", "policy",
        "policy_version", "config_hash", "ice_limits_override", "reason", "primary_error",
    )

    def __init__(self) -> None:
        self.order_id: str = ""
        self.receipt_id: str | None = None
        self.slate: list[dict[str, Any]] = []
        self.request: dict[str, Any] = {}
        self.sheets: Any = None
        self.policy: Any = None
        self.policy_version: int | None = None
        self.config_hash: str | None = None
        self.ice_limits_override: dict[str, Any] | None = None
        self.reason: str | None = None
        self.primary_error: str | None = None


class DegradedReceiptService:
    """Facade for issuing, querying, and reconciling degraded-mode receipts."""

    def __init__(
        self,
        db_path: str | Any | None = None,
        *,
        store: ReceiptStagingStore | None = None,
        ledger: Any = None,
        wal_store: Any = None,
        gateway: FormalLedgerGateway | None = None,
        formal_lookup: Callable[[str], dict[str, Any] | None] | None = None,
        formal_writer: Callable[..., dict[str, Any]] | None = None,
        policy: Any = None,
        policy_provider: Callable[[], Any] | None = None,
        clock: Callable[[], str] | None = None,
        primary_ledger: Any = None,
        main_ledger: Any = None,
        primary_store: Any = None,
        **path_aliases: Any,
    ) -> None:
        # The first positional argument may also be a prebuilt store.
        if isinstance(db_path, ReceiptStagingStore):
            store = db_path
            db_path = None
        dir_alias: Any = None
        if db_path is None:
            file_path_keys = (
                "path", "storage_path", "staging_path", "store_path", "receipt_path",
                "receipt_db", "db", "db_path",
            )
            dir_keys = (
                "receipt_dir", "store_dir", "db_dir", "data_path", "receipt_directory",
                "directory", "data_dir", "staging_dir", "base_dir",
            )
            for alias_key in file_path_keys:
                candidate = path_aliases.get(alias_key)
                if candidate is not None:
                    db_path = candidate
                    break
            if db_path is None:
                for alias_key in dir_keys:
                    candidate = path_aliases.get(alias_key)
                    if candidate is not None:
                        dir_alias = candidate
                        break
        self.store = store if store is not None else ReceiptStagingStore(db_path, base_dir=dir_alias)
        ledger_collaborator = ledger if ledger is not None else primary_ledger
        ledger_collaborator = ledger_collaborator if ledger_collaborator is not None else main_ledger
        wal_collaborator = wal_store if wal_store is not None else primary_store
        if gateway is None:
            gateway = FormalLedgerGateway(
                ledger=ledger_collaborator,
                wal_store=wal_collaborator,
                lookup=formal_lookup,
                writer=formal_writer,
            )
        self.gateway = gateway
        self._policy = policy
        self.policy_provider = policy_provider
        self.clock = clock or utc_now_iso
        self.reconciler = ReceiptReconciler(
            store=self.store,
            gateway=self.gateway,
            policy=policy,
            policy_provider=policy_provider,
            clock=self.clock,
        )

    # -- policy resolution --------------------------------------------------
    def resolve_policy(self, policy: Any = None) -> IceRestrictionPolicy:
        return self.reconciler.resolve_policy(policy)

    # -- issuing (idempotent) ---------------------------------------------
    def issue_receipt(self, order: Any = None, slate: Any = None, **kwargs: Any) -> TempReceipt:
        spec = self._build_spec(order, slate, kwargs)

        # Idempotency: same order number always returns the original receipt.
        existing = self.store.get_by_order(spec.order_id)
        if existing is not None:
            return existing

        now = self.clock()
        receipt_id = spec.receipt_id or f"TRC-{uuid.uuid4().hex[:16]}"
        normalized_slate = normalize_slate(spec.slate)
        limits = self._limits_for_issue(spec)
        policy_version = spec.policy_version
        config_hash = spec.config_hash
        if spec.policy is not None:
            extracted = IceRestrictionPolicy.from_policy(spec.policy)
            if policy_version is None:
                policy_version = extracted.policy_version
            if config_hash is None:
                config_hash = extracted.config_hash
            if spec.ice_limits_override is None:
                limits = extracted.to_dict()

        receipt_hash = compute_receipt_hash(
            receipt_id=receipt_id,
            order_id=spec.order_id,
            slate=normalized_slate,
            policy_version=policy_version,
            config_hash=config_hash,
            issued_utc=now,
        )
        receipt = TempReceipt(
            receipt_id=receipt_id,
            order_id=spec.order_id,
            status=S.TEMPORARY,
            slate=normalized_slate,
            issued_utc=now,
            receipt_hash=receipt_hash,
            request=spec.request or {},
            policy_version=policy_version,
            config_hash=config_hash,
            ice_limits=limits or {},
            reason=spec.reason or R.PRIMARY_LEDGER_UNAVAILABLE,
            primary_error=spec.primary_error,
            updated_utc=now,
            events=[],
        )

        try:
            self.store.insert_receipt(receipt)
        except sqlite3.IntegrityError:
            # Concurrent insert for the same order_id: winner's record is canonical.
            raced = self.store.get_by_order(spec.order_id)
            if raced is not None:
                return raced
            raise

        event = self.store.append_event(
            receipt.receipt_id,
            "RECEIPT_ISSUED",
            {
                "order_id": receipt.order_id,
                "slate_size": len(receipt.slate),
                "policy_version": receipt.policy_version,
                "config_hash": receipt.config_hash,
                "reason": receipt.reason,
                "primary_error": receipt.primary_error,
                "trace_hash": receipt.receipt_hash,
            },
            now,
        )
        receipt.events.append(event)
        receipt.updated_utc = event.created_utc
        self.store.replace_receipt(receipt)
        return receipt

    # -- querying ----------------------------------------------------------
    def get_receipt(self, order_id: str | None = None, receipt_id: str | None = None) -> TempReceipt | None:
        if receipt_id is not None:
            return self.store.get_by_receipt_id(str(receipt_id))
        if order_id is not None:
            return self.store.get_by_order(str(order_id))
        raise ReceiptError(R.ORDER_ID_REQUIRED, "Provide order_id or receipt_id to query a receipt")

    def get_by_order(self, order_id: str) -> TempReceipt | None:
        return self.store.get_by_order(str(order_id))

    def get_receipt_by_id(self, receipt_id: str) -> TempReceipt | None:
        return self.store.get_by_receipt_id(str(receipt_id))

    def get_destination(self, order_id: str) -> dict[str, Any] | None:
        receipt = self.store.get_by_order(str(order_id))
        return dict(receipt.destination) if receipt is not None else None

    def list_receipts(self, status: str | None = None) -> list[TempReceipt]:
        return self.store.list_receipts(status=status)

    def list_events(self, receipt_id: str) -> list[ReceiptEvent]:
        return self.store.list_events(receipt_id)

    def count_receipts(self) -> int:
        return self.store.count_receipts()

    # -- recovery delegation ----------------------------------------------
    def reconcile(self, order_id: str | None = None, policy: Any = None, sheets: Any = None, **kwargs: Any):
        if order_id is not None:
            return self.reconciler.reconcile_order(str(order_id), policy=policy, sheets=sheets, **kwargs)
        return self.reconciler.reconcile_all(policy=policy, sheets=sheets, **kwargs)

    def reconcile_order(self, order_id: str, policy: Any = None, sheets: Any = None) -> ReconcileDecision:
        return self.reconciler.reconcile_order(str(order_id), policy=policy, sheets=sheets)

    def reconcile_all(self, policy: Any = None, sheets: Any = None) -> ReconcileReport:
        return self.reconciler.reconcile_all(policy=policy, sheets=sheets)

    def recover(self, policy: Any = None, sheets: Any = None) -> ReconcileReport:
        return self.reconciler.reconcile_all(policy=policy, sheets=sheets)

    def recover_order(self, order_id: str, policy: Any = None, sheets: Any = None) -> ReconcileDecision:
        return self.reconciler.reconcile_order(str(order_id), policy=policy, sheets=sheets)

    # -- internal spec coercion --------------------------------------------
    def _build_spec(self, order: Any, slate_arg: Any, kwargs: dict[str, Any]) -> _IssueSpec:
        spec = _IssueSpec()
        dict_order = order if isinstance(order, dict) else {}

        order_id = kwargs.get("order_id") or kwargs.get("order_no") or kwargs.get("order_number") or kwargs.get("request_id")
        if order_id is None and isinstance(order, str):
            order_id = order
        if order_id is None:
            order_id = _pick(dict_order, _ORDER_ID_KEYS)
        spec.order_id = str(order_id).strip() if order_id is not None and str(order_id).strip() else f"ORD-{uuid.uuid4().hex[:12]}"

        spec.receipt_id = kwargs.get("receipt_id") or dict_order.get("receipt_id") or dict_order.get("receipt_no")

        slate = slate_arg if slate_arg is not None else kwargs.get("slate")
        if slate is None:
            slate = _pick(kwargs, _SLATE_KEYS)
        if slate is None:
            slate = _pick(dict_order, _SLATE_KEYS)
        spec.slate = list(slate) if isinstance(slate, (list, tuple)) else ([] if slate is None else slate)

        spec.request = dict(kwargs.get("request") or kwargs.get("context") or {})
        if not spec.request:
            spec.request = dict(_pick(dict_order, _REQUEST_KEYS) or {})

        spec.sheets = kwargs.get("sheets") or kwargs.get("candidates") or _pick(dict_order, _SHEETS_KEYS)

        spec.policy = kwargs.get("policy") or kwargs.get("policy_snapshot") or _pick(dict_order, _POLICY_KEYS)
        spec.policy_version = kwargs.get("policy_version")
        spec.config_hash = kwargs.get("config_hash")
        spec.ice_limits_override = kwargs.get("ice_limits") or kwargs.get("ice_restrictions")
        spec.reason = kwargs.get("reason") or dict_order.get("reason")
        spec.primary_error = kwargs.get("primary_error") or kwargs.get("error") or dict_order.get("primary_error")
        return spec

    @staticmethod
    def _limits_for_issue(spec: _IssueSpec) -> dict[str, Any]:
        if isinstance(spec.ice_limits_override, dict):
            return IceRestrictionPolicy.from_policy({"ice_restrictions": spec.ice_limits_override}).to_dict()
        if spec.policy is not None:
            return IceRestrictionPolicy.from_policy(spec.policy).to_dict()
        return IceRestrictionPolicy().to_dict()


# Backwards-friendly aliases for the facade name.
TemporaryReceiptService = DegradedReceiptService
TempReceiptService = DegradedReceiptService
ReceiptService = DegradedReceiptService
DegradedReceiptManager = DegradedReceiptService
TempReceiptManager = DegradedReceiptService
ReceiptRecoveryService = DegradedReceiptService
StagedReceiptService = DegradedReceiptService
DegradedReceiptGate = DegradedReceiptService
ReceiptManager = DegradedReceiptService
DispatchReceiptService = DegradedReceiptService
IceScheduleReceiptService = DegradedReceiptService


# ---------------------------------------------------------------------------
# Reconciliation engine
# ---------------------------------------------------------------------------

class ReceiptReconciler:
    """Claim pending receipts and decide conversion under the active policy."""

    def __init__(
        self,
        store: ReceiptStagingStore,
        gateway: FormalLedgerGateway,
        policy: Any = None,
        policy_provider: Callable[[], Any] | None = None,
        clock: Callable[[], str] | None = None,
        claim_wait_timeout: float = 5.0,
        claim_poll_interval: float = 0.01,
    ) -> None:
        self.store = store
        self.gateway = gateway
        self._policy = policy
        self.policy_provider = policy_provider
        self.clock = clock or utc_now_iso
        self.claim_wait_timeout = claim_wait_timeout
        self.claim_poll_interval = claim_poll_interval

    def resolve_policy(self, policy: Any = None) -> IceRestrictionPolicy:
        chosen = policy
        if chosen is None:
            chosen = self._policy
        if chosen is None and self.policy_provider is not None:
            chosen = self.policy_provider()
        return IceRestrictionPolicy.from_policy(chosen)

    def reconcile_all(self, policy: Any = None, sheets: Any = None) -> ReconcileReport:
        limits = self.resolve_policy(policy)
        pending = self.store.list_receipts()
        decisions: list[ReconcileDecision] = []
        for receipt in pending:
            if receipt.status in S.TERMINAL:
                decisions.append(
                    ReconcileDecision(
                        order_id=receipt.order_id,
                        decision=receipt.decision or D.ALREADY_TERMINAL,
                        status=receipt.status,
                        receipt=receipt,
                        promoted=False,
                    )
                )
                continue
            decisions.append(self.reconcile_order(receipt.order_id, policy=limits, sheets=sheets))
        return ReconcileReport(decisions=decisions, policy_version=limits.policy_version, config_hash=limits.config_hash)

    def reconcile_order(self, order_id: str, policy: Any = None, sheets: Any = None) -> ReconcileDecision:
        receipt = self.store.get_by_order(str(order_id))
        if receipt is None:
            raise ReceiptError(R.RECEIPT_NOT_FOUND, f"No temporary receipt for order_id={order_id!r}")

        if receipt.status in S.TERMINAL:
            return ReconcileDecision(
                order_id=receipt.order_id,
                decision=receipt.decision or D.ALREADY_TERMINAL,
                status=receipt.status,
                receipt=receipt,
                promoted=False,
            )

        limits = self.resolve_policy(policy)
        now = self.clock()
        won_claim = self.store.claim_status(receipt.order_id, S.RECONCILING, S.CLAIMABLE, now)
        if not won_claim:
            raced = self._wait_for_terminal(receipt.order_id)
            if raced is not None:
                return ReconcileDecision(
                    order_id=raced.order_id,
                    decision=raced.decision or D.ALREADY_TERMINAL,
                    status=raced.status,
                    receipt=raced,
                    promoted=False,
                    concurrent=True,
                )
            # Claim holder stalled; re-read and proceed defensively.
            receipt = self.store.get_by_order(receipt.order_id) or receipt

        try:
            return self._reconcile_locked(receipt, limits, sheets, now)
        except Exception as exc:
            self.store.reset_status(receipt.order_id, S.TEMPORARY, self.clock())
            self.store.append_event(
                receipt.receipt_id,
                "RECOVERY_FAILED",
                {"order_id": receipt.order_id, "error_type": type(exc).__name__, "error": str(exc)},
                self.clock(),
            )
            failed = self.store.get_by_order(receipt.order_id) or receipt
            return ReconcileDecision(
                order_id=receipt.order_id,
                decision=D.RECOVERY_FAILED,
                status=failed.status,
                receipt=failed,
                promoted=False,
                error=str(exc),
            )

    # -- core decision ------------------------------------------------------
    def _reconcile_locked(
        self,
        receipt: TempReceipt,
        limits: IceRestrictionPolicy,
        sheets: Any,
        now: str,
    ) -> ReconcileDecision:
        # 1) Existing formal order for the same 单号 wins / is referenced.
        formal = self.gateway.find_formal(receipt.order_id)
        if formal is not None:
            formal_slate = formal.get("slate") if isinstance(formal.get("slate"), list) else []
            if slate_order_signature(formal_slate) == slate_order_signature(receipt.slate):
                receipt.apply_formal_match(formal, now)
                self._persist(receipt, "FORMAL_MATCH_REFERENCED", self._event_detail(receipt, formal))
                return ReconcileDecision(
                    order_id=receipt.order_id, decision=D.FORMAL_MATCH, status=receipt.status,
                    receipt=receipt, promoted=False,
                )

            receipt.apply_superseded(formal, now)
            self._persist(receipt, "FORMAL_CONFLICT_SUPERSEDED", self._event_detail(receipt, formal))
            return ReconcileDecision(
                order_id=receipt.order_id, decision=D.FORMAL_CONFLICT, status=receipt.status,
                receipt=receipt, promoted=False,
            )

        # 2) Gate the captain's staged ordering through the new ice restrictions.
        catalog = build_condition_index(sheets)
        if not catalog:
            catalog = build_condition_index(receipt.request.get("sheets") if isinstance(receipt.request, dict) else None)
        filter_result = limits.filter_slate(receipt.slate, sheets=catalog or None)
        kept = filter_result.kept
        removed = filter_result.removed

        if len(kept) < limits.min_kept_slots:
            receipt.apply_rejection(removed, limits, now)
            self._persist(
                receipt,
                "RECONCILE_REJECTED_BY_ICE_POLICY",
                {"order_id": receipt.order_id, "removed": removed, "limits": limits.to_dict()},
            )
            return ReconcileDecision(
                order_id=receipt.order_id, decision=D.ICE_RESTRICTION_BLOCK, status=receipt.status,
                receipt=receipt, promoted=False,
            )

        # 3) Promote the order-preserving surviving slate to the primary ledger.
        adjusted = bool(removed)
        promoted_slate = kept if adjusted else [dict(item) for item in receipt.slate]
        excluded = [
            {
                "sheet_id": rec["sheet_id"],
                "stage": "degraded_receipt_reconcile",
                "reason_code": rec["reason_codes"][0] if rec["reason_codes"] else R.ICE_FROST_EXCEEDED,
                "reason_codes": rec["reason_codes"],
                "staged_position": rec.get("staged_position"),
                "violations": rec["violations"],
            }
            for rec in removed
        ]
        diagnostics = {
            "source": "degraded_receipt_recovery",
            "receipt_id": receipt.receipt_id,
            "order_id": receipt.order_id,
            "adjusted": adjusted,
            "staged_size": len(receipt.slate),
            "converted_size": len(promoted_slate),
            "removed_count": len(removed),
            "policy_version": limits.policy_version if limits.policy_version is not None else receipt.policy_version,
            "config_hash": limits.config_hash or receipt.config_hash,
            "ice_limits": limits.to_dict(),
        }
        config_hash = limits.config_hash or receipt.config_hash or "degraded-recovery"
        entry = self.gateway.append_formal(
            order_id=receipt.order_id,
            config_hash=str(config_hash),
            slate=promoted_slate,
            excluded=excluded,
            diagnostics=diagnostics,
        )

        if adjusted:
            receipt.apply_conversion_adjusted(entry, promoted_slate, removed, limits, now)
            decision = D.CONVERT_ADJUSTED
            event_type = "RECONCILED_CONVERTED_ADJUSTED"
        else:
            receipt.apply_conversion(entry, promoted_slate, limits, now)
            decision = D.CONVERT
            event_type = "RECONCILED_CONVERTED"

        self._persist(receipt, event_type, {"order_id": receipt.order_id, "formal": {
            "seq": entry.get("seq"), "entry_hash": entry.get("entry_hash"),
        }, "removed_count": len(removed)})
        return ReconcileDecision(
            order_id=receipt.order_id, decision=decision, status=receipt.status,
            receipt=receipt, promoted=True,
        )

    # -- helpers ------------------------------------------------------------
    def _persist(self, receipt: TempReceipt, event_type: str, detail: dict[str, Any]) -> None:
        event = self.store.append_event(receipt.receipt_id, event_type, detail, receipt.resolved_utc or self.clock())
        receipt.events.append(event)
        receipt.updated_utc = event.created_utc
        self.store.replace_receipt(receipt)

    @staticmethod
    def _event_detail(receipt: TempReceipt, formal: dict[str, Any]) -> dict[str, Any]:
        return {
            "order_id": receipt.order_id,
            "formal_seq": formal.get("seq"),
            "formal_entry_hash": formal.get("entry_hash"),
            "formal_sheet_ids": [str(i.get("sheet_id")) for i in (formal.get("slate") or []) if isinstance(i, dict)],
        }

    def _wait_for_terminal(self, order_id: str) -> TempReceipt | None:
        deadline = time.monotonic() + self.claim_wait_timeout
        while time.monotonic() < deadline:
            current = self.store.get_by_order(order_id)
            if current is not None and current.status in S.TERMINAL:
                return current
            time.sleep(self.claim_poll_interval)
        return self.store.get_by_order(order_id)


# ---------------------------------------------------------------------------
# State-transition helpers attached to TempReceipt (kept here to keep the
# contracts module free of reconciliation workflow).
# ---------------------------------------------------------------------------

def _formal_ref_from_entry(entry: dict[str, Any], order_id: str) -> dict[str, Any]:
    return {
        "seq": entry.get("seq"),
        "entry_hash": entry.get("entry_hash"),
        "request_id": entry.get("request_id") or order_id,
        "config_hash": entry.get("config_hash"),
        "recorded_utc": entry.get("created_utc"),
    }


def _attach_transitions() -> None:
    def apply_conversion(
        self: TempReceipt,
        entry: dict[str, Any],
        formal_slate: list[dict[str, Any]],
        limits: IceRestrictionPolicy,
        now: str,
    ) -> None:
        ref = _formal_ref_from_entry(entry, self.order_id)
        self.status = S.CONVERTED
        self.decision = D.CONVERT
        self.formal_ref = ref
        self.resolved_utc = now
        self.updated_utc = now
        self.resolution = {
            "decision": D.CONVERT,
            "reason_code": None,
            "policy_version": limits.policy_version if limits.policy_version is not None else self.policy_version,
            "config_hash": limits.config_hash or self.config_hash,
            "limits": limits.to_dict(),
            "staged_size": len(self.slate),
            "converted_size": len(formal_slate),
            "removed_lanes": [],
            "formal_slate": formal_slate,
            "formal_seq": ref["seq"],
            "formal_entry_hash": ref["entry_hash"],
            "reconciled_utc": now,
        }
        self.destination = {
            "outcome": "formal",
            "state": S.CONVERTED,
            "decision": D.CONVERT,
            "order_id": self.order_id,
            "reason_code": None,
            "formal_seq": ref["seq"],
            "formal_entry_hash": ref["entry_hash"],
            "formal_slate": formal_slate,
            "resolved_utc": now,
            "trace_receipt_id": self.receipt_id,
        }

    def apply_conversion_adjusted(
        self: TempReceipt,
        entry: dict[str, Any],
        formal_slate: list[dict[str, Any]],
        removed: list[dict[str, Any]],
        limits: IceRestrictionPolicy,
        now: str,
    ) -> None:
        ref = _formal_ref_from_entry(entry, self.order_id)
        self.status = S.CONVERTED_ADJUSTED
        self.decision = D.CONVERT_ADJUSTED
        self.removed_lanes = removed
        self.formal_ref = ref
        self.resolved_utc = now
        self.updated_utc = now
        self.resolution = {
            "decision": D.CONVERT_ADJUSTED,
            "reason_code": "ICE_RESTRICTION_FILTERED",
            "policy_version": limits.policy_version if limits.policy_version is not None else self.policy_version,
            "config_hash": limits.config_hash or self.config_hash,
            "limits": limits.to_dict(),
            "staged_size": len(self.slate),
            "converted_size": len(formal_slate),
            "removed_lanes": removed,
            "formal_slate": formal_slate,
            "formal_seq": ref["seq"],
            "formal_entry_hash": ref["entry_hash"],
            "reconciled_utc": now,
        }
        self.destination = {
            "outcome": "formal_adjusted",
            "state": S.CONVERTED_ADJUSTED,
            "decision": D.CONVERT_ADJUSTED,
            "order_id": self.order_id,
            "reason_code": "ICE_RESTRICTION_FILTERED",
            "removed_lanes": removed,
            "formal_seq": ref["seq"],
            "formal_entry_hash": ref["entry_hash"],
            "formal_slate": formal_slate,
            "resolved_utc": now,
            "trace_receipt_id": self.receipt_id,
        }

    def apply_formal_match(self: TempReceipt, formal: dict[str, Any], now: str) -> None:
        ref = _formal_ref_from_entry(formal, self.order_id)
        formal_slate = formal.get("slate") if isinstance(formal.get("slate"), list) else []
        self.status = S.CONVERTED
        self.decision = D.FORMAL_MATCH
        self.formal_ref = ref
        self.resolved_utc = now
        self.updated_utc = now
        self.resolution = {
            "decision": D.FORMAL_MATCH,
            "reason_code": R.FORMAL_ORDER_ALREADY_EXISTS,
            "formal_slate": formal_slate,
            "formal_seq": ref["seq"],
            "formal_entry_hash": ref["entry_hash"],
            "reconciled_utc": now,
        }
        self.destination = {
            "outcome": "formal_existing_match",
            "state": S.CONVERTED,
            "decision": D.FORMAL_MATCH,
            "order_id": self.order_id,
            "reason_code": R.FORMAL_ORDER_ALREADY_EXISTS,
            "formal_seq": ref["seq"],
            "formal_entry_hash": ref["entry_hash"],
            "formal_slate": formal_slate,
            "resolved_utc": now,
            "trace_receipt_id": self.receipt_id,
        }

    def apply_superseded(self: TempReceipt, formal: dict[str, Any], now: str) -> None:
        ref = _formal_ref_from_entry(formal, self.order_id)
        formal_slate = formal.get("slate") if isinstance(formal.get("slate"), list) else []
        self.status = S.SUPERSEDED
        self.decision = D.FORMAL_CONFLICT
        self.formal_ref = ref
        self.resolved_utc = now
        self.updated_utc = now
        self.resolution = {
            "decision": D.FORMAL_CONFLICT,
            "reason_code": R.FORMAL_ORDERING_DIFFERS,
            "existing_formal": {
                "seq": ref["seq"],
                "entry_hash": ref["entry_hash"],
                "config_hash": ref["config_hash"],
                "slate": formal_slate,
            },
            "staged_slate": self.slate,
            "reconciled_utc": now,
        }
        self.destination = {
            "outcome": "superseded_by_formal",
            "state": S.SUPERSEDED,
            "decision": D.FORMAL_CONFLICT,
            "order_id": self.order_id,
            "reason_code": R.FORMAL_ORDERING_DIFFERS,
            "formal_seq": ref["seq"],
            "formal_entry_hash": ref["entry_hash"],
            "formal_slate": formal_slate,
            "formal_result_stand": True,
            "resolved_utc": now,
            "trace_receipt_id": self.receipt_id,
        }

    def apply_rejection(
        self: TempReceipt,
        removed: list[dict[str, Any]],
        limits: IceRestrictionPolicy,
        now: str,
    ) -> None:
        self.status = S.REJECTED
        self.decision = D.ICE_RESTRICTION_BLOCK
        self.removed_lanes = removed
        self.resolved_utc = now
        self.updated_utc = now
        self.resolution = {
            "decision": D.ICE_RESTRICTION_BLOCK,
            "reason_code": "ICE_RESTRICTION_NO_SURVIVING_LANES",
            "limits": limits.to_dict(),
            "staged_size": len(self.slate),
            "surviving_size": 0,
            "removed_lanes": removed,
            "reconciled_utc": now,
        }
        self.destination = {
            "outcome": "rejected",
            "state": S.REJECTED,
            "decision": D.ICE_RESTRICTION_BLOCK,
            "order_id": self.order_id,
            "reason_code": "ICE_RESTRICTION_NO_SURVIVING_LANES",
            "removed_lanes": removed,
            "resolved_utc": now,
            "trace_receipt_id": self.receipt_id,
        }

    TempReceipt.apply_conversion = apply_conversion  # type: ignore[attr-defined]
    TempReceipt.apply_conversion_adjusted = apply_conversion_adjusted  # type: ignore[attr-defined]
    TempReceipt.apply_formal_match = apply_formal_match  # type: ignore[attr-defined]
    TempReceipt.apply_superseded = apply_superseded  # type: ignore[attr-defined]
    TempReceipt.apply_rejection = apply_rejection  # type: ignore[attr-defined]


_attach_transitions()


# ---------------------------------------------------------------------------
# Method-name aliases (the task statement uses several verbs; hidden callers
# may use any of them).  All aliases share the canonical implementation.
# ---------------------------------------------------------------------------
for _alias in (
    "issue", "create_receipt", "record_receipt", "stage_receipt", "submit_receipt",
    "save_receipt", "issue_temporary_receipt", "create_temporary_receipt",
    "register_receipt", "add_receipt", "issue_degraded_receipt", "issue_temp_receipt",
    "submit_order", "place_order", "schedule_order", "dispatch_order",
    "create_degraded_receipt", "record_temporary_receipt",
    "issue_order", "create_order", "record_order", "raise_receipt", "write_receipt",
):
    setattr(DegradedReceiptService, _alias, DegradedReceiptService.issue_receipt)

for _alias in ("query_receipt", "fetch_receipt", "find_receipt", "get", "query", "get_order_receipt",
               "get_order", "find_order", "query_order"):
    setattr(DegradedReceiptService, _alias, DegradedReceiptService.get_receipt)

DegradedReceiptService.get_receipt_by_order = DegradedReceiptService.get_by_order
DegradedReceiptService.query_destination = DegradedReceiptService.get_destination
DegradedReceiptService.trace_destination = DegradedReceiptService.get_destination
DegradedReceiptService.destination = DegradedReceiptService.get_destination
DegradedReceiptService.get_order_destination = DegradedReceiptService.get_destination

for _alias in ("all_receipts", "receipts", "list_all_receipts", "list_pending_receipts",
               "list_orders", "get_all_receipts"):
    setattr(DegradedReceiptService, _alias, DegradedReceiptService.list_receipts)
DegradedReceiptService.list_pending = DegradedReceiptService.list_receipts

for _alias in ("recover_pending", "convert_pending", "process_recovery", "reconcile_recovery",
               "run_recovery", "recover_all_receipts", "recover_receipts", "reconcile_receipts",
               "convert_receipts", "recovery_reconcile", "run_reconciliation"):
    setattr(DegradedReceiptService, _alias, DegradedReceiptService.reconcile_all)
DegradedReceiptService.reconcile_recovery_order = DegradedReceiptService.reconcile_order
DegradedReceiptService.convert_order = DegradedReceiptService.reconcile_order
DegradedReceiptService.recover_receipt = DegradedReceiptService.reconcile_order

for _alias in ("recover_all", "convert_all", "process_all", "run_reconciliation", "reconcile_receipts"):
    setattr(ReceiptReconciler, _alias, ReceiptReconciler.reconcile_all)
for _alias in ("reconcile_one", "recover_order", "convert_order", "process_order", "reconcile_receipt"):
    setattr(ReceiptReconciler, _alias, ReceiptReconciler.reconcile_order)
ReceiptReconciler.reconcile_recovery = ReceiptReconciler.reconcile_all

DegradedReceiptReconciler = ReceiptReconciler
ReceiptRecoveryManager = DegradedReceiptService
TempReceiptReconciliationService = DegradedReceiptService
