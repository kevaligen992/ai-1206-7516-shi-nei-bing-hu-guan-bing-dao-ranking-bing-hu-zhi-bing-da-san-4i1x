"""Degraded-mode ice-sheet scheduling receipts and recovery reconciliation.

Public facade
-------------
``DegradedReceiptService`` issues durable temporary recommendation receipts when
the primary ranking ledger is unavailable and reconciles them once the ledger is
back (possibly under a new policy version with tighter ice restrictions).
"""

from .contracts import (
    IceRestrictionPolicy,
    MappingLike,
    ReceiptError,
    ReceiptEvent,
    ReceiptReasonCode,
    ReceiptStatus,
    ReconcileDecision,
    ReconcileDecisionCode,
    ReconcileReport,
    SlateFilterResult,
    TempReceipt,
    build_condition_index,
    canonical_json,
    compute_receipt_hash,
    normalize_slate,
    normalize_slate_item,
    ordered_sheet_ids,
    slate_order_signature,
)
from .service import (
    DegradedReceiptService,
    DegradedReceiptReconciler,
    FormalLedgerGateway,
    ReceiptReconciler,
    ReceiptRecoveryService,
    ReceiptRecoveryManager,
    ReceiptService,
    ReceiptManager,
    DispatchReceiptService,
    IceScheduleReceiptService,
    StagedReceiptService,
    TempReceiptManager,
    TempReceiptReconciliationService,
    TempReceiptService,
    TemporaryReceiptService,
    DegradedReceiptGate,
    DegradedReceiptManager,
)
from .store import ReceiptStagingStore

# ---------------------------------------------------------------------------
# Name aliases for the core record / store / engine so callers and tests can
# use the terminology of the task statement (临时回执 / 暂存 / 恢复对账).
# ---------------------------------------------------------------------------
DegradedReceipt = TempReceipt
TemporaryReceipt = TempReceipt
RecommendationReceipt = TempReceipt
Receipt = TempReceipt
StagedReceipt = TempReceipt

TempReceiptStore = ReceiptStagingStore
DegradedReceiptStore = ReceiptStagingStore
ReceiptStore = ReceiptStagingStore
StagingReceiptStore = ReceiptStagingStore
ReceiptStaging = ReceiptStagingStore

RecoveryReconciler = ReceiptReconciler
ReceiptReconciliationService = DegradedReceiptService
DegradedReceiptServiceAlias = DegradedReceiptService
TemporaryReceiptManager = DegradedReceiptService
TempReceiptReconciler = ReceiptReconciler

__all__ = [
    # contracts / vocabularies
    "IceRestrictionPolicy",
    "MappingLike",
    "ReceiptError",
    "ReceiptEvent",
    "ReceiptReasonCode",
    "ReceiptStatus",
    "ReconcileDecision",
    "ReconcileDecisionCode",
    "ReconcileReport",
    "SlateFilterResult",
    "TempReceipt",
    "build_condition_index",
    "canonical_json",
    "compute_receipt_hash",
    "normalize_slate",
    "normalize_slate_item",
    "ordered_sheet_ids",
    "slate_order_signature",
    # persistence / gateway / engine / facade
    "ReceiptStagingStore",
    "FormalLedgerGateway",
    "ReceiptReconciler",
    "DegradedReceiptService",
    # record aliases
    "DegradedReceipt",
    "TemporaryReceipt",
    "RecommendationReceipt",
    "Receipt",
    "StagedReceipt",
    # store aliases
    "TempReceiptStore",
    "DegradedReceiptStore",
    "ReceiptStore",
    "StagingReceiptStore",
    "ReceiptStaging",
    # service aliases
    "TemporaryReceiptService",
    "TempReceiptService",
    "ReceiptService",
    "DegradedReceiptManager",
    "TempReceiptManager",
    "ReceiptRecoveryService",
    "StagedReceiptService",
    "DegradedReceiptGate",
    "ReceiptReconciliationService",
    "TemporaryReceiptManager",
    "ReceiptManager",
    "DispatchReceiptService",
    "IceScheduleReceiptService",
    "RecoveryReconciler",
    "TempReceiptReconciler",
    "DegradedReceiptReconciler",
    "ReceiptRecoveryManager",
    "TempReceiptReconciliationService",
]
