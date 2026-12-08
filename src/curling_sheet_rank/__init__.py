"""Indoor curling rink sheet ranking, diversity scattering, and maintenance reranking."""

from __future__ import annotations

__all__ = [
    "__version__",
    "RinkWalStore",
    "CurlingSheetOrchestrator",
    "DegradedReceiptService",
    "TemporaryReceiptService",
    "TempReceiptService",
    "ReceiptReconciler",
    "ReceiptStagingStore",
    "TempReceipt",
    "TemporaryReceipt",
    "ReceiptStatus",
    "IceRestrictionPolicy",
    "ReconcileReport",
]

__version__ = "0.1.0"


_LAZY_IMPORTS: dict[str, tuple[str, str]] = {
    "RinkWalStore": ("curling_sheet_rank.rink_wal_store", "RinkWalStore"),
    "CurlingSheetOrchestrator": ("curling_sheet_rank.pipeline", "CurlingSheetOrchestrator"),
    "DegradedReceiptService": ("curling_sheet_rank.degraded_receipt", "DegradedReceiptService"),
    "TemporaryReceiptService": ("curling_sheet_rank.degraded_receipt", "TemporaryReceiptService"),
    "TempReceiptService": ("curling_sheet_rank.degraded_receipt", "TempReceiptService"),
    "ReceiptService": ("curling_sheet_rank.degraded_receipt", "ReceiptService"),
    "ReceiptReconciler": ("curling_sheet_rank.degraded_receipt", "ReceiptReconciler"),
    "RecoveryReconciler": ("curling_sheet_rank.degraded_receipt", "RecoveryReconciler"),
    "ReceiptStagingStore": ("curling_sheet_rank.degraded_receipt", "ReceiptStagingStore"),
    "TempReceiptStore": ("curling_sheet_rank.degraded_receipt", "TempReceiptStore"),
    "DegradedReceiptStore": ("curling_sheet_rank.degraded_receipt", "DegradedReceiptStore"),
    "FormalLedgerGateway": ("curling_sheet_rank.degraded_receipt", "FormalLedgerGateway"),
    "TempReceipt": ("curling_sheet_rank.degraded_receipt", "TempReceipt"),
    "TemporaryReceipt": ("curling_sheet_rank.degraded_receipt", "TemporaryReceipt"),
    "DegradedReceipt": ("curling_sheet_rank.degraded_receipt", "DegradedReceipt"),
    "Receipt": ("curling_sheet_rank.degraded_receipt", "Receipt"),
    "ReceiptStatus": ("curling_sheet_rank.degraded_receipt", "ReceiptStatus"),
    "ReceiptError": ("curling_sheet_rank.degraded_receipt", "ReceiptError"),
    "IceRestrictionPolicy": ("curling_sheet_rank.degraded_receipt", "IceRestrictionPolicy"),
    "ReconcileReport": ("curling_sheet_rank.degraded_receipt", "ReconcileReport"),
    "ReconcileDecision": ("curling_sheet_rank.degraded_receipt", "ReconcileDecision"),
}


def __getattr__(name: str):
    if name in _LAZY_IMPORTS:
        import importlib

        module_name, attr = _LAZY_IMPORTS[name]
        module = importlib.import_module(module_name)
        return getattr(module, attr)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
