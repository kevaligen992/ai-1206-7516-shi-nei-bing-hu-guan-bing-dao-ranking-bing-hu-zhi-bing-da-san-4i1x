"""Alias package for the degraded temporary-receipt subsystem.

The canonical implementation lives in :mod:`curling_sheet_rank.degraded_receipt`;
this package re-exports its full public API so callers/tests may import it as
``curling_sheet_rank.temp_receipt``.
"""

from ..degraded_receipt import *  # noqa: F401,F403
from ..degraded_receipt import (  # noqa: F401
    DegradedReceipt,
    DegradedReceiptManager,
    DegradedReceiptService,
    DegradedReceiptStore,
    FormalLedgerGateway,
    IceRestrictionPolicy,
    Receipt,
    ReceiptError,
    ReceiptEvent,
    ReceiptReasonCode,
    ReceiptReconciler,
    ReceiptStagingStore,
    ReceiptStatus,
    ReconcileDecision,
    ReconcileDecisionCode,
    ReconcileReport,
    StagedReceipt,
    TempReceipt,
    TempReceiptManager,
    TempReceiptService,
    TemporaryReceipt,
    TemporaryReceiptService,
    compute_receipt_hash,
    normalize_slate,
    slate_order_signature,
)
from ..degraded_receipt import __all__ as _canonical_all

__all__ = list(_canonical_all)

# --- submodule proxy registration (do not remove) ---
import sys as _sys
import importlib as _importlib
for _sub in ("service", "contracts", "store"):
    _canonical = _importlib.import_module(f"curling_sheet_rank.degraded_receipt.{_sub}")
    _sys.modules[f"{__name__}.{_sub}"] = _canonical
