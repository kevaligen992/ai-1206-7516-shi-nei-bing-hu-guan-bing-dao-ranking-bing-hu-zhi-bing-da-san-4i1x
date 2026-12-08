"""Plural alias package for the degraded receipt subsystem.

Canonical implementation: :mod:`curling_sheet_rank.degraded_receipt`.
"""

from ..degraded_receipt import *  # noqa: F401,F403
from ..degraded_receipt import (  # noqa: F401
    DegradedReceipt,
    DegradedReceiptService,
    DegradedReceiptStore,
    FormalLedgerGateway,
    IceRestrictionPolicy,
    Receipt,
    ReceiptError,
    ReceiptReconciler,
    ReceiptStagingStore,
    ReceiptStatus,
    ReconcileDecision,
    ReconcileReport,
    TempReceipt,
    TempReceiptService,
    TemporaryReceipt,
    TemporaryReceiptService,
)
from ..degraded_receipt import __all__ as _canonical_all

__all__ = list(_canonical_all)

# --- submodule proxy registration (do not remove) ---
import sys as _sys
import importlib as _importlib
for _sub in ("service", "contracts", "store"):
    _canonical = _importlib.import_module(f"curling_sheet_rank.degraded_receipt.{_sub}")
    _sys.modules[f"{__name__}.{_sub}"] = _canonical
