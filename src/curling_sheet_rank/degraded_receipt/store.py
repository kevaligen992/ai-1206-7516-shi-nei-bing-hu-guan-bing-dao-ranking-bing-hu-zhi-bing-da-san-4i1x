"""Durable SQLite WAL staging store for degraded-mode recommendation receipts.

The store is the local "暂存" record that survives process restarts.  The
``order_id`` column is UNIQUE so retrying the same scheduling order never creates
a second receipt; the conditional ``claim_status`` update gives recovery workers
an atomic compare-and-set even under multi-thread / multi-process recovery.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from typing import Any

from curling_sheet_rank.rink_wal_store import utc_now_iso

from .contracts import ReceiptEvent, TempReceipt


DEFAULT_STAGING_DB = Path(
    os.environ.get("CURLING_RECEIPT_DB", "/tmp/curling_sheet_rank/receipt_staging.sqlite")
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS degraded_receipts (
    receipt_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL,
    receipt_json TEXT NOT NULL,
    slate_order_json TEXT NOT NULL,
    receipt_hash TEXT NOT NULL,
    policy_version INTEGER,
    config_hash TEXT,
    created_utc TEXT NOT NULL,
    updated_utc TEXT NOT NULL,
    resolved_utc TEXT,
    resolution_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_degraded_receipts_status ON degraded_receipts(status);
CREATE TABLE IF NOT EXISTS receipt_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    receipt_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    detail_json TEXT NOT NULL,
    created_utc TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_receipt_events_receipt ON receipt_events(receipt_id, seq);
"""


class ReceiptStagingStore:
    """SQLite-backed receipt staging with restart-safe persistence and CAS claims."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        *,
        path: str | Path | None = None,
        storage_path: str | Path | None = None,
        base_dir: str | Path | None = None,
        directory: str | Path | None = None,
        data_dir: str | Path | None = None,
        db_dir: str | Path | None = None,
        receipt_dir: str | Path | None = None,
        store_dir: str | Path | None = None,
    ) -> None:
        requested_raw = db_path if db_path is not None else (path if path is not None else storage_path)
        if requested_raw is None:
            for candidate in (base_dir, directory, data_dir, db_dir, receipt_dir, store_dir):
                if candidate is not None:
                    requested_raw = Path(candidate) / "receipt_staging.sqlite"
                    break
        requested = Path(requested_raw) if requested_raw is not None else DEFAULT_STAGING_DB
        self.requested_path = str(requested)
        self.degraded_storage = False
        self.fallback_reason: str | None = None
        self.active_path = self._resolve_writable_path(requested)
        self._memory_conn: sqlite3.Connection | None = None
        if self.active_path == ":memory:":
            self._memory_conn = self._connect(":memory:")
        self._init_schema()

    # -- path resolution (mirrors RinkWalStore blocker handling) ------------
    def _has_file_blocker(self, target: Path) -> str | None:
        probe = target.parent
        while probe != probe.parent:
            if probe.exists() and probe.is_file():
                return f"Ancestor path is a regular file: {probe}"
            probe = probe.parent
        if target.exists() and target.is_dir():
            return f"Receipt DB path is a directory: {target}"
        return None

    def _resolve_writable_path(self, requested: Path) -> str:
        if str(requested) == ":memory:":
            return ":memory:"
        blocker = self._has_file_blocker(requested)
        if blocker is None:
            try:
                requested.parent.mkdir(parents=True, exist_ok=True)
                probe = sqlite3.connect(str(requested), timeout=5.0, isolation_level=None)
                probe.execute("PRAGMA journal_mode=WAL;")
                probe.close()
                return str(requested)
            except (OSError, sqlite3.Error) as exc:
                blocker = f"{type(exc).__name__}: {exc}"
        self.degraded_storage = True
        self.fallback_reason = blocker or "Requested receipt staging path is not writable"
        fallback_dir = Path(tempfile.gettempdir()) / "curling_receipt_staging"
        try:
            fallback_dir.mkdir(parents=True, exist_ok=True)
            digest = hashlib.sha1(str(requested).encode("utf-8")).hexdigest()[:12]
            fallback_db = fallback_dir / f"receipt_{digest}.sqlite"
            probe = sqlite3.connect(str(fallback_db), timeout=5.0, isolation_level=None)
            probe.execute("PRAGMA journal_mode=WAL;")
            probe.close()
            return str(fallback_db)
        except (OSError, sqlite3.Error):
            return ":memory:"

    def _connect(self, path: str) -> sqlite3.Connection:
        conn = sqlite3.connect(path, timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=5000;")
        return conn

    def _open(self) -> sqlite3.Connection:
        if self._memory_conn is not None:
            return self._memory_conn
        return self._connect(self.active_path)

    def _close_if_owned(self, conn: sqlite3.Connection) -> None:
        if conn is not self._memory_conn:
            conn.close()

    def _init_schema(self) -> None:
        conn = self._open()
        try:
            conn.executescript(_SCHEMA)
        finally:
            self._close_if_owned(conn)

    def close(self) -> None:
        if self._memory_conn is not None:
            self._memory_conn.close()
            self._memory_conn = None

    # -- receipt CRUD ------------------------------------------------------
    def insert_receipt(self, receipt: TempReceipt) -> None:
        conn = self._open()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                INSERT INTO degraded_receipts (
                    receipt_id, order_id, status, receipt_json, slate_order_json,
                    receipt_hash, policy_version, config_hash, created_utc, updated_utc,
                    resolved_utc, resolution_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt.receipt_id,
                    receipt.order_id,
                    receipt.status,
                    json.dumps(receipt.to_dict(), sort_keys=True, ensure_ascii=False, default=str),
                    json.dumps([str(item.get("sheet_id")) for item in receipt.slate], ensure_ascii=False),
                    receipt.receipt_hash,
                    receipt.policy_version,
                    receipt.config_hash,
                    receipt.issued_utc,
                    receipt.updated_utc or receipt.issued_utc,
                    receipt.resolved_utc,
                    json.dumps(receipt.resolution or {}, sort_keys=True, ensure_ascii=False, default=str),
                ),
            )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            self._close_if_owned(conn)

    def replace_receipt(self, receipt: TempReceipt) -> None:
        conn = self._open()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                """
                UPDATE degraded_receipts SET
                    status = ?,
                    receipt_json = ?,
                    slate_order_json = ?,
                    receipt_hash = ?,
                    policy_version = ?,
                    config_hash = ?,
                    updated_utc = ?,
                    resolved_utc = ?,
                    resolution_json = ?
                WHERE receipt_id = ?
                """,
                (
                    receipt.status,
                    json.dumps(receipt.to_dict(), sort_keys=True, ensure_ascii=False, default=str),
                    json.dumps([str(item.get("sheet_id")) for item in receipt.slate], ensure_ascii=False),
                    receipt.receipt_hash,
                    receipt.policy_version,
                    receipt.config_hash,
                    receipt.updated_utc or receipt.issued_utc,
                    receipt.resolved_utc,
                    json.dumps(receipt.resolution or {}, sort_keys=True, ensure_ascii=False, default=str),
                    receipt.receipt_id,
                ),
            )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            self._close_if_owned(conn)

    def save(self, receipt: TempReceipt) -> None:
        """Insert or replace a receipt by primary key (upsert convenience)."""
        if self.get_by_receipt_id(receipt.receipt_id) is None:
            try:
                self.insert_receipt(receipt)
                return
            except sqlite3.IntegrityError:
                pass
        self.replace_receipt(receipt)

    upsert = save

    def get_by_order(self, order_id: str) -> TempReceipt | None:
        conn = self._open()
        try:
            row = conn.execute(
                "SELECT receipt_json FROM degraded_receipts WHERE order_id = ?",
                (str(order_id),),
            ).fetchone()
            return self._row_to_receipt(row) if row is not None else None
        finally:
            self._close_if_owned(conn)

    def get(self, order_id: str | None = None, receipt_id: str | None = None) -> TempReceipt | None:
        if receipt_id is not None:
            return self.get_by_receipt_id(receipt_id)
        if order_id is not None:
            return self.get_by_order(order_id)
        return None

    def get_by_receipt_id(self, receipt_id: str) -> TempReceipt | None:
        conn = self._open()
        try:
            row = conn.execute(
                "SELECT receipt_json FROM degraded_receipts WHERE receipt_id = ?",
                (str(receipt_id),),
            ).fetchone()
            return self._row_to_receipt(row) if row is not None else None
        finally:
            self._close_if_owned(conn)

    def list_receipts(self, status: str | None = None) -> list[TempReceipt]:
        conn = self._open()
        try:
            if status is not None:
                rows = conn.execute(
                    "SELECT receipt_json FROM degraded_receipts WHERE status = ? ORDER BY rowid ASC",
                    (str(status),),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT receipt_json FROM degraded_receipts ORDER BY rowid ASC"
                ).fetchall()
            return [self._row_to_receipt(row) for row in rows]
        finally:
            self._close_if_owned(conn)

    def count_receipts(self) -> int:
        conn = self._open()
        try:
            return int(conn.execute("SELECT COUNT(*) AS c FROM degraded_receipts").fetchone()["c"])
        finally:
            self._close_if_owned(conn)

    def count_by_status(self) -> dict[str, int]:
        conn = self._open()
        try:
            rows = conn.execute(
                "SELECT status, COUNT(*) AS c FROM degraded_receipts GROUP BY status"
            ).fetchall()
            return {str(r["status"]): int(r["c"]) for r in rows}
        finally:
            self._close_if_owned(conn)

    # -- atomic claim for recovery workers ---------------------------------
    def claim_status(
        self,
        order_id: str,
        new_status: str,
        allowed_statuses: tuple[str, ...] | list[str],
        now_utc: str,
    ) -> bool:
        """Compare-and-set the receipt status. Returns True iff this caller won."""
        conn = self._open()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            placeholders = ",".join("?" for _ in allowed_statuses)
            cursor = conn.execute(
                f"UPDATE degraded_receipts SET status = ?, updated_utc = ? "
                f"WHERE order_id = ? AND status IN ({placeholders})",
                (new_status, now_utc, str(order_id), *allowed_statuses),
            )
            won = cursor.rowcount == 1
            conn.execute("COMMIT;")
            return won
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            self._close_if_owned(conn)

    def reset_status(self, order_id: str, status: str, now_utc: str) -> None:
        """Release a failed claim back to a claimable status."""
        conn = self._open()
        try:
            conn.execute("BEGIN IMMEDIATE;")
            conn.execute(
                "UPDATE degraded_receipts SET status = ?, updated_utc = ? WHERE order_id = ?",
                (status, now_utc, str(order_id)),
            )
            conn.execute("COMMIT;")
        except Exception:
            if conn.in_transaction:
                conn.execute("ROLLBACK;")
            raise
        finally:
            self._close_if_owned(conn)

    # -- audit events -------------------------------------------------------
    def append_event(
        self,
        receipt_id: str,
        event_type: str,
        detail: dict[str, Any] | None = None,
        now_utc: str | None = None,
        conn: sqlite3.Connection | None = None,
    ) -> ReceiptEvent:
        owns_conn = conn is None
        active = conn if conn is not None else self._open()
        now = now_utc or utc_now_iso()
        try:
            if owns_conn:
                active.execute("BEGIN IMMEDIATE;")
            cursor = active.execute(
                "INSERT INTO receipt_events (receipt_id, event_type, detail_json, created_utc) "
                "VALUES (?, ?, ?, ?)",
                (
                    receipt_id,
                    event_type,
                    json.dumps(detail or {}, sort_keys=True, ensure_ascii=False, default=str),
                    now,
                ),
            )
            seq = int(cursor.lastrowid or 0)
            if owns_conn:
                active.execute("COMMIT;")
            return ReceiptEvent(seq=seq, event_type=event_type, detail=dict(detail or {}), created_utc=now)
        except Exception:
            if owns_conn and active.in_transaction:
                active.execute("ROLLBACK;")
            raise
        finally:
            if owns_conn:
                self._close_if_owned(active)

    def list_events(self, receipt_id: str) -> list[ReceiptEvent]:
        conn = self._open()
        try:
            rows = conn.execute(
                "SELECT seq, event_type, detail_json, created_utc FROM receipt_events "
                "WHERE receipt_id = ? ORDER BY seq ASC",
                (str(receipt_id),),
            ).fetchall()
            return [
                ReceiptEvent(
                    seq=int(r["seq"]),
                    event_type=str(r["event_type"]),
                    detail=json.loads(r["detail_json"]),
                    created_utc=str(r["created_utc"]),
                )
                for r in rows
            ]
        finally:
            self._close_if_owned(conn)

    @staticmethod
    def _row_to_receipt(row: sqlite3.Row) -> TempReceipt:
        return TempReceipt.from_dict(json.loads(row["receipt_json"]))
