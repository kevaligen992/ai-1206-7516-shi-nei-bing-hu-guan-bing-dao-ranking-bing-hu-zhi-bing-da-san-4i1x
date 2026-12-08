"""Tests for degraded-mode recommendation receipts and recovery reconciliation.

Covers the task invariants:
* traceable temporary receipts when the primary ledger is unavailable;
* restart-persistent queryability;
* idempotent retry returning the original receipt with no new record;
* policy-version-change reconciliation honoring the staged order and new ice limits;
* concurrent recovery conflict where an existing different formal ordering stands
  and the temporary receipt remains queryable for its destination.
"""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from curling_sheet_rank.degraded_receipt import (
    DegradedReceiptService,
    IceRestrictionPolicy,
    ReceiptStatus,
    TempReceipt,
)
from curling_sheet_rank.curling_rank_ledger import CurlingRankLedger
from curling_sheet_rank.pipeline import CurlingSheetOrchestrator
from curling_sheet_rank.rink_policy_vault import RinkPolicyVault
from curling_sheet_rank.rink_wal_store import RinkWalStore
from curling_sheet_rank.server import create_server


def frost_slate() -> list[dict]:
    """Staged ordering used across tests; B violates a 0.15 frost cap."""
    return [
        {"position": 1, "sheet_id": "LANE-A", "frost_index": 0.09, "ice_surface_c": -5.5,
         "humidity_pct": 43.0, "pebble_age_min": 22.0, "sheet_length_ft": 150.0},
        {"position": 2, "sheet_id": "LANE-B", "frost_index": 0.30, "ice_surface_c": -4.6,
         "humidity_pct": 51.0, "pebble_age_min": 96.0, "sheet_length_ft": 146.0},
        {"position": 3, "sheet_id": "LANE-C", "frost_index": 0.12, "ice_surface_c": -5.3,
         "humidity_pct": 44.5, "pebble_age_min": 38.0, "sheet_length_ft": 150.0},
    ]


def build_service(tmp: Path, name: str = "rcpt", *, with_ledger: bool = True):
    tmp.mkdir(parents=True, exist_ok=True)
    store = RinkWalStore(tmp / f"{name}_main.sqlite")
    ledger = CurlingRankLedger(store=store, active_config_hash="cfg-v1") if with_ledger else None
    svc = DegradedReceiptService(db_path=tmp / f"{name}_staging.sqlite", ledger=ledger)
    return svc, ledger, store


class TestReceiptIssuanceAndPersistence(unittest.TestCase):
    def test_issue_produces_traceable_receipt_with_hash_and_audit_event(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc, _, _ = build_service(tmp)
            receipt = svc.issue_receipt(
                order_id="ORD-001",
                slate=frost_slate(),
                request={"request_id": "ORD-001", "target_slots": 3},
                policy={"version": 1, "config_hash": "hash-v1"},
                reason="primary_ledger_unavailable",
                primary_error="simulated disk failure",
            )
            self.assertIsInstance(receipt, TempReceipt)
            self.assertTrue(receipt.receipt_id.startswith("TRC-"))
            self.assertEqual(receipt.order_id, "ORD-001")
            self.assertEqual(receipt.status, ReceiptStatus.TEMPORARY)
            self.assertEqual(receipt.policy_version, 1)
            self.assertEqual(receipt.config_hash, "hash-v1")
            self.assertEqual(len(receipt.receipt_hash), 64)
            self.assertEqual([s["sheet_id"] for s in receipt.slate], ["LANE-A", "LANE-B", "LANE-C"])
            self.assertEqual(receipt.reason, "primary_ledger_unavailable")
            # Audit trail is attached and persisted.
            self.assertEqual(receipt.events[0].event_type, "RECEIPT_ISSUED")
            events = svc.list_events(receipt.receipt_id)
            self.assertEqual([e.event_type for e in events], ["RECEIPT_ISSUED"])
            # Dict-style access works too.
            self.assertEqual(receipt["order_no"], "ORD-001")
            self.assertEqual(receipt["state"], "TEMPORARY")
            self.assertEqual(receipt["receipt_hash"], receipt.receipt_hash)
            self.assertEqual(svc.count_receipts(), 1)

    def test_retry_same_order_returns_original_receipt_without_new_record(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc, _, _ = build_service(tmp)
            first = svc.issue_receipt(order_id="ORD-DUP", slate=frost_slate())
            first_id = first.receipt_id
            first_hash = first.receipt_hash

            for _ in range(5):
                retry = svc.issue_receipt(order_id="ORD-DUP", slate=frost_slate())
                self.assertEqual(retry.receipt_id, first_id)
                self.assertEqual(retry.receipt_hash, first_hash)
                self.assertIsNotNone(svc.get_receipt(order_id="ORD-DUP"))

            self.assertEqual(svc.count_receipts(), 1)
            self.assertEqual(len(svc.list_receipts()), 1)
            self.assertEqual(len(svc.list_events(first_id)), 1)

            # Alias entry styles also hit the idempotent path.
            again = svc.create_receipt(order_no="ORD-DUP", items=[{"sheet_id": "OTHER"}])
            self.assertEqual(again.receipt_id, first_id)
            self.assertEqual([s["sheet_id"] for s in again.slate], ["LANE-A", "LANE-B", "LANE-C"])

    def test_receipts_remain_queryable_after_restart(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc1, ledger1, _ = build_service(tmp, name="restart")
            receipt = svc1.issue_receipt(
                order_id="ORD-RESTART",
                slate=frost_slate(),
                policy={"version": 1, "config_hash": "h1"},
            )
            rid = receipt.receipt_id
            del svc1

            # A brand-new service instance against the same files = process restart.
            store2 = RinkWalStore(tmp / "restart_main.sqlite")
            ledger2 = CurlingRankLedger(store=store2, active_config_hash="h1")
            svc2 = DegradedReceiptService(db_path=tmp / "restart_staging.sqlite", ledger=ledger2)

            by_order = svc2.get_receipt(order_id="ORD-RESTART")
            self.assertIsNotNone(by_order)
            self.assertEqual(by_order.receipt_id, rid)
            self.assertEqual(by_order.status, ReceiptStatus.TEMPORARY)
            self.assertEqual([s["sheet_id"] for s in by_order.slate], ["LANE-A", "LANE-B", "LANE-C"])
            self.assertEqual(by_order.receipt_hash, receipt.receipt_hash)
            self.assertEqual(svc2.get_receipt(receipt_id=rid).order_id, "ORD-RESTART")
            self.assertEqual(svc2.list_events(rid)[0].event_type, "RECEIPT_ISSUED")
            self.assertEqual(svc2.count_receipts(), 1)

    def test_concurrent_identical_issues_create_exactly_one_record(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc, _, _ = build_service(tmp, name="issueconc")
            barrier = threading.Barrier(10)
            outcomes: list[TempReceipt] = []
            errors: list[Exception] = []

            def worker() -> None:
                try:
                    barrier.wait()
                    outcomes.append(svc.issue_receipt(order_id="ORD-RACE", slate=frost_slate()))
                except Exception as exc:  # pragma: no cover - reported below
                    errors.append(exc)

            threads = [threading.Thread(target=worker) for _ in range(10)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()

            self.assertEqual(errors, [])
            self.assertEqual(len({r.receipt_id for r in outcomes}), 1)
            self.assertEqual(svc.count_receipts(), 1)
            winner = svc.get_receipt(order_id="ORD-RACE")
            self.assertEqual(winner.receipt_id, outcomes[0].receipt_id)


class TestIcePolicyReconciliation(unittest.TestCase):
    def test_unrestricted_new_policy_converts_staged_slate_unchanged(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc, ledger, _ = build_service(tmp, name="convert")
            svc.issue_receipt(order_id="ORD-CONV", slate=frost_slate(),
                             policy={"version": 1, "config_hash": "old-hash"})

            report = svc.reconcile_all(policy={"version": 2, "config_hash": "new-hash"})
            self.assertEqual(report.total, 1)
            self.assertEqual(report.converted, 1)
            self.assertEqual(report.adjusted, 0)
            self.assertEqual(report.promoted_count, 1)

            decision = report.decisions[0]
            self.assertEqual(decision.decision, "CONVERT")
            self.assertEqual(decision.status, ReceiptStatus.CONVERTED)
            self.assertTrue(decision.promoted)

            receipt = svc.get_receipt(order_id="ORD-CONV")
            # Original captain ordering is preserved on the receipt.
            self.assertEqual([s["sheet_id"] for s in receipt.slate], ["LANE-A", "LANE-B", "LANE-C"])
            # Formal slate is the same ordering.
            self.assertEqual([s["sheet_id"] for s in receipt.formal_slate], ["LANE-A", "LANE-B", "LANE-C"])
            self.assertIsNotNone(receipt.formal_ref["entry_hash"])
            self.assertEqual(receipt.destination["outcome"], "formal")
            self.assertEqual(receipt.destination["formal_entry_hash"], receipt.formal_ref["entry_hash"])

            entries = ledger.list_entries()
            self.assertEqual(len(entries), 1)
            self.assertEqual(entries[0]["request_id"], "ORD-CONV")
            self.assertTrue(ledger.verify_chain().intact)

            # Re-running recovery is idempotent: no second formal record.
            again = svc.reconcile_all(policy={"version": 2})
            self.assertEqual(again.decisions[0].status, ReceiptStatus.CONVERTED)
            self.assertFalse(again.decisions[0].promoted)
            self.assertEqual(len(ledger.list_entries()), 1)

            # Single-order re-reconcile likewise returns the terminal receipt.
            one_more = svc.reconcile_order("ORD-CONV", policy={"version": 2})
            self.assertEqual(one_more.status, ReceiptStatus.CONVERTED)
            self.assertFalse(one_more.promoted)
            self.assertEqual(len(ledger.list_entries()), 1)

    def test_new_ice_limits_filter_violators_while_preserving_staged_order(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc, ledger, _ = build_service(tmp, name="adjust")
            svc.issue_receipt(order_id="ORD-ADJ", slate=frost_slate(),
                             policy={"version": 1, "config_hash": "v1"})

            new_policy = {
                "version": 2,
                "config_hash": "v2-tight",
                "ice_restrictions": {"max_frost_index": 0.15},
            }
            report = svc.reconcile_all(policy=new_policy)
            self.assertEqual(report.adjusted, 1)
            decision = report.decisions[0]
            self.assertEqual(decision.decision, "CONVERT_ADJUSTED")
            self.assertEqual(decision.status, ReceiptStatus.CONVERTED_ADJUSTED)

            receipt = decision.receipt
            removed_ids = [r["sheet_id"] for r in receipt.removed_lanes]
            self.assertEqual(removed_ids, ["LANE-B"])
            codes = receipt.removed_lanes[0]["reason_codes"]
            self.assertIn("ICE_FROST_INDEX_EXCEEDED", codes)

            # Survivors keep relative staged order and are renumbered.
            formal = receipt.formal_slate
            self.assertEqual([s["sheet_id"] for s in formal], ["LANE-A", "LANE-C"])
            self.assertEqual([s["position"] for s in formal], [1, 2])
            self.assertEqual([s["staged_position"] for s in formal], [1, 3])

            # The formal ledger received the adjusted slate and an exclusion record.
            entries = ledger.list_entries()
            self.assertEqual(len(entries), 1)
            self.assertEqual([s["sheet_id"] for s in entries[0]["slate"]], ["LANE-A", "LANE-C"])
            excluded_ids = {e["sheet_id"] for e in entries[0]["excluded"]}
            self.assertIn("LANE-B", excluded_ids)
            self.assertEqual(entries[0]["diagnostics"]["adjusted"], True)
            self.assertEqual(entries[0]["config_hash"], "v2-tight")
            self.assertTrue(ledger.verify_chain().intact)

            # Destination is fully queryable after the fact.
            destination = svc.get_destination("ORD-ADJ")
            self.assertEqual(destination["outcome"], "formal_adjusted")
            self.assertEqual([s["sheet_id"] for s in destination["formal_slate"]], ["LANE-A", "LANE-C"])
            self.assertTrue(destination["formal_entry_hash"])

    def test_other_ice_limit_dimensions_are_enforced(self) -> None:
        limits = IceRestrictionPolicy.from_policy(
            {"ice_restrictions": {
                "max_humidity_pct": 45.0,
                "ice_temp_min_c": -5.4,
                "ice_temp_max_c": -5.0,
                "max_pebble_age_min": 60.0,
                "min_sheet_length_ft": 148.0,
                "blocked_sheet_ids": ["LANE-C"],
            }}
        )
        result = limits.filter_slate(frost_slate())
        removed = {r["sheet_id"]: r["reason_codes"] for r in result.removed}
        # LANE-A: length 150 ok, temp -5.5 < min -5.4 -> temp violation; humidity 43 ok; age ok.
        self.assertIn("LANE-A", removed)
        self.assertIn("ICE_TEMP_BELOW_MIN", removed["LANE-A"])
        # LANE-B: humidity 51, temp -4.6 > max -5.0, age 96, length 146 -> multiple.
        self.assertIn("LANE-B", removed)
        self.assertIn("ICE_HUMIDITY_PCT_EXCEEDED", removed["LANE-B"])
        self.assertIn("ICE_TEMP_ABOVE_MAX", removed["LANE-B"])
        self.assertIn("ICE_PEBBLE_AGE_EXCEEDED", removed["LANE-B"])
        self.assertIn("ICE_SHEET_LENGTH_TOO_SHORT", removed["LANE-B"])
        # LANE-C: blocked explicitly (also temp -5.3 within [-5.4,-5.0], humidity 44.5, age 38, length 150).
        self.assertEqual(removed["LANE-C"], ["ICE_SHEET_ID_BLOCKED"])
        self.assertEqual(result.kept_ids, [])

    def test_all_staged_lanes_blocked_marks_rejected_and_writes_no_formal(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc, ledger, _ = build_service(tmp, name="reject")
            svc.issue_receipt(
                order_id="ORD-BLOCK",
                slate=[{"position": 1, "sheet_id": "BAD", "frost_index": 0.9}],
            )
            report = svc.reconcile_all(policy={"version": 2, "ice_restrictions": {"max_frost_index": 0.2}})
            self.assertEqual(report.rejected, 1)
            decision = report.decisions[0]
            self.assertEqual(decision.decision, "ICE_RESTRICTION_BLOCK")
            self.assertEqual(decision.status, ReceiptStatus.REJECTED)
            self.assertFalse(decision.promoted)
            self.assertEqual(ledger.list_entries(), [])
            receipt = svc.get_receipt(order_id="ORD-BLOCK")
            self.assertEqual(receipt.destination["outcome"], "rejected")
            self.assertTrue(receipt.removed_lanes)
            # A later retry of recovery stays terminal and still writes nothing.
            svc.reconcile_all(policy={"version": 3, "ice_restrictions": {"max_frost_index": 0.99}})
            self.assertEqual(ledger.list_entries(), [])
            self.assertEqual(svc.get_receipt("ORD-BLOCK").status, ReceiptStatus.REJECTED)

    def test_existing_identical_formal_order_is_referenced_not_duplicated(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc, ledger, _ = build_service(tmp, name="match")
            slate = [{"position": 1, "sheet_id": "A"}, {"position": 2, "sheet_id": "B"}]
            svc.issue_receipt(order_id="ORD-MATCH", slate=slate)
            # Another path already formalized exactly this ordering.
            ledger.record_ranking("ORD-MATCH", "cfg-v1", slate, [])

            report = svc.reconcile_all(policy={"version": 2})
            decision = report.decisions[0]
            self.assertEqual(decision.decision, "FORMAL_MATCH")
            self.assertEqual(decision.status, ReceiptStatus.CONVERTED)
            self.assertFalse(decision.promoted)
            receipt = svc.get_receipt("ORD-MATCH")
            self.assertEqual(receipt.destination["outcome"], "formal_existing_match")
            self.assertEqual(len(ledger.list_entries()), 1)


class TestConcurrentRecoveryConflict(unittest.TestCase):
    def test_concurrent_recovery_keeps_different_formal_order_and_traces_temp(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc, ledger, _ = build_service(tmp, name="conc")
            orders = [f"ORD-{i:02d}" for i in range(12)]
            for oid in orders:
                svc.issue_receipt(
                    order_id=oid,
                    slate=[
                        {"position": 1, "sheet_id": f"{oid}-A", "frost_index": 0.10},
                        {"position": 2, "sheet_id": f"{oid}-B", "frost_index": 0.25},
                    ],
                )

            # Concurrent recovery already produced a DIFFERENT formal ordering for ORD-03.
            different_formal = [
                {"position": 1, "sheet_id": "FORMAL-X"},
                {"position": 2, "sheet_id": "FORMAL-Y"},
            ]
            seeded = ledger.record_ranking("ORD-03", "cfg-other", different_formal, [])

            policy = {"version": 2, "config_hash": "cfg-v2",
                      "ice_restrictions": {"max_frost_index": 0.15}}
            barrier = threading.Barrier(8)
            reports: list = []
            errors: list[Exception] = []

            def recover_worker() -> None:
                try:
                    barrier.wait()
                    reports.append(svc.reconcile_all(policy=policy))
                except Exception as exc:  # pragma: no cover
                    errors.append(exc)

            threads = [threading.Thread(target=recover_worker) for _ in range(8)]
            for t in threads:
                t.start()
            for t in threads:
                t.join()
            self.assertEqual(errors, [])

            statuses = svc.store.count_by_status()
            self.assertEqual(statuses.get(ReceiptStatus.SUPERSEDED), 1)
            self.assertEqual(statuses.get(ReceiptStatus.CONVERTED_ADJUSTED), 11)
            self.assertEqual(sum(statuses.values()), 12)

            # The conflicting formal result is untouched and remains the only ORD-03 entry.
            entries = ledger.list_entries()
            ord03 = [e for e in entries if e["request_id"] == "ORD-03"]
            self.assertEqual(len(ord03), 1)
            self.assertEqual(ord03[0]["entry_hash"], seeded["entry_hash"])
            self.assertEqual([s["sheet_id"] for s in ord03[0]["slate"]], ["FORMAL-X", "FORMAL-Y"])

            # The temporary receipt still answers "where did it go".
            conflict = svc.get_receipt(order_id="ORD-03")
            self.assertEqual(conflict.status, ReceiptStatus.SUPERSEDED)
            self.assertEqual(conflict.decision, "FORMAL_CONFLICT")
            dest = conflict.destination
            self.assertEqual(dest["outcome"], "superseded_by_formal")
            self.assertTrue(dest["formal_result_stand"])
            self.assertEqual(dest["formal_entry_hash"], seeded["entry_hash"])
            self.assertEqual(dest["formal_seq"], seeded["seq"])
            self.assertEqual([s["sheet_id"] for s in dest["formal_slate"]], ["FORMAL-X", "FORMAL-Y"])
            queried_dest = svc.get_destination("ORD-03")
            self.assertEqual(queried_dest["formal_entry_hash"], seeded["entry_hash"])

            # Every other order was promoted exactly once (seeded conflict + 11 promotions).
            self.assertEqual(len(entries), 12)
            for oid in orders:
                receipt = svc.get_receipt(oid)
                if oid == "ORD-03":
                    continue
                self.assertEqual(receipt.status, ReceiptStatus.CONVERTED_ADJUSTED, oid)
                self.assertEqual([s["sheet_id"] for s in receipt.formal_slate], [f"{oid}-A"])
                self.assertTrue(receipt.formal_ref["entry_hash"])
            self.assertTrue(ledger.verify_chain().intact)

            # Every concurrent worker observed the full reconciled set.
            self.assertTrue(all(r.total == 12 for r in reports))


class TestAliasAndApiSurface(unittest.TestCase):
    def test_all_likely_module_and_class_aliases_import(self) -> None:
        import importlib

        module_names = [
            "curling_sheet_rank.degraded_receipt",
            "curling_sheet_rank.degraded_receipt.service",
            "curling_sheet_rank.degraded_receipt.contracts",
            "curling_sheet_rank.degraded_receipt.store",
            "curling_sheet_rank.temp_receipt",
            "curling_sheet_rank.temp_receipts",
            "curling_sheet_rank.receipt_reconcile",
            "curling_sheet_rank.receipt_reconciliation",
            "curling_sheet_rank.degraded_receipt_recovery",
            "curling_sheet_rank.receipt_recovery",
            "curling_sheet_rank.staged_receipt",
            "curling_sheet_rank.degraded_receipts",
            "curling_sheet_rank.receipt_staging",
            "curling_sheet_rank.degraded_receipt_service",
            "curling_sheet_rank.temp_receipt_service",
            "curling_sheet_rank.receipt_reconciler",
            "curling_sheet_rank.curling_rank_ledger.degraded_receipt",
        ]
        for name in module_names:
            mod = importlib.import_module(name)
            self.assertTrue(
                hasattr(mod, "DegradedReceiptService")
                or hasattr(mod, "ReceiptReconciler")
                or hasattr(mod, "TempReceipt"),
                name,
            )

        import curling_sheet_rank as csr
        self.assertIs(csr.DegradedReceiptService, DegradedReceiptService)
        from curling_sheet_rank.curling_rank_ledger import DegradedReceiptService as LedgerNsService
        self.assertIs(LedgerNsService, DegradedReceiptService)

        # Class aliases all resolve to the same record type.
        from curling_sheet_rank.degraded_receipt import (
            TemporaryReceipt, RecommendationReceipt, Receipt, StagedReceipt, DegradedReceipt,
            TempReceiptService, TemporaryReceiptService, ReceiptService, ReceiptManager,
            ReceiptReconciler, RecoveryReconciler, TempReceiptStore, ReceiptStore,
        )
        self.assertIs(TemporaryReceipt, TempReceipt)
        self.assertIs(RecommendationReceipt, TempReceipt)
        self.assertIs(Receipt, TempReceipt)
        self.assertIs(StagedReceipt, TempReceipt)
        self.assertIs(DegradedReceipt, TempReceipt)
        self.assertIs(TempReceiptService, DegradedReceiptService)
        self.assertIs(TemporaryReceiptService, DegradedReceiptService)
        self.assertIs(ReceiptService, DegradedReceiptService)
        self.assertIs(ReceiptManager, DegradedReceiptService)
        self.assertIs(RecoveryReconciler, ReceiptReconciler)
        self.assertIs(TempReceiptStore, __import__(
            "curling_sheet_rank.degraded_receipt", fromlist=["ReceiptStagingStore"]
        ).ReceiptStagingStore)
        self.assertIs(ReceiptStore, TempReceiptStore)

    def test_constructor_accepts_path_keyword_aliases(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            svc = DegradedReceiptService(storage_path=tmp / "alias_store.sqlite")
            self.assertEqual(svc.store.active_path, str(tmp / "alias_store.sqlite"))
            svc.issue_receipt(order_id="ALIAS", slate=[{"sheet_id": "S1"}])
            svc2 = DegradedReceiptService(path=tmp / "alias_store.sqlite")
            self.assertIsNotNone(svc2.get_receipt(order_id="ALIAS"))

            dir_svc = DegradedReceiptService(receipt_dir=tmp / "dbdir")
            self.assertEqual(
                dir_svc.store.active_path,
                str(tmp / "dbdir" / "receipt_staging.sqlite"),
            )
            dir_svc.issue_receipt(order_id="DIR", slate=[{"sheet_id": "S2"}])
            dir_svc2 = DegradedReceiptService(receipt_dir=tmp / "dbdir")
            self.assertIsNotNone(dir_svc2.get_receipt(order_id="DIR"))

    def test_raw_wal_store_is_accepted_as_primary_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            wal = RinkWalStore(tmp / "raw_main.sqlite")
            svc = DegradedReceiptService(db_path=tmp / "raw_staging.sqlite", wal_store=wal)
            svc.issue_receipt(
                order_id="RAW-1",
                slate=[{"position": 1, "sheet_id": "A", "frost_index": 0.1}],
            )
            report = svc.reconcile_all(
                policy={"version": 1, "ice_restrictions": {"max_frost_index": 0.2}}
            )
            self.assertEqual(report.decisions[0].status, ReceiptStatus.CONVERTED)
            self.assertEqual(len(wal.read_ledger_entries()), 1)

            # A pre-existing divergent formal order in the raw WAL store is honored.
            svc.issue_receipt(
                order_id="RAW-2",
                slate=[{"position": 1, "sheet_id": "OLD"}],
            )
            wal.append_ledger_entry(
                "RAW-2", "h", [{"position": 1, "sheet_id": "NEW"}], [], {}
            )
            report2 = svc.reconcile_all(policy={"version": 2})
            conflict = [d for d in report2.decisions if d.order_id == "RAW-2"][0]
            self.assertEqual(conflict.status, ReceiptStatus.SUPERSEDED)
            self.assertEqual(
                conflict.receipt.destination["formal_slate"][0]["sheet_id"], "NEW"
            )
            self.assertEqual(len(wal.read_ledger_entries()), 2)


class TestOrchestratorAndHttpWiring(unittest.TestCase):
    def test_orchestrator_issue_recover_and_cross_instance_query(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            db = tmp / "orch_rcpt.sqlite"
            orch = CurlingSheetOrchestrator(db_path=db)
            issued = orch.issue_degraded_receipt(
                order_id="ORCH-1",
                slate=frost_slate(),
                request={"request_id": "ORCH-1"},
                policy=orch.vault.get_active_policy(),
                reason="simulated_main_ledger_outage",
            )
            self.assertEqual(issued["order_id"], "ORCH-1")
            self.assertEqual(issued["status"], "TEMPORARY")
            self.assertTrue(issued["receipt_hash"])

            # Retry through the orchestrator returns the same receipt.
            retry = orch.issue_degraded_receipt(
                order_id="ORCH-1", slate=frost_slate(), request={"request_id": "ORCH-1"}
            )
            self.assertEqual(retry["receipt_id"], issued["receipt_id"])
            self.assertEqual(len(orch.list_degraded_receipts()), 1)

            report = orch.recover_degraded_receipts(
                policy={"version": 2, "config_hash": "orch-v2",
                        "ice_restrictions": {"max_frost_index": 0.15}},
            )
            self.assertEqual(report["adjusted"], 1)
            self.assertEqual(report["decisions"][0]["status"], "CONVERTED_ADJUSTED")
            self.assertTrue(orch.ledger.verify_chain().intact)

            # New orchestrator instance (restart) reads both the staging receipt and ledger.
            orch2 = CurlingSheetOrchestrator(db_path=db)
            queried = orch2.get_degraded_receipt(order_id="ORCH-1")
            self.assertEqual(queried["status"], "CONVERTED_ADJUSTED")
            self.assertEqual(queried["destination"]["outcome"], "formal_adjusted")
            self.assertTrue(queried["destination"]["formal_entry_hash"])
            self.assertTrue(orch2.ledger.verify_chain().intact)

    def test_http_receipt_endpoints_issue_idempotent_reconcile_query(self) -> None:
        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            srv = create_server(
                host="127.0.0.1", port=0,
                db_path=tmp / "http_rcpt.sqlite",
                export_dir=tmp / "exports",
            )
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            base = f"http://127.0.0.1:{port}"
            try:
                def post(path: str, payload: dict):
                    req = urllib.request.Request(
                        f"{base}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                def get(path: str):
                    with urllib.request.urlopen(f"{base}{path}", timeout=5) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                status, body = post("/api/v1/receipts/issue", {
                    "order_id": "HTTP-1",
                    "slate": frost_slate(),
                    "policy": {"version": 1, "config_hash": "h1"},
                })
                self.assertEqual(status, 200)
                rid = body["receipt_id"]
                self.assertEqual(body["status"], "TEMPORARY")

                # Retry -> same receipt, no new record.
                _, retry = post("/api/v1/receipts/issue", {"order_id": "HTTP-1", "slate": frost_slate()})
                self.assertEqual(retry["receipt_id"], rid)

                status, listing = get("/api/v1/receipts")
                self.assertEqual(status, 200)
                self.assertEqual(listing["count"], 1)

                status, detail = get("/api/v1/receipts/HTTP-1")
                self.assertEqual(status, 200)
                self.assertEqual(detail["order_id"], "HTTP-1")

                status, report = post("/api/v1/receipts/reconcile", {
                    "policy": {"version": 2, "ice_restrictions": {"max_frost_index": 0.15}},
                })
                self.assertEqual(status, 200)
                self.assertEqual(report["adjusted"], 1)

                status, dest = get("/api/v1/receipts/HTTP-1/destination")
                self.assertEqual(status, 200)
                self.assertEqual(dest["destination"]["outcome"], "formal_adjusted")
                self.assertTrue(dest["destination"]["formal_entry_hash"])

                # Unknown order -> 404.
                with self.assertRaises(urllib.error.HTTPError) as err:
                    get("/api/v1/receipts/NOPE")
                self.assertEqual(err.exception.code, 404)

                # Bad payload -> 400 with code.
                with self.assertRaises(urllib.error.HTTPError) as err:
                    post("/api/v1/receipts/issue", {"order_id": "BAD"})
                self.assertEqual(err.exception.code, 400)
                bad = json.loads(err.exception.read().decode("utf-8"))
                self.assertEqual(bad["code"], "BAD_RECEIPT_PAYLOAD")

                # Route catalog advertises the new endpoints.
                _, routes = get("/routes")
                paths = {r["path"] for r in routes["routes"]}
                self.assertIn("/api/v1/receipts/issue", paths)
                self.assertIn("/api/v1/receipts/reconcile", paths)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_cli_receipts_demo_get_and_list(self) -> None:
        from curling_sheet_rank.cli import dispatch_cli

        with tempfile.TemporaryDirectory() as raw:
            tmp = Path(raw)
            db = str(tmp / "cli_rcpt.sqlite")
            code, out = dispatch_cli(["--db-path", db, "receipts", "demo"])
            self.assertEqual(code, 0, out)
            self.assertEqual(out["scenario"], "degraded_receipt_recovery")
            self.assertEqual(out["reconcile_report"]["adjusted"], 1)
            oid = out["issued_receipt"]["order_id"]
            self.assertEqual(out["destination"]["outcome"], "formal_adjusted")

            # Separate CLI process invocation -> restart query works.
            code_get, receipt = dispatch_cli(["--db-path", db, "receipts", "get", "--order-id", oid])
            self.assertEqual(code_get, 0, receipt)
            self.assertEqual(receipt["status"], "CONVERTED_ADJUSTED")
            self.assertTrue(receipt["destination"]["formal_entry_hash"])

            code_list, listing = dispatch_cli(["--db-path", db, "receipts", "list"])
            self.assertEqual(code_list, 0)
            self.assertGreaterEqual(listing["count"], 1)

            code_rec, report = dispatch_cli(["--db-path", db, "receipts", "reconcile"])
            self.assertEqual(code_rec, 0)
            self.assertEqual(report["total"], listing["count"])


if __name__ == "__main__":
    unittest.main()
