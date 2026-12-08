"""Structured CLI entry point for curling_sheet_rank."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
from typing import Any, Sequence

from .pipeline import CurlingSheetOrchestrator, DEFAULT_SAMPLE_DIR, DEFAULT_SEED_FILE
from .degraded_receipt import ReceiptError
from .rink_policy_vault import PolicySpecError
from .rink_wal_store import PolicyTargetMissingError, PolicyVersionConflictError
from .skip_ctx_prep import SkipCtxValidationError


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="curling_sheet_rank",
        description="Indoor curling rink sheet ranking, diversity scattering, and scrape reranking CLI.",
    )
    parser.add_argument(
        "--db-path",
        default=os.environ.get("CURLING_DB_PATH", "/tmp/curling_sheet_rank/rink_state.sqlite"),
        help="Path to SQLite WAL state database.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run standard curling sheet ranking demo on seed arena data.")
    sub.add_parser("degraded", help="Run dirty-intake, OOD, and maintenance-overlap degraded scenario.")

    rerank_p = sub.add_parser("rerank", help="Rank and scatter candidate sheets for a skip request JSON.")
    rerank_p.add_argument("--input", help="Path to JSON containing {request, sheets} or default seed.")
    rerank_p.add_argument("--slots", type=int, help="Override target_slots.")
    rerank_p.add_argument("--session-start", help="Override session_start UTC/ISO-8601 timestamp.")
    rerank_p.add_argument("--session-end", help="Override session_end UTC/ISO-8601 timestamp.")

    policy_p = sub.add_parser("policy", help="Inspect, publish, or rollback rink policy versions.")
    policy_sub = policy_p.add_subparsers(dest="policy_action", required=True)
    policy_sub.add_parser("get", help="Show active policy version and config_hash.")
    pub_p = policy_sub.add_parser("publish", help="Publish a new policy payload JSON.")
    pub_p.add_argument("--expected-version", type=int, required=True)
    pub_p.add_argument("--payload-file", required=True)
    pub_p.add_argument("--note", default="cli_publish")
    rb_p = policy_sub.add_parser("rollback", help="Rollback to a prior policy version.")
    rb_p.add_argument("--expected-version", type=int, required=True)
    rb_p.add_argument("--target-version", type=int, required=True)
    rb_p.add_argument("--note", default="cli_rollback")

    eval_p = sub.add_parser("eval", help="Run offline ranking & diversity evaluation suite.")
    eval_p.add_argument("--input", default=str(DEFAULT_SAMPLE_DIR / "curling_eval_bench.json"))
    eval_p.add_argument("--k", type=int, help="Override cutoff k.")

    receipts_p = sub.add_parser(
        "receipts",
        help="Degraded-mode temporary receipts: demo, list, query, and recovery reconcile.",
    )
    receipts_sub = receipts_p.add_subparsers(dest="receipts_action", required=True)
    receipts_sub.add_parser("demo", help="Issue a degraded receipt, publish tighter ice policy, reconcile.")
    rec_list_p = receipts_sub.add_parser("list", help="List staged receipts.")
    rec_list_p.add_argument("--status", help="Filter by receipt status.")
    rec_get_p = receipts_sub.add_parser("get", help="Query one receipt and its destination by order id.")
    rec_get_p.add_argument("--order-id", required=True)
    rec_rec_p = receipts_sub.add_parser("reconcile", help="Reconcile pending receipts against active/new policy.")
    rec_rec_p.add_argument("--order-id", help="Reconcile only this order number.")
    rec_rec_p.add_argument("--policy-file", help="Optional new policy payload JSON (ice restrictions).")

    return parser


def _read_json_file(path_str: str) -> dict[str, Any]:
    path = Path(path_str)
    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data


def dispatch_cli(argv: Sequence[str] | None = None) -> tuple[int, dict[str, Any]]:
    parser = build_arg_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    orch = CurlingSheetOrchestrator(db_path=args.db_path)

    try:
        if args.command == "demo":
            return 0, orch.run_demo()

        if args.command == "degraded":
            return 0, orch.run_degraded_demo()

        if args.command == "rerank":
            source = _read_json_file(args.input) if args.input else _read_json_file(str(DEFAULT_SEED_FILE))
            req = dict(source.get("request") or source.get("default_request") or {})
            sheets = list(source.get("sheets") or [])
            if args.slots is not None:
                req["target_slots"] = args.slots
            if args.session_start:
                req["session_start"] = args.session_start
            if args.session_end:
                req["session_end"] = args.session_end
            return 0, orch.rank_sheets(req, sheets)

        if args.command == "policy":
            if args.policy_action == "get":
                active = orch.vault.get_active_policy()
                return 0, {
                    "active_policy": active.to_dict() if active else None,
                    "history_count": len(orch.vault.list_history()),
                    "cache_epochs": orch.store.list_cache_epochs(),
                }
            if args.policy_action == "publish":
                payload = _read_json_file(args.payload_file)
                receipt = orch.vault.publish_policy(
                    expected_version=args.expected_version,
                    new_payload=payload,
                    note=args.note,
                )
                return 0, receipt.to_dict()
            if args.policy_action == "rollback":
                receipt = orch.vault.rollback_policy(
                    expected_version=args.expected_version,
                    target_version=args.target_version,
                    note=args.note,
                )
                return 0, receipt.to_dict()

        if args.command == "eval":
            bench = _read_json_file(args.input)
            if args.k is not None:
                bench["k"] = args.k
            return 0, orch.evaluate_benchmark(bench)

        if args.command == "receipts":
            if args.receipts_action == "demo":
                return 0, orch.run_receipt_recovery_demo()
            if args.receipts_action == "list":
                return 0, {
                    "count": len(orch.list_degraded_receipts(status=args.status)),
                    "receipts": orch.list_degraded_receipts(status=args.status),
                }
            if args.receipts_action == "get":
                receipt = orch.get_degraded_receipt(order_id=args.order_id)
                if receipt is None:
                    return 1, {"error": f"Receipt for order {args.order_id!r} not found", "error_type": "RECEIPT_NOT_FOUND"}
                return 0, receipt
            if args.receipts_action == "reconcile":
                policy = _read_json_file(args.policy_file) if args.policy_file else None
                return 0, orch.recover_degraded_receipts(
                    policy=policy,
                    order_id=args.order_id,
                )

    except (
        SkipCtxValidationError,
        PolicySpecError,
        PolicyVersionConflictError,
        PolicyTargetMissingError,
        ReceiptError,
        ValueError,
        OSError,
    ) as exc:
        return 1, {"error": str(exc), "error_type": type(exc).__name__}

    return 1, {"error": f"Unknown command: {args.command}"}


def main(argv: Sequence[str] | None = None) -> int:
    code, payload = dispatch_cli(argv)
    print(json.dumps(payload, indent=2, ensure_ascii=False))
    return code


if __name__ == "__main__":
    sys.exit(main())
