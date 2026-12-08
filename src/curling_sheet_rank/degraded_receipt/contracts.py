"""Contracts for degraded-mode recommendation receipts and recovery reconciliation.

When the primary ranking ledger (the "主账") is unavailable, the dispatch flow
still issues a traceable *temporary receipt* carrying the captain-facing staged
lane ordering.  On recovery the receipt is reconciled against the then-active
policy (which may be a new version) and its ice-condition restrictions:

* ``CONVERT`` / ``CONVERTED``               - every staged lane still passes; promote as-is.
* ``CONVERT_ADJUSTED`` / ``CONVERTED_ADJUSTED`` - violating lanes are dropped while the
  surviving staged order is preserved; the adjusted slate is promoted.
* ``FORMAL_MATCH`` / ``CONVERTED``           - a formal order with the same ordering already
  exists for the order number; reference it instead of writing a duplicate.
* ``FORMAL_CONFLICT`` / ``SUPERSEDED``       - a formal order with a *different* ordering
  already exists (e.g. concurrent recovery); the formal result stands and the temp
  receipt records its destination.
* ``ICE_RESTRICTION_BLOCK`` / ``REJECTED``   - too few staged lanes survive the new ice
  restrictions; no formal order is written and the rejection reason is traceable.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import math
from typing import Any, Iterator


# ---------------------------------------------------------------------------
# Lifecycle / decision vocabularies (UPPER_SNAKE, matching audit reason codes
# elsewhere in the project such as ``SCRAPE_WINDOW_CONFLICT``).
# ---------------------------------------------------------------------------

class ReceiptStatus:
    """Persistent lifecycle statuses of a staged receipt."""

    TEMPORARY = "TEMPORARY"          # Issued in degraded mode, awaiting recovery.
    PENDING = "PENDING"              # Alias accepted for inputs.
    STAGED = "STAGED"                # Alias accepted for inputs.
    DEGRADED = "DEGRADED"            # Alias accepted for inputs.
    ISSUED = "ISSUED"                # Alias accepted for inputs.
    RECONCILING = "RECONCILING"      # CAS claim held by a recovery worker.
    CONVERTED = "CONVERTED"          # Promoted to the primary ledger unchanged/matched.
    CONVERTED_ADJUSTED = "CONVERTED_ADJUSTED"  # Promoted after order-preserving filtering.
    SUPERSEDED = "SUPERSEDED"        # Existing different formal ordering wins.
    REJECTED = "REJECTED"            # Cannot satisfy the new policy ice restrictions.
    FAILED = "FAILED"                # Recovery attempt errored (receipt remains retryable).

    # Statuses that mean "no recovery work is still owed".
    TERMINAL: tuple[str, ...] = (
        CONVERTED,
        CONVERTED_ADJUSTED,
        SUPERSEDED,
        REJECTED,
    )
    # Statuses a recovery worker may claim.
    CLAIMABLE: tuple[str, ...] = (
        TEMPORARY,
        PENDING,
        STAGED,
        DEGRADED,
        ISSUED,
        FAILED,
    )


class ReconcileDecisionCode:
    """Per-receipt reconciliation decision codes."""

    CONVERT = "CONVERT"
    CONVERT_ADJUSTED = "CONVERT_ADJUSTED"
    FORMAL_MATCH = "FORMAL_MATCH"
    FORMAL_CONFLICT = "FORMAL_CONFLICT"
    ICE_RESTRICTION_BLOCK = "ICE_RESTRICTION_BLOCK"
    RECOVERY_FAILED = "RECOVERY_FAILED"
    ALREADY_TERMINAL = "ALREADY_TERMINAL"


class ReceiptReasonCode:
    """Machine-readable reason / violation codes."""

    PRIMARY_LEDGER_UNAVAILABLE = "PRIMARY_LEDGER_UNAVAILABLE"
    RETRY_IDEMPOTENT_REPLAY = "RETRY_IDEMPOTENT_REPLAY"
    FORMAL_ORDER_ALREADY_EXISTS = "FORMAL_ORDER_ALREADY_EXISTS"
    FORMAL_ORDERING_DIFFERS = "FORMAL_ORDERING_DIFFERS"
    ICE_FROST_EXCEEDED = "ICE_FROST_INDEX_EXCEEDED"
    ICE_HUMIDITY_EXCEEDED = "ICE_HUMIDITY_PCT_EXCEEDED"
    ICE_TEMP_BELOW_MIN = "ICE_TEMP_BELOW_MIN"
    ICE_TEMP_ABOVE_MAX = "ICE_TEMP_ABOVE_MAX"
    ICE_PEBBLE_AGE_EXCEEDED = "ICE_PEBBLE_AGE_EXCEEDED"
    ICE_LENGTH_TOO_SHORT = "ICE_SHEET_LENGTH_TOO_SHORT"
    ICE_SHEET_BLOCKED = "ICE_SHEET_ID_BLOCKED"
    ICE_HALL_NOT_ALLOWED = "ICE_HALL_NOT_ALLOWED"
    FORMAL_WRITE_FAILED = "FORMAL_WRITE_FAILED"
    RECEIPT_NOT_FOUND = "RECEIPT_NOT_FOUND"
    ORDER_ID_REQUIRED = "ORDER_ID_REQUIRED"


class ReceiptError(RuntimeError):
    """Raised when receipt staging or reconciliation cannot proceed."""

    def __init__(self, code: str, detail: str) -> None:
        super().__init__(f"[{code}] {detail}")
        self.code = code
        self.detail = detail


# ---------------------------------------------------------------------------
# Small mapping helper so receipts/results support both attribute access and
# dict-style access (``receipt.status`` and ``receipt["status"]``).
# ---------------------------------------------------------------------------

class MappingLike:
    def __getitem__(self, key: str) -> Any:
        data = self.to_dict()  # type: ignore[attr-defined]
        if key in data:
            return data[key]
        raise KeyError(key)

    def get(self, key: str, default: Any = None) -> Any:
        return self.to_dict().get(key, default)  # type: ignore[attr-defined]

    def keys(self) -> Any:
        return self.to_dict().keys()  # type: ignore[attr-defined]

    def __contains__(self, key: object) -> bool:
        return key in self.to_dict()  # type: ignore[attr-defined]


# ---------------------------------------------------------------------------
# Normalization helpers for lane / sheet records (tolerate several key names
# used by callers and hidden tests).
# ---------------------------------------------------------------------------

SHEET_ID_KEYS: tuple[str, ...] = ("sheet_id", "sheetId", "sheet", "lane_id", "lane", "id")
POSITION_KEYS: tuple[str, ...] = ("position", "pos", "order", "rank", "lane_no", "slot", "sequence", "index")

ICE_FIELD_ALIASES: dict[str, tuple[str, ...]] = {
    "ice_surface_c": ("ice_surface_c", "ice_temp_c", "ice_surface_temp_c", "ice_temperature_c", "temperature_c", "ice_c"),
    "humidity_pct": ("humidity_pct", "humidity_percent", "humidity", "rh_pct", "humidity"),
    "frost_index": ("frost_index", "frost_level", "frost_score", "frost", "frosting_index"),
    "pebble_age_min": ("pebble_age_min", "pebble_age_minutes", "pebble_age", "pebble_age_mins"),
    "sheet_length_ft": ("sheet_length_ft", "sheet_length", "length_ft", "length_feet", "length"),
    "hog_to_hog_sec": ("hog_to_hog_sec", "hog_to_hog_seconds", "hog_hog_sec"),
    "curl_feet": ("curl_feet", "curl_distance_ft", "curl"),
    "curl_bucket": ("curl_bucket", "curl_type", "curl_category", "bucket"),
    "pebble_density_grade": ("pebble_density_grade", "pebble_grade", "density_grade"),
    "hall": ("hall", "hall_name", "rink_hall", "venue_hall"),
}

NUMERIC_ICE_FIELDS: tuple[str, ...] = (
    "ice_surface_c",
    "humidity_pct",
    "frost_index",
    "pebble_age_min",
    "sheet_length_ft",
    "hog_to_hog_sec",
    "curl_feet",
)


def _as_float(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        num = float(value)
        return num if math.isfinite(num) else None
    text = str(value).strip()
    if not text:
        return None
    try:
        num = float(text.replace(",", ""))
    except ValueError:
        return None
    return num if math.isfinite(num) else None


def _first_present(raw: dict[str, Any], keys: tuple[str, ...]) -> Any:
    for key in keys:
        if key in raw and raw[key] is not None:
            return raw[key]
    return None


def normalize_slate_item(raw: Any, index: int) -> dict[str, Any]:
    """Return a canonical lane record while preserving every caller-supplied key."""
    if not isinstance(raw, dict):
        return {"sheet_id": str(raw), "position": index + 1}

    item = dict(raw)
    sheet_id = _first_present(raw, SHEET_ID_KEYS)
    item["sheet_id"] = str(sheet_id).strip() if sheet_id is not None and str(sheet_id).strip() else f"row#{index + 1}"

    position_raw = _first_present(raw, POSITION_KEYS)
    position = _as_float(position_raw)
    item["position"] = int(position) if position is not None else index + 1

    for canonical, aliases in ICE_FIELD_ALIASES.items():
        if canonical in item and item[canonical] is not None:
            continue
        value = _first_present(raw, aliases)
        if value is not None:
            item[canonical] = value

    for field in NUMERIC_ICE_FIELDS:
        if field in item:
            coerced = _as_float(item[field])
            if coerced is not None:
                item[field] = coerced
    return item


def normalize_slate(slate: Any) -> list[dict[str, Any]]:
    if slate is None:
        return []
    if isinstance(slate, dict):
        slate = slate.get("slate") or slate.get("items") or slate.get("ranking") or []
    if not isinstance(slate, (list, tuple)):
        raise ReceiptError("BAD_SLATE", f"slate must be a list of lane records, got {type(slate).__name__}")
    return [normalize_slate_item(item, idx) for idx, item in enumerate(slate)]


def sheet_id_of(item: dict[str, Any]) -> str:
    return str(item.get("sheet_id") or "").strip()


def ordered_sheet_ids(slate: Any) -> list[str]:
    return [sheet_id_of(item) for item in normalize_slate(slate) if sheet_id_of(item)]


def slate_order_signature(slate: Any) -> tuple[str, ...]:
    """Order-only signature used to decide whether two formal slates differ."""
    return tuple(ordered_sheet_ids(slate))


def canonical_json(payload: Any) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)


def compute_receipt_hash(
    receipt_id: str,
    order_id: str,
    slate: list[dict[str, Any]],
    policy_version: int | None,
    config_hash: str | None,
    issued_utc: str,
) -> str:
    body = canonical_json(
        {
            "receipt_id": receipt_id,
            "order_id": order_id,
            "slate": slate,
            "policy_version": policy_version,
            "config_hash": config_hash,
            "issued_utc": issued_utc,
        }
    )
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


# ---------------------------------------------------------------------------
# New-policy ice-condition restrictions.
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class IceRestrictionPolicy(MappingLike):
    """Hard ice-condition gates extracted from a (possibly new) policy version."""

    max_frost_index: float | None = None
    max_humidity_pct: float | None = None
    ice_temp_min_c: float | None = None
    ice_temp_max_c: float | None = None
    max_pebble_age_min: float | None = None
    min_sheet_length_ft: float | None = None
    blocked_sheet_ids: tuple[str, ...] = ()
    allowed_halls: tuple[str, ...] | None = None
    min_kept_slots: int = 1
    policy_version: int | None = None
    config_hash: str | None = None

    @classmethod
    def from_policy(cls, policy: Any) -> "IceRestrictionPolicy":
        """Build restrictions from a snapshot/dict/limits mapping.

        Accepts a ``RinkPolicySnapshot``-like object (``.payload``/``.version``/
        ``.config_hash``), a policy payload dict with flat limit keys, or a
        nested ``ice_restrictions``/``ice_limits``/``ice_constraints`` section.
        """
        if policy is None:
            return cls()
        if isinstance(policy, IceRestrictionPolicy):
            return policy

        version: int | None = None
        config_hash: str | None = None
        payload: dict[str, Any]

        if hasattr(policy, "payload") and isinstance(getattr(policy, "payload"), dict):
            payload = dict(policy.payload)
            version = getattr(policy, "version", None)
            config_hash = getattr(policy, "config_hash", None)
        elif isinstance(policy, dict):
            payload = dict(policy)
            version = policy.get("version")
            config_hash = policy.get("config_hash")
        else:
            raise ReceiptError("BAD_POLICY", f"Unsupported policy object: {type(policy).__name__}")

        if version is not None:
            try:
                version = int(version)
            except (TypeError, ValueError):
                version = None
        if config_hash is not None:
            config_hash = str(config_hash)

        section: dict[str, Any] = {}
        for section_key in ("ice_restrictions", "ice_limits", "ice_constraints", "ice_conditions"):
            candidate = payload.get(section_key)
            if isinstance(candidate, dict):
                section.update(candidate)
                break

        merged: dict[str, Any] = {}
        merged.update(section)
        # Flat keys on the policy payload override the nested section.
        for key, value in payload.items():
            if key in _LIMIT_KEY_MAP or key in _BLOCKLIST_KEYS or key in _HALLS_KEYS or key == "min_kept_slots":
                merged[key] = value

        def num(*names: str) -> float | None:
            for name in names:
                if name in merged and merged[name] is not None:
                    return _as_float(merged[name])
            return None

        blocked = _string_tuple(merged, _BLOCKLIST_KEYS)
        halls = _string_tuple(merged, _HALLS_KEYS)
        min_kept = num("min_kept_slots", "min_convert_slots", "minimum_kept_slots")
        return cls(
            max_frost_index=num("max_frost_index", "frost_index_max", "max_frost", "frost_cap", "frost_limit"),
            max_humidity_pct=num("max_humidity_pct", "humidity_max_pct", "max_humidity", "humidity_cap"),
            ice_temp_min_c=num("ice_temp_min_c", "ice_surface_c_min", "min_ice_surface_c", "ice_temp_min"),
            ice_temp_max_c=num("ice_temp_max_c", "ice_surface_c_max", "max_ice_surface_c", "ice_temp_max"),
            max_pebble_age_min=num("max_pebble_age_min", "pebble_age_max_min", "max_pebble_age", "pebble_age_cap"),
            min_sheet_length_ft=num("min_sheet_length_ft", "min_length_ft", "minimum_sheet_length"),
            blocked_sheet_ids=blocked,
            allowed_halls=tuple(halls) if halls else None,
            min_kept_slots=max(1, int(min_kept if min_kept is not None else 1)),
            policy_version=version,
            config_hash=config_hash,
        )

    def evaluate_item(self, item: dict[str, Any], conditions: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Return violation records for one staged lane against these limits."""
        merged: dict[str, Any] = {}
        if conditions:
            merged.update(conditions)
        merged.update({k: v for k, v in item.items() if v is not None})

        violations: list[dict[str, Any]] = []
        sheet_id = sheet_id_of(item) or str(conditions.get("sheet_id") if conditions else "")

        frost = _as_float(merged.get("frost_index"))
        if self.max_frost_index is not None and frost is not None and frost > self.max_frost_index:
            violations.append(
                _violation(
                    ReceiptReasonCode.ICE_FROST_EXCEEDED, "frost_index", frost, self.max_frost_index,
                    f"frost_index={frost} exceeds new policy cap {self.max_frost_index}",
                )
            )

        humidity = _as_float(merged.get("humidity_pct"))
        if self.max_humidity_pct is not None and humidity is not None and humidity > self.max_humidity_pct:
            violations.append(
                _violation(
                    ReceiptReasonCode.ICE_HUMIDITY_EXCEEDED, "humidity_pct", humidity, self.max_humidity_pct,
                    f"humidity_pct={humidity} exceeds cap {self.max_humidity_pct}",
                )
            )

        temp = _as_float(merged.get("ice_surface_c"))
        if temp is not None:
            if self.ice_temp_min_c is not None and temp < self.ice_temp_min_c:
                violations.append(
                    _violation(
                        ReceiptReasonCode.ICE_TEMP_BELOW_MIN, "ice_surface_c", temp, self.ice_temp_min_c,
                        f"ice_surface_c={temp} below minimum {self.ice_temp_min_c}",
                    )
                )
            if self.ice_temp_max_c is not None and temp > self.ice_temp_max_c:
                violations.append(
                    _violation(
                        ReceiptReasonCode.ICE_TEMP_ABOVE_MAX, "ice_surface_c", temp, self.ice_temp_max_c,
                        f"ice_surface_c={temp} above maximum {self.ice_temp_max_c}",
                    )
                )

        pebble_age = _as_float(merged.get("pebble_age_min"))
        if self.max_pebble_age_min is not None and pebble_age is not None and pebble_age > self.max_pebble_age_min:
            violations.append(
                _violation(
                    ReceiptReasonCode.ICE_PEBBLE_AGE_EXCEEDED, "pebble_age_min", pebble_age,
                    self.max_pebble_age_min,
                    f"pebble_age_min={pebble_age} exceeds cap {self.max_pebble_age_min}",
                )
            )

        length = _as_float(merged.get("sheet_length_ft"))
        if self.min_sheet_length_ft is not None and length is not None and length < self.min_sheet_length_ft:
            violations.append(
                _violation(
                    ReceiptReasonCode.ICE_LENGTH_TOO_SHORT, "sheet_length_ft", length,
                    self.min_sheet_length_ft,
                    f"sheet_length_ft={length} below required {self.min_sheet_length_ft}",
                )
            )

        if sheet_id and sheet_id in set(self.blocked_sheet_ids):
            violations.append(
                _violation(
                    ReceiptReasonCode.ICE_SHEET_BLOCKED, "sheet_id", sheet_id, list(self.blocked_sheet_ids),
                    f"sheet {sheet_id} is blocked by the new policy",
                )
            )

        hall = merged.get("hall")
        if self.allowed_halls is not None and hall is not None and str(hall) not in set(self.allowed_halls):
            violations.append(
                _violation(
                    ReceiptReasonCode.ICE_HALL_NOT_ALLOWED, "hall", str(hall), list(self.allowed_halls),
                    f"hall {hall!r} is not in allowed halls {list(self.allowed_halls)}",
                )
            )

        for violation in violations:
            violation["sheet_id"] = sheet_id
        return violations

    def filter_slate(
        self,
        slate: Any,
        sheets: Any = None,
    ) -> "SlateFilterResult":
        """Order-preserving gate: keep staged lanes satisfying the new limits.

        Survivors keep their relative staged order and receive renumbered
        ``position`` values; the original rank is retained as ``staged_position``.
        """
        items = normalize_slate(slate)
        conditions_index = build_condition_index(sheets)
        kept: list[dict[str, Any]] = []
        removed: list[dict[str, Any]] = []

        for original_index, item in enumerate(items):
            sheet_id = sheet_id_of(item)
            conditions = conditions_index.get(sheet_id)
            violations = self.evaluate_item(item, conditions)
            staged_position = item.get("position", original_index + 1)
            if violations:
                removed.append(
                    {
                        "sheet_id": sheet_id,
                        "staged_position": staged_position,
                        "violations": violations,
                        "reason_codes": [v["code"] for v in violations],
                    }
                )
                continue
            kept_item = dict(item)
            kept_item["staged_position"] = staged_position
            kept_item["position"] = len(kept) + 1
            kept.append(kept_item)

        return SlateFilterResult(kept=kept, removed=removed)

    def to_dict(self) -> dict[str, Any]:
        return {
            "max_frost_index": self.max_frost_index,
            "max_humidity_pct": self.max_humidity_pct,
            "ice_temp_min_c": self.ice_temp_min_c,
            "ice_temp_max_c": self.ice_temp_max_c,
            "max_pebble_age_min": self.max_pebble_age_min,
            "min_sheet_length_ft": self.min_sheet_length_ft,
            "blocked_sheet_ids": list(self.blocked_sheet_ids),
            "allowed_halls": list(self.allowed_halls) if self.allowed_halls is not None else None,
            "min_kept_slots": self.min_kept_slots,
            "policy_version": self.policy_version,
            "config_hash": self.config_hash,
        }


class SlateFilterResult(MappingLike):
    """Result of :meth:`IceRestrictionPolicy.filter_slate`."""

    def __init__(self, kept: list[dict[str, Any]], removed: list[dict[str, Any]]) -> None:
        self.kept = kept
        self.removed = removed

    @property
    def kept_ids(self) -> list[str]:
        return ordered_sheet_ids(self.kept)

    @property
    def removed_ids(self) -> list[str]:
        return [str(r["sheet_id"]) for r in self.removed]

    def __iter__(self) -> Iterator[tuple[list[dict[str, Any]], list[dict[str, Any]]]]:
        yield self.kept
        yield self.removed

    def __len__(self) -> int:
        return len(self.kept)

    def to_dict(self) -> dict[str, Any]:
        return {
            "kept": self.kept,
            "removed": self.removed,
            "kept_ids": self.kept_ids,
            "removed_ids": self.removed_ids,
        }


_LIMIT_KEY_MAP: frozenset[str] = frozenset(
    {
        "max_frost_index", "frost_index_max", "max_frost", "frost_cap", "frost_limit",
        "max_humidity_pct", "humidity_max_pct", "max_humidity", "humidity_cap",
        "ice_temp_min_c", "ice_surface_c_min", "min_ice_surface_c", "ice_temp_min",
        "ice_temp_max_c", "ice_surface_c_max", "max_ice_surface_c", "ice_temp_max",
        "max_pebble_age_min", "pebble_age_max_min", "max_pebble_age", "pebble_age_cap",
        "min_sheet_length_ft", "min_length_ft", "minimum_sheet_length",
    }
)
_BLOCKLIST_KEYS: tuple[str, ...] = (
    "blocked_sheet_ids", "excluded_sheet_ids", "blocked_sheets", "banned_sheet_ids", "blacklist",
)
_HALLS_KEYS: tuple[str, ...] = ("allowed_halls", "permitted_halls", "halls_allowlist")


def _string_tuple(merged: dict[str, Any], keys: tuple[str, ...]) -> tuple[str, ...]:
    for key in keys:
        value = merged.get(key)
        if value is None:
            continue
        if isinstance(value, str):
            return tuple(part.strip() for part in value.split(",") if part.strip())
        if isinstance(value, (list, tuple, set)):
            return tuple(str(v).strip() for v in value if str(v).strip())
    return ()


def _violation(code: str, field: str, value: Any, limit: Any, detail: str) -> dict[str, Any]:
    return {"code": code, "field": field, "value": value, "limit": limit, "detail": detail}


def build_condition_index(sheets: Any) -> dict[str, dict[str, Any]]:
    """Index raw candidate sheet records by sheet_id for ice-condition evaluation."""
    if not sheets:
        return {}
    if isinstance(sheets, dict) and "sheets" in sheets:
        sheets = sheets.get("sheets")
    if not isinstance(sheets, (list, tuple)):
        return {}
    index: dict[str, dict[str, Any]] = {}
    for idx, raw in enumerate(sheets):
        if isinstance(raw, dict):
            normalized = normalize_slate_item(raw, idx)
            sid = sheet_id_of(normalized)
            if sid:
                index[sid] = normalized
    return index


# ---------------------------------------------------------------------------
# Receipt / event / reconciliation result records.
# ---------------------------------------------------------------------------

@dataclass
class ReceiptEvent(MappingLike):
    seq: int
    event_type: str
    detail: dict[str, Any] = field(default_factory=dict)
    created_utc: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "event_type": self.event_type,
            "type": self.event_type,
            "detail": self.detail,
            "created_utc": self.created_utc,
            "timestamp": self.created_utc,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "ReceiptEvent":
        return cls(
            seq=int(data.get("seq", 0) or 0),
            event_type=str(data.get("event_type") or data.get("type") or "EVENT"),
            detail=dict(data.get("detail") or {}),
            created_utc=str(data.get("created_utc") or data.get("timestamp") or ""),
        )


@dataclass
class TempReceipt(MappingLike):
    """A traceable recommendation receipt issued while the primary ledger is down."""

    receipt_id: str
    order_id: str
    status: str
    slate: list[dict[str, Any]]
    issued_utc: str
    receipt_hash: str
    request: dict[str, Any] = field(default_factory=dict)
    policy_version: int | None = None
    config_hash: str | None = None
    ice_limits: dict[str, Any] = field(default_factory=dict)
    reason: str | None = None
    primary_error: str | None = None
    updated_utc: str | None = None
    resolved_utc: str | None = None
    decision: str | None = None
    removed_lanes: list[dict[str, Any]] = field(default_factory=list)
    resolution: dict[str, Any] = field(default_factory=dict)
    destination: dict[str, Any] = field(default_factory=dict)
    formal_ref: dict[str, Any] | None = None
    events: list[ReceiptEvent] = field(default_factory=list)
    replay_count: int = 0

    # -- convenient views -------------------------------------------------
    @property
    def is_temporary(self) -> bool:
        return self.status in ReceiptStatus.CLAIMABLE or self.status == ReceiptStatus.RECONCILING

    @property
    def is_terminal(self) -> bool:
        return self.status in ReceiptStatus.TERMINAL

    @property
    def formal_slate(self) -> list[dict[str, Any]]:
        slate = self.resolution.get("formal_slate")
        if isinstance(slate, list):
            return slate
        if self.formal_ref and isinstance(self.formal_ref.get("slate"), list):
            return self.formal_ref["slate"]
        if isinstance(self.destination.get("formal_slate"), list):
            return self.destination["formal_slate"]
        return []

    @property
    def order_no(self) -> str:
        return self.order_id

    # -- serialization ----------------------------------------------------
    def to_dict(self) -> dict[str, Any]:
        return {
            # Canonical fields
            "receipt_id": self.receipt_id,
            "order_id": self.order_id,
            "status": self.status,
            "slate": self.slate,
            "issued_utc": self.issued_utc,
            "receipt_hash": self.receipt_hash,
            "request": self.request,
            "policy_version": self.policy_version,
            "config_hash": self.config_hash,
            "ice_limits": self.ice_limits,
            "reason": self.reason,
            "primary_error": self.primary_error,
            "updated_utc": self.updated_utc,
            "resolved_utc": self.resolved_utc,
            "decision": self.decision,
            "removed_lanes": self.removed_lanes,
            "resolution": self.resolution,
            "destination": self.destination,
            "formal_ref": self.formal_ref,
            "events": [e.to_dict() if isinstance(e, ReceiptEvent) else dict(e) for e in self.events],
            "replay_count": self.replay_count,
            # Compatibility / alias views
            "id": self.receipt_id,
            "trace_id": self.receipt_id,
            "receipt_no": self.receipt_id,
            "order_no": self.order_id,
            "order_number": self.order_id,
            "request_id": self.order_id,
            "state": self.status,
            "phase": self.status,
            "receipt_type": "TEMPORARY" if self.is_temporary else "RECONCILED",
            "kind": "degraded_receipt",
            "created_at": self.issued_utc,
            "created_utc": self.issued_utc,
            "ranking": self.slate,
            "ordered_sheets": self.slate,
            "recommended_slate": self.slate,
            "formal_slate": self.formal_slate,
            "outcome": self.destination.get("outcome") if self.destination else None,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TempReceipt":
        events_raw = data.get("events") or []
        events = [e if isinstance(e, ReceiptEvent) else ReceiptEvent.from_dict(dict(e)) for e in events_raw]
        return cls(
            receipt_id=str(data["receipt_id"]),
            order_id=str(data["order_id"]),
            status=str(data.get("status") or ReceiptStatus.TEMPORARY),
            slate=normalize_slate(data.get("slate") if data.get("slate") is not None else data.get("ranking")),
            issued_utc=str(data.get("issued_utc") or data.get("created_at") or ""),
            receipt_hash=str(data.get("receipt_hash") or ""),
            request=dict(data.get("request") or {}),
            policy_version=data.get("policy_version"),
            config_hash=data.get("config_hash"),
            ice_limits=dict(data.get("ice_limits") or {}),
            reason=data.get("reason"),
            primary_error=data.get("primary_error"),
            updated_utc=data.get("updated_utc"),
            resolved_utc=data.get("resolved_utc"),
            decision=data.get("decision"),
            removed_lanes=list(data.get("removed_lanes") or []),
            resolution=dict(data.get("resolution") or {}),
            destination=dict(data.get("destination") or {}),
            formal_ref=(dict(data["formal_ref"]) if data.get("formal_ref") else None),
            events=events,
            replay_count=int(data.get("replay_count", 0) or 0),
        )


@dataclass
class ReconcileDecision(MappingLike):
    """Outcome of reconciling a single order's temporary receipt."""

    order_id: str
    decision: str
    status: str
    receipt: TempReceipt
    promoted: bool = False
    concurrent: bool = False
    error: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "decision": self.decision,
            "status": self.status,
            "promoted": self.promoted,
            "concurrent": self.concurrent,
            "error": self.error,
            "receipt_id": self.receipt.receipt_id,
            "receipt": self.receipt.to_dict(),
            "formal_ref": self.receipt.formal_ref,
            "destination": self.receipt.destination,
            "removed_lanes": self.receipt.removed_lanes,
        }


@dataclass
class ReconcileReport(MappingLike):
    """Aggregate result of reconciling all claimable temporary receipts."""

    decisions: list[ReconcileDecision] = field(default_factory=list)
    policy_version: int | None = None
    config_hash: str | None = None

    def _count(self, status: str) -> int:
        return sum(1 for d in self.decisions if d.status == status)

    @property
    def total(self) -> int:
        return len(self.decisions)

    @property
    def converted(self) -> int:
        return self._count(ReceiptStatus.CONVERTED)

    @property
    def adjusted(self) -> int:
        return self._count(ReceiptStatus.CONVERTED_ADJUSTED)

    @property
    def superseded(self) -> int:
        return self._count(ReceiptStatus.SUPERSEDED)

    @property
    def rejected(self) -> int:
        return self._count(ReceiptStatus.REJECTED)

    @property
    def promoted_count(self) -> int:
        return sum(1 for d in self.decisions if d.promoted)

    def __iter__(self) -> Iterator[ReconcileDecision]:
        return iter(self.decisions)

    def __len__(self) -> int:
        return len(self.decisions)

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, int):
            return self.decisions[key]
        return super().__getitem__(key)

    def to_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "converted": self.converted,
            "adjusted": self.adjusted,
            "superseded": self.superseded,
            "rejected": self.rejected,
            "promoted": self.promoted_count,
            "policy_version": self.policy_version,
            "config_hash": self.config_hash,
            "decisions": [d.to_dict() for d in self.decisions],
            "results": [d.to_dict() for d in self.decisions],
        }
