"""Shared BigQuery usage outbox helpers safe for both gateway and worker."""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone
from typing import Any

from common.openai_cost_allocation import usd_to_nanos


def bigquery_mode_enabled(mode: str) -> bool:
    return str(mode or "").strip().lower() in {"bigquery_shadow", "bigquery"}


def outbox_shard(key: str, shard_count: int) -> int:
    digest = hashlib.sha256(str(key).encode("utf-8")).digest()
    return int.from_bytes(digest[:4], "big") % max(1, int(shard_count))


def as_utc_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        )
    return None


def nonnegative_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def usd_weight_nanos(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return usd_to_nanos(value)
    except (ValueError, TypeError):
        return None


def snapshot_fingerprint(row: dict[str, Any]) -> str:
    return hashlib.sha256(
        json.dumps(row, sort_keys=True, separators=(",", ":"), default=str).encode("utf-8")
    ).hexdigest()


def monotonic_snapshot_revision(captured_at: datetime, fingerprint: str) -> int:
    epoch_ms = max(0, int(captured_at.astimezone(timezone.utc).timestamp() * 1000))
    suffix = int(fingerprint[:5], 16) % 1_000_000
    return epoch_ms * 1_000_000 + suffix


def json_safe_fact(fact: dict[str, Any]) -> dict[str, Any]:
    result = dict(fact)
    for field in ("usage_day", "recorded_at", "captured_at", "session_created_at"):
        value = result.get(field)
        if isinstance(value, datetime):
            result[field] = value.astimezone(timezone.utc).isoformat()
        elif isinstance(value, date):
            result[field] = value.isoformat()
    return result


def reservation_fact_from_record(
    reservation: dict[str, Any],
    *,
    reservation_id: str,
    project_id: str,
) -> dict[str, Any] | None:
    """Build one versioned billing_reservation_facts row matching BigQuery schema."""
    cleaned_id = str(reservation_id or "").strip()
    created_at = as_utc_datetime(reservation.get("created_at"))
    if not cleaned_id or created_at is None:
        return None
    breakdown = reservation.get("billing_estimated_cost_breakdown_usd")
    breakdown = breakdown if isinstance(breakdown, dict) else {}
    captured_at = as_utc_datetime(reservation.get("updated_at")) or created_at
    normalized = {
        "project_id": project_id,
        "usage_day": created_at.date().isoformat(),
        "reservation_id": cleaned_id,
        "billing_subject_id": str(reservation.get("billing_subject_id") or ""),
        "owner_uid": str(reservation.get("owner_uid") or ""),
        "status": str(reservation.get("status") or ""),
        "usage_reconciliation_status": str(
            reservation.get("usage_reconciliation_status") or ""
        ),
        "billing_assessed_cost_nanos": nonnegative_int(
            reservation.get("billing_assessed_cost_nanos")
        ),
        "estimated_cost_nanos": nonnegative_int(
            reservation.get("estimated_cost_nanos")
        ),
        "billing_model": str(reservation.get("billing_model") or ""),
        "input_uncached_weight_nanos": usd_weight_nanos(breakdown.get("input_uncached")),
        "input_cached_weight_nanos": usd_weight_nanos(breakdown.get("input_cached")),
        "cache_write_weight_nanos": usd_weight_nanos(breakdown.get("input_cache_write")),
        "output_weight_nanos": usd_weight_nanos(
            breakdown.get("output_including_reasoning")
        ),
        "captured_at": captured_at.astimezone(timezone.utc).isoformat(),
    }
    normalized["snapshot_fingerprint"] = snapshot_fingerprint(normalized)
    return normalized


def session_activity_fact_from_thread(
    thread: dict[str, Any],
    *,
    project_id: str,
    activity_basis: str,
    activity_at: datetime | None = None,
    fallback_session_id: str = "",
) -> dict[str, Any] | None:
    """Build one session_activity_facts row matching BigQuery schema."""
    effective_at = activity_at or as_utc_datetime(thread.get(activity_basis))
    session_id = str(thread.get("session_id") or fallback_session_id or "").strip()
    if effective_at is None or not session_id:
        return None
    created_at = as_utc_datetime(thread.get("openai_session_created_at"))
    captured_at = as_utc_datetime(thread.get("updated_at")) or effective_at
    normalized = {
        "project_id": project_id,
        "usage_day": effective_at.astimezone(timezone.utc).date().isoformat(),
        "session_id": session_id,
        "billing_subject_id": str(
            thread.get("billing_subject_id") or thread.get("uid") or ""
        ),
        "owner_uid": str(thread.get("uid") or ""),
        "environment_type": str(thread.get("openai_environment_type") or ""),
        "container_size": str(thread.get("openai_container_size") or ""),
        "session_created_at": (
            created_at.astimezone(timezone.utc).isoformat() if created_at else None
        ),
        "activity_basis": activity_basis,
        "captured_at": captured_at.astimezone(timezone.utc).isoformat(),
    }
    normalized["snapshot_fingerprint"] = snapshot_fingerprint(normalized)
    return normalized


def build_reservation_outbox_doc(
    *,
    reservation_id: str,
    reservation: dict[str, Any],
    project_id: str,
    shard_count: int,
    now: datetime | None = None,
) -> tuple[str, dict[str, Any]] | None:
    fact = reservation_fact_from_record(
        reservation,
        reservation_id=reservation_id,
        project_id=project_id,
    )
    if fact is None:
        return None
    ts = now or datetime.now(timezone.utc)
    captured_at = as_utc_datetime(reservation.get("updated_at")) or ts
    return (
        f"res_{fact['reservation_id']}",
        {
            "schema_version": 1,
            "record_type": "billing_reservation",
            "reservation_id": fact["reservation_id"],
            "usage_day": fact["usage_day"],
            "revision": monotonic_snapshot_revision(
                captured_at, fact["snapshot_fingerprint"]
            ),
            "shard_id": outbox_shard(fact["reservation_id"], shard_count),
            "status": "pending",
            "attempt_count": 0,
            "next_attempt_at": ts,
            "created_at": ts,
            "updated_at": ts,
            "fact": fact,
        },
    )


def build_session_activity_outbox_doc(
    *,
    thread: dict[str, Any],
    project_id: str,
    activity_basis: str,
    shard_count: int,
    now: datetime | None = None,
) -> tuple[str, dict[str, Any]] | None:
    fact = session_activity_fact_from_thread(
        thread,
        project_id=project_id,
        activity_basis=activity_basis,
    )
    if fact is None:
        return None
    ts = now or datetime.now(timezone.utc)
    captured_at = as_utc_datetime(thread.get("updated_at")) or ts
    doc_id = (
        f"act_{fact['session_id']}_{activity_basis}"
        if activity_basis == "openai_session_created_at"
        else f"act_{fact['session_id']}_{activity_basis}_{fact['usage_day']}"
    )
    return (
        doc_id,
        {
            "schema_version": 1,
            "record_type": "session_activity",
            "session_id": fact["session_id"],
            "activity_basis": activity_basis,
            "usage_day": fact["usage_day"],
            "revision": monotonic_snapshot_revision(
                captured_at, fact["snapshot_fingerprint"]
            ),
            "shard_id": outbox_shard(fact["session_id"], shard_count),
            "status": "pending",
            "attempt_count": 0,
            "next_attempt_at": ts,
            "created_at": ts,
            "updated_at": ts,
            "fact": fact,
        },
    )
