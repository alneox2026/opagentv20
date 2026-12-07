"""Durable usage export and BigQuery-backed daily reconciliation."""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable

from common.bigquery_outbox import (
    bigquery_mode_enabled,
    build_reservation_outbox_doc,
    build_session_activity_outbox_doc,
    json_safe_fact as _json_safe_fact,
)
from common.firestore import where_field_filter
from common.openai_cost_allocation import (
    is_turn_model_usage_attribution_complete,
    usd_to_nanos,
)
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
from services.agent_persistence_worker_v3.app.services.firestore_client import get_firestore_client

LOGGER = logging.getLogger(__name__)
_LEASE_SECONDS = 240
BIGQUERY_ALLOCATION_POLICY_VERSION = "openai-provider-cost-allocation-bigquery-v1"
_RECORD_TYPE_TABLES = {
    "turn_usage": "turn_usage_facts",
    "billing_reservation": "billing_reservation_facts",
    "session_activity": "session_activity_facts",
}


@dataclass(frozen=True)
class BigQueryExportResult:
    status: str
    scanned: int = 0
    exported: int = 0
    deferred: int = 0
    failed: int = 0


class BigQueryUsageExportService:
    """Drain the Firestore outbox with revision-safe, at-least-once delivery.

    BigQuery streaming inserts are not treated as exactly-once. Every exported
    row has a stable turn/revision identity and daily SQL collapses duplicates.
    """

    def __init__(
        self,
        *,
        firestore_client_factory: Callable[[], Any] | None = None,
        bigquery_client_factory: Callable[[], Any] | None = None,
        now: Callable[[], datetime] | None = None,
    ) -> None:
        self._settings = get_settings()
        self._firestore_client_factory = firestore_client_factory or get_firestore_client
        self._bigquery_client_factory = bigquery_client_factory or self._default_bigquery_client
        self._now = now or (lambda: datetime.now(timezone.utc))

    def export_shard_sync(self, shard_id: int) -> BigQueryExportResult:
        if not bigquery_mode_enabled(self._settings.openai_cost_aggregation_mode):
            return BigQueryExportResult("disabled")
        shard_count = self._settings.billing_reconciliation_shard_count
        if isinstance(shard_id, bool) or not 0 <= int(shard_id) < shard_count:
            raise ValueError("BigQuery usage export shard is outside the configured range.")

        client = self._firestore_client_factory()
        collection = client.collection(self._settings.bigquery_usage_outbox_collection)
        query = where_field_filter(collection, "shard_id", "==", int(shard_id))
        query = where_field_filter(query, "status", "==", "pending")
        query = where_field_filter(query, "next_attempt_at", "<=", self._now())
        query = query.limit(self._settings.bigquery_usage_export_batch_size)
        snapshots = list(query.stream())
        if not snapshots:
            return BigQueryExportResult("idle")

        claimed: list[dict[str, Any]] = []
        deferred = 0
        for snapshot in snapshots:
            item = self._claim(client, snapshot.reference)
            if item is None:
                deferred += 1
            else:
                claimed.append(item)
        if not claimed:
            return BigQueryExportResult("leased", scanned=len(snapshots), deferred=deferred)

        bq = self._bigquery_client_factory()
        grouped: dict[str, list[dict[str, Any]]] = {}
        for item in claimed:
            record_type = str(item.get("record_type") or "turn_usage").strip() or "turn_usage"
            if record_type not in _RECORD_TYPE_TABLES:
                self._finish(
                    client,
                    item,
                    success=False,
                    error=f"unsupported_record_type:{record_type}",
                )
                continue
            grouped.setdefault(record_type, []).append(item)

        exported = failed = 0
        for record_type, group_items in grouped.items():
            table_id = self._table_id(_RECORD_TYPE_TABLES[record_type])
            rows = [item["fact"] for item in group_items]
            row_ids = [
                self._row_id_for_record(record_type, item["fact"])
                for item in group_items
            ]
            try:
                errors = bq.insert_rows_json(table_id, rows, row_ids=row_ids)
            except Exception as exc:
                for item in group_items:
                    self._finish(client, item, success=False, error=type(exc).__name__)
                    failed += 1
                LOGGER.exception(
                    "BigQuery usage fact export failed for %s; outbox rows remain retryable.",
                    record_type,
                )
                continue

            failed_indexes: set[int] = set()
            malformed_row_errors = False
            for error in errors or []:
                raw_index = error.get("index") if isinstance(error, dict) else None
                if not str(raw_index or "").isdigit():
                    malformed_row_errors = True
                    continue
                row_index = int(raw_index)
                if not 0 <= row_index < len(group_items):
                    malformed_row_errors = True
                    continue
                failed_indexes.add(row_index)
            if malformed_row_errors:
                # If the API response cannot identify rejected rows, retain every
                # outbox row in this table group for retry rather than acknowledging ambiguous writes.
                failed_indexes = set(range(len(group_items)))
            for index, item in enumerate(group_items):
                success = index not in failed_indexes
                self._finish(
                    client,
                    item,
                    success=success,
                    error="bigquery_row_rejected" if not success else None,
                )
                if success:
                    exported += 1
                else:
                    failed += 1
        if failed and exported == 0:
            return BigQueryExportResult(
                "retryable_failure", len(snapshots), failed=failed, deferred=deferred
            )
        return BigQueryExportResult(
            "partial" if failed else "exported",
            scanned=len(snapshots),
            exported=exported,
            deferred=deferred,
            failed=failed,
        )

    def has_pending_for_day(self, usage_day: date) -> bool:
        if not bigquery_mode_enabled(self._settings.openai_cost_aggregation_mode):
            return False
        collection = self._firestore_client_factory().collection(
            self._settings.bigquery_usage_outbox_collection
        )
        query = where_field_filter(collection, "usage_day", "==", usage_day.isoformat())
        query = where_field_filter(query, "status", "==", "pending")
        return next(iter(query.limit(1).stream()), None) is not None

    def has_ledger_for_day(self, usage_day: date) -> bool:
        """Return whether Firestore holds at least one billing ledger recorded for this UTC day."""
        day_key = usage_day.isoformat()
        collection = self._firestore_client_factory().collection(
            self._settings.billing_ledger_collection
        )
        try:
            query = where_field_filter(collection, "usage_day", "==", day_key)
            return next(iter(query.limit(1).stream()), None) is not None
        except (AttributeError, ImportError, ModuleNotFoundError):
            start = datetime.combine(usage_day, datetime.min.time(), tzinfo=timezone.utc)
            end = start + timedelta(days=1)
            for snapshot in collection.stream():
                data = snapshot.to_dict() or {}
                if data.get("usage_day") == day_key:
                    return True
                if "usage_day" not in data:
                    created_at = _as_datetime(data.get("created_at"))
                    if created_at is not None and start <= created_at < end:
                        return True
            return False

    def mirror_provider_cost_rows(
        self,
        *,
        cost_day: date,
        rows: list[dict[str, Any]],
        reconciled_at: datetime,
    ) -> int:
        """Mirror Costs API rows while preserving provider quantity/unit verbatim."""
        if not bigquery_mode_enabled(self._settings.openai_cost_aggregation_mode) or not rows:
            return 0
        project = self._settings.openai_project_id
        table_id = self._table_id("provider_cost_rows")
        normalized_rows: list[dict[str, Any]] = []
        row_ids: list[str] = []
        for index, row in enumerate(rows):
            amount_numeric = _format_bigquery_numeric(row.get("amount_usd"), max_scale=9) or "0"
            quantity_numeric = _format_bigquery_numeric(row.get("provider_quantity"), max_scale=9)
            identity = {
                "project_id": project,
                "cost_day": cost_day.isoformat(),
                "row_index": index,
                "api_source": row.get("api_source"),
                "line_item": row.get("line_item"),
                "amount_usd": amount_numeric,
                "provider_quantity": quantity_numeric,
                "provider_quantity_unit": row.get("provider_quantity_unit"),
            }
            fingerprint = hashlib.sha256(
                json.dumps(identity, sort_keys=True, separators=(",", ":")).encode("utf-8")
            ).hexdigest()
            normalized_rows.append(
                {
                    "project_id": project,
                    "cost_day": cost_day.isoformat(),
                    "row_index": index,
                    "row_fingerprint": fingerprint,
                    "reconciled_at": reconciled_at.astimezone(timezone.utc).isoformat(),
                    "api_source": row.get("api_source"),
                    "line_item": row.get("line_item"),
                    "amount_usd": amount_numeric,
                    "provider_quantity": quantity_numeric,
                    "provider_quantity_unit": row.get("provider_quantity_unit"),
                    "semantic_quantity_unit": row.get("semantic_quantity_unit"),
                    "semantic_quantity_unit_source": row.get("semantic_quantity_unit_source"),
                }
            )
            row_ids.append(hashlib.sha256(f"{project}:{cost_day}:{index}:{fingerprint}".encode()).hexdigest())
        errors = self._bigquery_client_factory().insert_rows_json(
            table_id,
            normalized_rows,
            row_ids=row_ids,
        )
        if errors:
            raise RetryableWorkerError("BigQuery rejected one or more mirrored OpenAI Costs API rows.")
        return len(normalized_rows)

    def _claim(self, client: Any, reference: Any) -> dict[str, Any] | None:
        from google.cloud import firestore

        now = self._now()
        token = uuid.uuid4().hex
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def claim(tx: Any) -> dict[str, Any] | None:
            snapshot = reference.get(transaction=tx)
            if not snapshot.exists:
                return None
            record = snapshot.to_dict() or {}
            if record.get("status") != "pending":
                return None
            next_attempt = _as_datetime(record.get("next_attempt_at"))
            lease_until = _as_datetime(record.get("lease_until"))
            if next_attempt is not None and next_attempt > now:
                return None
            if lease_until is not None and lease_until > now:
                return None
            fact = record.get("fact")
            if not isinstance(fact, dict):
                tx.update(reference, {"last_error": "outbox_fact_missing"})
                return None
            tx.update(
                reference,
                {
                    "lease_token": token,
                    "lease_until": now + timedelta(seconds=_LEASE_SECONDS),
                    "attempt_count": int(record.get("attempt_count", 0)) + 1,
                    "updated_at": now,
                },
            )
            return {
                "reference": reference,
                "lease_token": token,
                "record_type": str(record.get("record_type") or "turn_usage").strip() or "turn_usage",
                "revision": int(record.get("revision", fact.get("revision", 0))),
                "fact": _json_safe_fact(fact),
            }

        return claim(transaction)

    def _finish(
        self,
        client: Any,
        item: dict[str, Any],
        *,
        success: bool,
        error: str | None,
    ) -> None:
        from google.cloud import firestore

        now = self._now()
        reference = item["reference"]
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def finish(tx: Any) -> None:
            snapshot = reference.get(transaction=tx)
            if not snapshot.exists:
                return
            record = snapshot.to_dict() or {}
            if record.get("lease_token") != item["lease_token"]:
                return
            current_revision = int(record.get("revision", 0))
            exported_revision = int(item["revision"])
            updates: dict[str, Any] = {
                "lease_token": firestore.DELETE_FIELD,
                "lease_until": firestore.DELETE_FIELD,
                "updated_at": now,
            }
            if success and current_revision == exported_revision:
                # BigQuery now holds the durable fact. Remove the transient
                # Firestore outbox document so the mirror does not grow with
                # every turn; a later authoritative usage revision recreates it.
                tx.delete(reference)
                return
            else:
                attempt = max(1, int(record.get("attempt_count", 1)))
                retry_seconds = min(21600, 30 * (2 ** min(attempt - 1, 10)))
                updates.update(
                    {
                        "status": "pending",
                        "next_attempt_at": now + timedelta(seconds=retry_seconds),
                        "last_error": error or ("newer_revision_pending" if success else "export_failed"),
                    }
                )
            tx.update(reference, updates)

        finish(transaction)

    def _table_id(self, table_name: str) -> str:
        project = _safe_identifier(self._settings.project_id)
        dataset = _safe_identifier(self._settings.bigquery_usage_dataset_id)
        table = _safe_identifier(table_name)
        return f"{project}.{dataset}.{table}"

    def _default_bigquery_client(self):
        from google.cloud import bigquery

        return bigquery.Client(project=self._settings.project_id, location=self._settings.bigquery_usage_location)

    @staticmethod
    def _row_id(fact: dict[str, Any]) -> str:
        source_key = f"{fact['project_id']}:{fact['turn_id']}:{fact['revision']}"
        return hashlib.sha256(source_key.encode("utf-8")).hexdigest()

    @classmethod
    def _row_id_for_record(cls, record_type: str, fact: dict[str, Any]) -> str:
        if record_type == "billing_reservation":
            source_key = (
                f"{fact['project_id']}:{fact['reservation_id']}:{fact['snapshot_fingerprint']}"
            )
            return hashlib.sha256(source_key.encode("utf-8")).hexdigest()
        if record_type == "session_activity":
            source_key = (
                f"{fact['project_id']}:{fact['session_id']}:{fact['usage_day']}:{fact['snapshot_fingerprint']}"
            )
            return hashlib.sha256(source_key.encode("utf-8")).hexdigest()
        return cls._row_id(fact)


class BigQueryUsageAggregationService:
    """Materialize daily customer/model and session facts outside worker RAM."""

    def __init__(
        self,
        *,
        bigquery_client_factory: Callable[[], Any] | None = None,
    ) -> None:
        self._settings = get_settings()
        self._bigquery_client_factory = bigquery_client_factory or BigQueryUsageExportService(
            bigquery_client_factory=None
        )._default_bigquery_client

    def refresh_day(self, usage_day: date) -> dict[str, Any]:
        if not bigquery_mode_enabled(self._settings.openai_cost_aggregation_mode):
            return {"status": "disabled"}
        project = _safe_identifier(self._settings.project_id)
        dataset = _safe_identifier(self._settings.bigquery_usage_dataset_id)
        openai_project = self._settings.openai_project_id
        if not openai_project:
            raise RetryableWorkerError("BigQuery usage aggregation requires OPENAI_PROJECT_ID.")
        facts = f"`{project}.{dataset}.turn_usage_facts`"
        reservations = f"`{project}.{dataset}.billing_reservation_facts`"
        activity = f"`{project}.{dataset}.session_activity_facts`"
        customers = f"`{project}.{dataset}.daily_customer_usage`"
        sessions = f"`{project}.{dataset}.daily_session_usage`"
        sql = f"""
        CREATE TEMP TABLE latest_turns AS
        SELECT * EXCEPT(revision_rank)
        FROM (
          SELECT f.*,
            ROW_NUMBER() OVER (
              PARTITION BY project_id, turn_id
              ORDER BY revision DESC, recorded_at DESC
            ) AS revision_rank
          FROM {facts} AS f
          WHERE usage_day = @usage_day AND project_id = @openai_project_id
        )
        WHERE revision_rank = 1;

        CREATE TEMP TABLE latest_reservations AS
        SELECT * EXCEPT(snapshot_rank)
        FROM (
          SELECT r.*,
            ROW_NUMBER() OVER (
              PARTITION BY project_id, reservation_id
              ORDER BY IF(usage_day = @usage_day, 0, 1), captured_at DESC, snapshot_fingerprint DESC
            ) AS snapshot_rank
          FROM {reservations} AS r
          WHERE usage_day BETWEEN DATE_SUB(@usage_day, INTERVAL 1 DAY) AND DATE_ADD(@usage_day, INTERVAL 1 DAY)
            AND project_id = @openai_project_id
        )
        WHERE snapshot_rank = 1;

        CREATE TEMP TABLE joined_turns AS
        SELECT
          t.*,
          r.reservation_id AS matched_reservation_id,
          r.billing_subject_id AS reservation_subject_id,
          r.owner_uid AS reservation_owner_uid,
          r.status AS reservation_status,
          r.usage_reconciliation_status,
          COALESCE(r.billing_model, t.model) AS assessed_model,
          COALESCE(r.billing_assessed_cost_nanos,
            IF(r.status IN ('settled', 'settled_shortfall', 'late_settled', 'late_settled_shortfall'), r.estimated_cost_nanos, NULL)
          ) AS assessed_cost_nanos,
          r.input_uncached_weight_nanos,
          r.input_cached_weight_nanos,
          r.cache_write_weight_nanos,
          r.output_weight_nanos,
          (r.reservation_id IS NOT NULL AND r.billing_subject_id = t.billing_subject_id
            AND r.owner_uid = t.owner_uid) AS reservation_identity_matches,
          (r.status IN ('settled', 'settled_shortfall', 'late_settled', 'late_settled_shortfall')
            AND COALESCE(r.usage_reconciliation_status, 'complete') IN ('complete', 'not_applicable'))
            AS settlement_ready
        FROM latest_turns AS t
        LEFT JOIN latest_reservations AS r
          ON r.project_id = t.project_id AND r.reservation_id = t.turn_id;

        CREATE TEMP TABLE turn_component_amounts AS
        WITH component_weights AS (
          SELECT turn_id, billing_subject_id, owner_uid, assessed_model AS model,
            pricing_version, assessed_cost_nanos, component_kind,
            GREATEST(COALESCE(weight_nanos, 0), 0) AS weight_nanos
          FROM joined_turns
          CROSS JOIN UNNEST([
            STRUCT('input_uncached_tokens' AS component_kind, input_uncached_weight_nanos AS weight_nanos),
            STRUCT('input_cached_tokens' AS component_kind, input_cached_weight_nanos AS weight_nanos),
            STRUCT('cache_write_proxy_tokens' AS component_kind, cache_write_weight_nanos AS weight_nanos),
            STRUCT('output_tokens' AS component_kind, output_weight_nanos AS weight_nanos)
          ])
        ), totals AS (
          SELECT *, SUM(weight_nanos) OVER (PARTITION BY turn_id) AS weight_total
          FROM component_weights
        ), floors AS (
          SELECT *,
            IF(weight_total > 0 AND assessed_cost_nanos IS NOT NULL,
              CAST(DIV(CAST(assessed_cost_nanos AS BIGNUMERIC) * weight_nanos, weight_total) AS INT64), 0) AS base_nanos,
            IF(weight_total > 0 AND assessed_cost_nanos IS NOT NULL,
              MOD(CAST(assessed_cost_nanos AS BIGNUMERIC) * weight_nanos, weight_total),
              CAST(0 AS BIGNUMERIC)) AS remainder_numerator
          FROM totals
        ), ranked AS (
          SELECT *,
            ROW_NUMBER() OVER (PARTITION BY turn_id ORDER BY remainder_numerator DESC, component_kind ASC) AS remainder_rank,
            assessed_cost_nanos - SUM(base_nanos) OVER (PARTITION BY turn_id) AS leftover_nanos
          FROM floors
        )
        SELECT turn_id, billing_subject_id, owner_uid, model, pricing_version,
          component_kind, base_nanos + IF(remainder_rank <= leftover_nanos, 1, 0) AS provisional_nanos
        FROM ranked;

        CREATE TEMP TABLE turn_component_pivot AS
        SELECT turn_id,
          SUM(IF(component_kind = 'input_uncached_tokens', provisional_nanos, 0)) AS provisional_input_uncached_nanos,
          SUM(IF(component_kind = 'input_cached_tokens', provisional_nanos, 0)) AS provisional_input_cached_nanos,
          SUM(IF(component_kind = 'cache_write_proxy_tokens', provisional_nanos, 0)) AS provisional_cache_write_nanos,
          SUM(IF(component_kind = 'output_tokens', provisional_nanos, 0)) AS provisional_output_nanos,
          SUM(provisional_nanos) AS turn_weight_total
        FROM turn_component_amounts GROUP BY turn_id;

        CREATE TEMP TABLE daily_session_rows AS
        WITH activity_latest AS (
          SELECT * EXCEPT(snapshot_rank)
          FROM (
            SELECT a.*,
              ROW_NUMBER() OVER (PARTITION BY project_id, usage_day, session_id, activity_basis
                ORDER BY captured_at DESC, snapshot_fingerprint DESC) AS snapshot_rank
            FROM {activity} AS a
            WHERE usage_day = @usage_day AND project_id = @openai_project_id
          ) WHERE snapshot_rank = 1
        ), turn_sessions AS (
          SELECT project_id, usage_day, session_id,
            IF(COUNT(DISTINCT billing_subject_id) = 1, ANY_VALUE(billing_subject_id), NULL) AS billing_subject_id,
            IF(COUNT(DISTINCT owner_uid) = 1, ANY_VALUE(owner_uid), NULL) AS owner_uid,
            IF(COUNT(DISTINCT environment_type) = 1, ANY_VALUE(environment_type), NULL) AS environment_type,
            IF(COUNT(DISTINCT container_size) = 1, ANY_VALUE(container_size), NULL) AS container_size,
            COUNT(DISTINCT turn_id) AS turn_count,
            SUM(COALESCE(root_turn_duration_ms, 0)) AS root_turn_duration_ms,
            COUNTIF(COALESCE(root_turn_duration_complete, FALSE) AND root_turn_count = 1
              AND root_turn_duration_ms >= 1000
              AND root_turn_duration_source = 'openai_turn_started_at_completed_at')
              = COUNT(DISTINCT turn_id) AS duration_attribution_complete,
            COUNT(DISTINCT billing_subject_id) = 1 AND COUNT(DISTINCT owner_uid) = 1
              AND COUNT(DISTINCT environment_type) = 1 AND COUNT(DISTINCT container_size) = 1
              AND COUNTIF(billing_subject_id IS NULL OR billing_subject_id = '') = 0
              AND COUNTIF(owner_uid IS NULL OR owner_uid = '') = 0
              AND COUNTIF(session_created_at IS NULL) = 0 AS session_attribution_complete
          FROM latest_turns
          WHERE session_id IS NOT NULL AND session_id != ''
          GROUP BY project_id, usage_day, session_id
        ), all_sources AS (
          SELECT * FROM turn_sessions
          UNION ALL
          SELECT project_id, usage_day, session_id, billing_subject_id, owner_uid,
            environment_type, container_size, 0 AS turn_count, 0 AS root_turn_duration_ms,
            CAST(NULL AS BOOL) AS duration_attribution_complete,
            billing_subject_id IS NOT NULL AND billing_subject_id != ''
              AND owner_uid IS NOT NULL AND owner_uid != ''
              AND environment_type IS NOT NULL AND environment_type != ''
              AND container_size IS NOT NULL AND container_size != ''
              AND session_created_at IS NOT NULL AS session_attribution_complete
          FROM activity_latest
        )
        SELECT project_id, usage_day, session_id,
          IF(COUNT(DISTINCT billing_subject_id) = 1, ANY_VALUE(billing_subject_id), NULL) AS billing_subject_id,
          IF(COUNT(DISTINCT owner_uid) = 1, ANY_VALUE(owner_uid), NULL) AS owner_uid,
          IF(COUNT(DISTINCT environment_type) = 1, ANY_VALUE(environment_type), NULL) AS environment_type,
          IF(COUNT(DISTINCT container_size) = 1, ANY_VALUE(container_size), NULL) AS container_size,
          SUM(turn_count) AS turn_count,
          SUM(root_turn_duration_ms) AS root_turn_duration_ms,
          IF(COUNTIF(environment_type = 'openai_hosted') = 0, TRUE,
            SUM(turn_count) > 0 AND COUNTIF(turn_count > 0 AND environment_type = 'openai_hosted'
              AND NOT COALESCE(duration_attribution_complete, FALSE)) = 0) AS duration_attribution_complete,
          COUNT(DISTINCT billing_subject_id) = 1 AND COUNT(DISTINCT owner_uid) = 1
            AND COUNT(DISTINCT environment_type) = 1 AND COUNT(DISTINCT container_size) = 1
            AND COUNTIF(billing_subject_id IS NULL OR billing_subject_id = '') = 0
            AND COUNTIF(owner_uid IS NULL OR owner_uid = '') = 0
            AND COUNTIF(session_attribution_complete = FALSE) = 0 AS session_attribution_complete
        FROM all_sources GROUP BY project_id, usage_day, session_id;

        BEGIN TRANSACTION;
        DELETE FROM {customers}
        WHERE usage_day = @usage_day AND project_id = @openai_project_id;
        INSERT INTO {customers} (
          project_id, usage_day, billing_subject_id, owner_uid, model, pricing_version,
          turn_count, estimated_cost_usd_nanos, input_uncached_tokens,
          input_cached_tokens, input_cache_write_tokens, output_tokens,
          provisional_input_uncached_nanos, provisional_input_cached_nanos,
          provisional_cache_write_nanos, provisional_output_nanos,
          ledger_turn_count, reservation_turn_count,
          web_search_calls, model_usage_complete, resource_usage_complete,
          wallet_identity_complete, settlement_ready,
          provisional_components_complete, refreshed_at
        )
        SELECT
          j.project_id, j.usage_day,
          COALESCE(NULLIF(j.billing_subject_id, ''), '__unattributed__'), ANY_VALUE(j.owner_uid),
          COALESCE(j.model, 'unknown'), j.pricing_version, COUNT(DISTINCT j.turn_id),
          SUM(COALESCE(j.estimated_cost_usd_nanos, 0)),
          SUM(COALESCE(j.input_uncached_tokens, 0)), SUM(COALESCE(j.input_cached_tokens, 0)),
          SUM(COALESCE(j.input_cache_write_tokens, 0)), SUM(COALESCE(j.output_tokens, 0)),
          SUM(COALESCE(c.provisional_input_uncached_nanos, 0)),
          SUM(COALESCE(c.provisional_input_cached_nanos, 0)),
          SUM(COALESCE(c.provisional_cache_write_nanos, 0)),
          SUM(COALESCE(c.provisional_output_nanos, 0)),
          COUNT(DISTINCT j.turn_id), COUNTIF(j.matched_reservation_id IS NOT NULL),
          SUM(COALESCE(j.web_search_calls, 0)),
          LOGICAL_AND(COALESCE(j.token_usage_complete, FALSE)),
          LOGICAL_AND(COALESCE(j.resource_usage_attribution_complete, FALSE)),
          COUNT(DISTINCT j.billing_subject_id) = 1
            AND COUNTIF(j.billing_subject_id IS NULL OR j.billing_subject_id = '') = 0
            AND COUNTIF(j.billing_subject_id = '__unattributed__') = 0
            AND COUNT(DISTINCT j.owner_uid) = 1
            AND COUNTIF(j.owner_uid IS NULL OR j.owner_uid = '') = 0,
          LOGICAL_AND(COALESCE(j.settlement_ready, FALSE)),
          LOGICAL_AND(j.assessed_cost_nanos IS NOT NULL
            AND (j.assessed_cost_nanos = 0 OR COALESCE(c.turn_weight_total, 0) > 0)
            AND COALESCE(j.reservation_identity_matches, FALSE)),
          CURRENT_TIMESTAMP()
        FROM joined_turns AS j
        LEFT JOIN turn_component_pivot AS c USING (turn_id)
        GROUP BY j.project_id, j.usage_day,
          COALESCE(NULLIF(j.billing_subject_id, ''), '__unattributed__'),
          COALESCE(j.model, 'unknown'), j.pricing_version;

        DELETE FROM {sessions}
        WHERE usage_day = @usage_day AND project_id = @openai_project_id;
        INSERT INTO {sessions} (
          project_id, usage_day, session_id, billing_subject_id, owner_uid,
          environment_type, container_size, turn_count, root_turn_duration_ms,
          duration_attribution_complete, session_attribution_complete, refreshed_at
        )
        SELECT
          project_id, usage_day, session_id, billing_subject_id, owner_uid,
          environment_type, container_size, turn_count, root_turn_duration_ms,
          duration_attribution_complete, session_attribution_complete,
          CURRENT_TIMESTAMP()
        FROM daily_session_rows;
        COMMIT TRANSACTION;

        SELECT
          COUNT(DISTINCT billing_subject_id) AS customer_count,
          COUNT(DISTINCT turn_id) AS turn_count,
          SUM(COALESCE(estimated_cost_usd_nanos, 0)) AS local_estimate_nanos,
          SUM(COALESCE(input_uncached_tokens, 0)) AS input_uncached_tokens,
          SUM(COALESCE(input_cached_tokens, 0)) AS input_cached_tokens,
          SUM(COALESCE(input_cache_write_tokens, 0)) AS input_cache_write_tokens,
          SUM(COALESCE(output_tokens, 0)) AS output_tokens,
          SUM(COALESCE(web_search_calls, 0)) AS web_search_calls,
          COUNT(DISTINCT session_id) AS session_count,
          (SELECT COUNTIF(owner_uid IS NULL OR owner_uid = '' OR billing_subject_id = '__unattributed__') FROM latest_turns) AS unattributed_turn_count,
          (SELECT COUNTIF(session_id IS NULL OR session_id = '') FROM latest_turns) AS missing_session_id_turn_count,
          (SELECT COUNTIF(matched_reservation_id IS NULL) FROM joined_turns) AS missing_reservation_count,
          (SELECT COUNTIF(NOT reservation_identity_matches) FROM joined_turns WHERE matched_reservation_id IS NOT NULL) AS reservation_identity_mismatch_count,
          (SELECT COUNTIF(NOT COALESCE(settlement_ready, FALSE)) FROM joined_turns) AS pending_settlement_count,
          (SELECT COUNTIF(usage_reconciliation_status = 'pending') FROM joined_turns) AS pending_provider_usage_count,
          (SELECT COUNTIF(usage_reconciliation_status = 'manual_review') FROM joined_turns) AS manual_review_provider_usage_count,
          (SELECT COUNTIF(assessed_cost_nanos IS NULL) FROM joined_turns) AS missing_assessment_count,
          (SELECT COUNTIF(r.reservation_id IS NOT NULL AND t.turn_id IS NULL)
             FROM latest_reservations AS r LEFT JOIN latest_turns AS t
               ON t.project_id = r.project_id AND t.turn_id = r.reservation_id
             WHERE r.usage_day = @usage_day) AS orphan_reservation_count
        FROM latest_turns;
        """
        from google.cloud import bigquery

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("usage_day", "DATE", usage_day.isoformat()),
                bigquery.ScalarQueryParameter("openai_project_id", "STRING", openai_project),
            ]
        )
        client = self._bigquery_client_factory()
        job = client.query(sql, job_config=job_config, location=self._settings.bigquery_usage_location)
        try:
            row = next(iter(job.result()), None)
        except Exception as exc:
            raise _bigquery_query_error("daily usage aggregation", job, exc) from exc
        return {
            "status": "refreshed",
            "usage_day": usage_day.isoformat(),
            "job_id": getattr(job, "job_id", None),
            **(dict(row.items()) if row is not None else {}),
        }

    def get_day_max_source_timestamp(self, usage_day: date) -> str | None:
        """Return latest source export/revision timestamp for one UTC day, or None if empty."""
        if not bigquery_mode_enabled(self._settings.openai_cost_aggregation_mode):
            return None
        project = _safe_identifier(self._settings.project_id)
        dataset = _safe_identifier(self._settings.bigquery_usage_dataset_id)
        openai_project = self._settings.openai_project_id
        if not openai_project:
            raise RetryableWorkerError("BigQuery usage aggregation requires OPENAI_PROJECT_ID.")
        facts = f"`{project}.{dataset}.turn_usage_facts`"
        reservations = f"`{project}.{dataset}.billing_reservation_facts`"
        activity = f"`{project}.{dataset}.session_activity_facts`"
        sql = f"""
        SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', NULLIF(GREATEST(
          COALESCE((SELECT MAX(recorded_at) FROM {facts}
            WHERE usage_day = @usage_day AND project_id = @openai_project_id), TIMESTAMP '1970-01-01 00:00:00+00'),
          COALESCE((SELECT MAX(captured_at) FROM {reservations}
            WHERE usage_day = @usage_day AND project_id = @openai_project_id), TIMESTAMP '1970-01-01 00:00:00+00'),
          COALESCE((SELECT MAX(captured_at) FROM {activity}
            WHERE usage_day = @usage_day AND project_id = @openai_project_id), TIMESTAMP '1970-01-01 00:00:00+00')
        ), TIMESTAMP '1970-01-01 00:00:00+00'), 'UTC') AS max_source_timestamp
        """
        from google.cloud import bigquery

        job_config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("usage_day", "DATE", usage_day.isoformat()),
                bigquery.ScalarQueryParameter("openai_project_id", "STRING", openai_project),
            ]
        )
        client = self._bigquery_client_factory()
        job = client.query(sql, job_config=job_config, location=self._settings.bigquery_usage_location)
        try:
            row = next(iter(job.result()), None)
        except Exception as exc:
            raise _bigquery_query_error("source watermark lookup", job, exc) from exc
        if row is None:
            return None
        value = row.get("max_source_timestamp")
        return str(value).strip() if value else None


def _parse_customer_target_row(
    result: Any,
) -> tuple[str, dict[str, str], dict[str, dict[str, Any]]] | None:
    subject_id = str(result.get("billing_subject_id") or "").strip()
    owner_uid = str(result.get("owner_uid") or "").strip()
    if not subject_id or not owner_uid:
        return None
    try:
        targets = json.loads(result.get("component_targets_json") or "[]")
    except (TypeError, ValueError) as exc:
        raise RetryableWorkerError(
            "BigQuery returned invalid customer component targets."
        ) from exc
    component_targets: dict[str, dict[str, Any]] = {}
    for target in targets:
        if not isinstance(target, dict):
            continue
        component = str(target.get("component_key") or "").strip()
        if not component:
            continue
        try:
            evidence = json.loads(target.get("allocation_evidence_json") or "[]")
        except (TypeError, ValueError) as exc:
            raise RetryableWorkerError(
                "BigQuery returned invalid component allocation evidence."
            ) from exc
        for item in evidence:
            if isinstance(item, dict) and isinstance(
                item.get("session_duration_weight_evidence_json"), str
            ):
                try:
                    parsed_sessions = json.loads(
                        item.pop("session_duration_weight_evidence_json")
                    )
                except ValueError as exc:
                    raise RetryableWorkerError(
                        "BigQuery returned invalid hosted-session evidence."
                    ) from exc
                if not isinstance(parsed_sessions, list):
                    raise RetryableWorkerError(
                        "BigQuery returned invalid hosted-session evidence."
                    )
                for session_record in parsed_sessions:
                    if (
                        isinstance(session_record, dict)
                        and "session_created_at" in session_record
                        and session_record["session_created_at"] is not None
                    ):
                        parsed_created_at = _parse_utc_datetime(
                            session_record["session_created_at"]
                        )
                        if parsed_created_at is None:
                            raise RetryableWorkerError(
                                "BigQuery returned invalid hosted-session evidence."
                            )
                        session_record["session_created_at"] = parsed_created_at
                item["session_duration_weight_evidence"] = parsed_sessions
        component_targets[component] = {
            "provider_actual_cost_nanos": _nonnegative_int(
                target.get("provider_actual_cost_nanos")
            )
            or 0,
            "provisional_assessed_cost_nanos": _nonnegative_int(
                target.get("provisional_assessed_cost_nanos")
            )
            or 0,
            "allocation_evidence": evidence if isinstance(evidence, list) else [],
        }
    if not component_targets:
        return None
    return subject_id, {"owner_uid": owner_uid}, component_targets


class BigQueryCostAllocationService:
    """Allocate verified provider rows in SQL and stream customer results."""

    def __init__(self, *, bigquery_client_factory: Callable[[], Any] | None = None) -> None:
        self._settings = get_settings()
        self._bigquery_client_factory = bigquery_client_factory or BigQueryUsageExportService(
            bigquery_client_factory=None
        )._default_bigquery_client

    def _build_allocation_query_parameters(
        self,
        *,
        usage_day: date,
        provider_rows: list[dict[str, Any]],
        source_summary: dict[str, Any] | None = None,
    ) -> list[Any]:
        json_rows = [
            {
                "row_index": row_index,
                "line_item": str(row.get("line_item") or ""),
                "api_source": str(row.get("api_source") or ""),
                "amount_nanos": usd_to_nanos(row.get("amount_usd")),
                "provider_quantity": str(row.get("provider_quantity"))
                if row.get("provider_quantity") is not None
                else None,
                "provider_quantity_unit": row.get("provider_quantity_unit"),
                "semantic_quantity_unit": row.get("semantic_quantity_unit"),
                "semantic_quantity_unit_source": row.get("semantic_quantity_unit_source"),
            }
            for row_index, row in enumerate(provider_rows)
        ]
        from google.cloud import bigquery

        missing_count = int((source_summary or {}).get("missing_session_id_turn_count", 0) or 0)
        unattributed_count = int((source_summary or {}).get("unattributed_turn_count", 0) or 0)
        return [
            bigquery.ScalarQueryParameter("usage_day", "DATE", usage_day.isoformat()),
            bigquery.ScalarQueryParameter(
                "openai_project_id", "STRING", self._settings.openai_project_id
            ),
            bigquery.ScalarQueryParameter(
                "provider_rows_json", "STRING", json.dumps(json_rows, separators=(",", ":"))
            ),
            bigquery.ScalarQueryParameter(
                "missing_session_id_turn_count",
                "INT64",
                missing_count,
            ),
            bigquery.ScalarQueryParameter(
                "container_source_complete",
                "BOOL",
                missing_count == 0 and unattributed_count == 0,
            ),
        ]

    def allocate_day(
        self,
        *,
        usage_day: date,
        provider_rows: list[dict[str, Any]],
        source_summary: dict[str, Any] | None = None,
    ):
        """Return a small audit summary and a lazy customer-work iterable.

        BigQuery returns one row per customer with only that customer's
        verified component targets. The RowIterator is consumed by the
        existing bounded Firestore work-queue writer; customer aggregates are
        never collected into a worker-side dictionary.
        """
        if self._settings.openai_cost_aggregation_mode != "bigquery":
            raise RetryableWorkerError("Authoritative BigQuery allocation mode is not enabled.")
        project = _safe_identifier(self._settings.project_id)
        dataset = _safe_identifier(self._settings.bigquery_usage_dataset_id)
        sql = _allocation_sql(
            project=project,
            dataset=dataset,
            openai_project=self._settings.openai_project_id,
        )
        from google.cloud import bigquery

        config = bigquery.QueryJobConfig(
            query_parameters=self._build_allocation_query_parameters(
                usage_day=usage_day,
                provider_rows=provider_rows,
                source_summary=source_summary,
            )
        )
        job = self._bigquery_client_factory().query(
            sql, job_config=config, location=self._settings.bigquery_usage_location
        )
        try:
            iterator = iter(job.result(page_size=1000))
            first = next(iterator, None)
        except Exception as exc:
            raise _bigquery_query_error("cost allocation", job, exc) from exc
        if first is None:
            raise RetryableWorkerError("BigQuery allocation query returned no summary row.")
        try:
            summary = json.loads(first["summary_json"] or "{}")
        except (KeyError, TypeError, ValueError) as exc:
            raise RetryableWorkerError("BigQuery allocation query returned invalid summary JSON.") from exc

        def customer_rows():
            from itertools import chain

            for result in chain((first,), iterator):
                parsed = _parse_customer_target_row(result)
                if parsed is not None:
                    yield parsed

        return summary, customer_rows()

    def allocate_day_to_table(
        self,
        *,
        usage_day: date,
        provider_rows: list[dict[str, Any]],
        generation: str,
        shard_count: int,
        source_summary: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Allocate a day in BigQuery, stage sharded customer targets, and return summary."""
        if self._settings.openai_cost_aggregation_mode != "bigquery":
            raise RetryableWorkerError("Authoritative BigQuery allocation mode is not enabled.")
        project = _safe_identifier(self._settings.project_id)
        dataset = _safe_identifier(self._settings.bigquery_usage_dataset_id)
        sql = _allocation_staging_sql(
            project=project,
            dataset=dataset,
            openai_project=self._settings.openai_project_id,
        )
        from google.cloud import bigquery

        params = self._build_allocation_query_parameters(
            usage_day=usage_day,
            provider_rows=provider_rows,
            source_summary=source_summary,
        )
        params.extend(
            [
                bigquery.ScalarQueryParameter("generation", "STRING", generation),
                bigquery.ScalarQueryParameter("shard_count", "INT64", max(int(shard_count), 1)),
            ]
        )
        job = self._bigquery_client_factory().query(
            sql,
            job_config=bigquery.QueryJobConfig(query_parameters=params),
            location=self._settings.bigquery_usage_location,
        )
        try:
            iterator = iter(job.result(page_size=10))
            first = next(iterator, None)
        except Exception as exc:
            raise _bigquery_query_error("cost allocation staging", job, exc) from exc
        if first is None:
            raise RetryableWorkerError("BigQuery staging allocation query returned no summary row.")
        try:
            summary = json.loads(first["summary_json"] or "{}")
        except (KeyError, TypeError, ValueError) as exc:
            raise RetryableWorkerError("BigQuery allocation query returned invalid summary JSON.") from exc
        if not isinstance(summary, dict):
            raise RetryableWorkerError("BigQuery allocation query returned invalid summary JSON.")
        return summary

    def stream_allocated_shard(
        self,
        *,
        usage_day: date,
        generation: str,
        shard_id: int,
        after_billing_subject_id: str | None = None,
        limit: int | None = None,
    ):
        """Yield staged customer target rows for one generation shard from BigQuery."""
        if self._settings.openai_cost_aggregation_mode != "bigquery":
            raise RetryableWorkerError("Authoritative BigQuery allocation mode is not enabled.")
        project = _safe_identifier(self._settings.project_id)
        dataset = _safe_identifier(self._settings.bigquery_usage_dataset_id)
        after_clause = (
            "\n          AND billing_subject_id > @after_billing_subject_id"
            if after_billing_subject_id
            else ""
        )
        limit_clause = "\n        LIMIT @limit" if limit is not None else ""
        sql = f"""
        SELECT billing_subject_id, owner_uid, component_targets_json
        FROM `{project}.{dataset}.daily_customer_allocation_targets`
        WHERE usage_day = @usage_day
          AND project_id = @openai_project_id
          AND generation = @generation
          AND shard_id = @shard_id{after_clause}
        ORDER BY billing_subject_id{limit_clause};
        """
        from google.cloud import bigquery

        query_params = [
            bigquery.ScalarQueryParameter("usage_day", "DATE", usage_day.isoformat()),
            bigquery.ScalarQueryParameter(
                "openai_project_id", "STRING", self._settings.openai_project_id
            ),
            bigquery.ScalarQueryParameter("generation", "STRING", generation),
            bigquery.ScalarQueryParameter("shard_id", "INT64", int(shard_id)),
        ]
        if after_billing_subject_id:
            query_params.append(
                bigquery.ScalarQueryParameter(
                    "after_billing_subject_id", "STRING", after_billing_subject_id
                )
            )
        if limit is not None:
            query_params.append(
                bigquery.ScalarQueryParameter("limit", "INT64", max(1, int(limit)))
            )

        config = bigquery.QueryJobConfig(query_parameters=query_params)
        job = self._bigquery_client_factory().query(
            sql, job_config=config, location=self._settings.bigquery_usage_location
        )
        try:
            iterator = iter(job.result(page_size=1000))
        except Exception as exc:
            raise _bigquery_query_error("stream allocated shard", job, exc) from exc

        for result in iterator:
            parsed = _parse_customer_target_row(result)
            if parsed is not None:
                yield parsed

    def cleanup_superseded_staging_generations(
        self,
        *,
        usage_day: date,
        active_generation: str,
    ) -> None:
        """Remove BigQuery staging rows strictly older than the active generation."""
        if self._settings.openai_cost_aggregation_mode != "bigquery" or not active_generation:
            return
        project = _safe_identifier(self._settings.project_id)
        dataset = _safe_identifier(self._settings.bigquery_usage_dataset_id)
        targets = f"`{project}.{dataset}.daily_customer_allocation_targets`"
        # Delete only rows strictly older than the active generation's earliest
        # row so any newer generation that began concurrently cannot be removed.
        sql = f"""
        DELETE FROM {targets}
        WHERE usage_day = @usage_day
          AND project_id = @openai_project_id
          AND generation != @active_generation
          AND created_at < (
            SELECT MIN(created_at)
            FROM {targets}
            WHERE usage_day = @usage_day
              AND project_id = @openai_project_id
              AND generation = @active_generation
          );
        """
        from google.cloud import bigquery

        config = bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("usage_day", "DATE", usage_day.isoformat()),
                bigquery.ScalarQueryParameter(
                    "openai_project_id", "STRING", self._settings.openai_project_id
                ),
                bigquery.ScalarQueryParameter("active_generation", "STRING", active_generation),
            ]
        )
        job = self._bigquery_client_factory().query(
            sql, job_config=config, location=self._settings.bigquery_usage_location
        )
        try:
            job.result()
        except Exception as exc:
            raise _bigquery_query_error("cleanup superseded staging generations", job, exc) from exc


def _allocation_sql_body(*, project: str, dataset: str, openai_project: str) -> str:
    facts = f"`{project}.{dataset}.turn_usage_facts`"
    activity = f"`{project}.{dataset}.session_activity_facts`"
    customers = f"`{project}.{dataset}.daily_customer_usage`"
    sessions = f"`{project}.{dataset}.daily_session_usage`"
    return f"""
    CREATE TEMP TABLE customer_models AS
    SELECT project_id, usage_day, billing_subject_id, ANY_VALUE(owner_uid) AS owner_uid,
      COALESCE(model, 'unknown') AS model,
      SUM(input_uncached_tokens) AS input_uncached_tokens,
      SUM(input_cached_tokens) AS input_cached_tokens,
      SUM(input_cache_write_tokens) AS input_cache_write_tokens,
      SUM(input_uncached_tokens + input_cached_tokens + input_cache_write_tokens) AS input_tokens,
      SUM(output_tokens) AS output_tokens,
      SUM(provisional_input_uncached_nanos) AS provisional_input_uncached_nanos,
      SUM(provisional_input_cached_nanos) AS provisional_input_cached_nanos,
      SUM(provisional_cache_write_nanos) AS provisional_cache_write_nanos,
      SUM(provisional_output_nanos) AS provisional_output_nanos,
      LOGICAL_AND(model_usage_complete) AS model_usage_complete,
      LOGICAL_AND(resource_usage_complete) AS resource_usage_complete,
      LOGICAL_AND(wallet_identity_complete) AS wallet_identity_complete,
      LOGICAL_AND(settlement_ready) AS settlement_ready,
      LOGICAL_AND(provisional_components_complete) AS provisional_components_complete
    FROM {customers}
    WHERE project_id = @openai_project_id AND usage_day = @usage_day
    GROUP BY project_id, usage_day, billing_subject_id, COALESCE(model, 'unknown');

    CREATE TEMP TABLE customer_totals AS
    SELECT billing_subject_id, ANY_VALUE(owner_uid) AS owner_uid,
      SUM(provisional_input_uncached_nanos + provisional_input_cached_nanos
        + provisional_cache_write_nanos + provisional_output_nanos) AS provisional_total_nanos,
      LOGICAL_AND(model_usage_complete) AS model_usage_complete,
      LOGICAL_AND(resource_usage_complete) AS resource_usage_complete,
      LOGICAL_AND(wallet_identity_complete) AS wallet_identity_complete,
      LOGICAL_AND(settlement_ready) AS settlement_ready,
      LOGICAL_AND(provisional_components_complete) AS provisional_components_complete
    FROM customer_models GROUP BY billing_subject_id;

    CREATE TEMP TABLE provisional_components AS
    SELECT billing_subject_id, owner_uid, component_key,
      SUM(provisional_nanos) AS provisional_assessed_cost_nanos
    FROM (
      SELECT billing_subject_id, owner_uid, CONCAT('input_uncached_tokens|', model) AS component_key,
        provisional_input_uncached_nanos AS provisional_nanos FROM customer_models
      UNION ALL
      SELECT billing_subject_id, owner_uid, CONCAT('input_cached_tokens|', model),
        provisional_input_cached_nanos FROM customer_models
      UNION ALL
      SELECT billing_subject_id, owner_uid, CONCAT('cache_write_proxy_tokens|', model),
        provisional_cache_write_nanos FROM customer_models
      UNION ALL
      SELECT billing_subject_id, owner_uid, CONCAT('output_tokens|', model),
        provisional_output_nanos FROM customer_models
    ) GROUP BY billing_subject_id, owner_uid, component_key;

    CREATE TEMP TABLE customer_web AS
    SELECT billing_subject_id, ANY_VALUE(owner_uid) AS owner_uid,
      SUM(web_search_calls) AS web_search_calls,
      LOGICAL_AND(resource_usage_complete) AS resource_usage_complete,
      LOGICAL_AND(wallet_identity_complete) AS wallet_identity_complete
    FROM {customers}
    WHERE project_id = @openai_project_id AND usage_day = @usage_day
    GROUP BY billing_subject_id;

    CREATE TEMP TABLE latest_turn_facts AS
    SELECT * EXCEPT(revision_rank)
    FROM (
      SELECT f.*,
        ROW_NUMBER() OVER (
          PARTITION BY project_id, turn_id
          ORDER BY revision DESC, recorded_at DESC
        ) AS revision_rank
      FROM {facts} AS f
      WHERE usage_day = @usage_day AND project_id = @openai_project_id
    )
    WHERE revision_rank = 1;

    CREATE TEMP TABLE latest_activity_facts AS
    SELECT * EXCEPT(snapshot_rank)
    FROM (
      SELECT a.*,
        ROW_NUMBER() OVER (
          PARTITION BY project_id, usage_day, session_id, activity_basis
          ORDER BY captured_at DESC, snapshot_fingerprint DESC
        ) AS snapshot_rank
      FROM {activity} AS a
      WHERE usage_day = @usage_day AND project_id = @openai_project_id
    )
    WHERE snapshot_rank = 1;

    CREATE TEMP TABLE session_turn_evidence AS
    SELECT
      session_id,
      COUNT(DISTINCT turn_id) AS ledger_turn_count,
      SUM(
        IF(COALESCE(root_turn_duration_complete, FALSE)
          AND root_turn_count = 1
          AND root_turn_duration_ms >= 1000
          AND root_turn_duration_source = 'openai_turn_started_at_completed_at',
          root_turn_count, 0)
      ) AS reported_root_turn_count,
      COUNTIF(NOT (
        COALESCE(root_turn_duration_complete, FALSE)
        AND root_turn_count = 1
        AND root_turn_duration_ms >= 1000
        AND root_turn_duration_source = 'openai_turn_started_at_completed_at'
      )) AS missing_turn_count
    FROM latest_turn_facts
    WHERE session_id IS NOT NULL AND session_id != ''
    GROUP BY session_id;

    CREATE TEMP TABLE session_activity_evidence AS
    WITH basis_rows AS (
      SELECT session_id, 'turn_in_cost_day' AS mapped_basis
      FROM latest_turn_facts
      WHERE session_id IS NOT NULL AND session_id != ''
      UNION DISTINCT
      SELECT session_id,
        CASE activity_basis
          WHEN 'openai_session_created_at' THEN 'session_created_in_cost_day'
          WHEN 'last_message_at' THEN 'thread_last_message_in_cost_day'
          ELSE NULL
        END AS mapped_basis
      FROM latest_activity_facts
      WHERE session_id IS NOT NULL AND session_id != ''
    ), invalid_basis AS (
      SELECT session_id, COUNTIF(mapped_basis IS NULL) AS invalid_activity_basis_count
      FROM basis_rows
      GROUP BY session_id
    ), basis_agg AS (
      SELECT session_id, ARRAY_AGG(mapped_basis ORDER BY mapped_basis) AS activity_basis
      FROM basis_rows
      WHERE mapped_basis IS NOT NULL
      GROUP BY session_id
    ), created_at_rows AS (
      SELECT session_id, session_created_at
      FROM latest_turn_facts
      WHERE session_id IS NOT NULL AND session_id != ''
      UNION ALL
      SELECT session_id, session_created_at
      FROM latest_activity_facts
      WHERE session_id IS NOT NULL AND session_id != ''
    ), created_at_agg AS (
      SELECT session_id,
        ANY_VALUE(session_created_at) AS session_created_at,
        COUNT(DISTINCT session_created_at) AS distinct_created_at_count,
        COUNTIF(session_created_at IS NULL) AS null_created_at_count
      FROM created_at_rows
      GROUP BY session_id
    )
    SELECT
      c.session_id,
      c.session_created_at,
      c.distinct_created_at_count,
      c.null_created_at_count,
      COALESCE(b.activity_basis, ARRAY<STRING>[]) AS activity_basis,
      COALESCE(i.invalid_activity_basis_count, 0) AS invalid_activity_basis_count
    FROM created_at_agg AS c
    LEFT JOIN basis_agg AS b USING (session_id)
    LEFT JOIN invalid_basis AS i USING (session_id);

    CREATE TEMP TABLE container_sessions AS
    SELECT s.project_id, s.usage_day, s.session_id, s.billing_subject_id, s.owner_uid,
      s.environment_type, s.container_size, s.root_turn_duration_ms AS duration_weight_ms,
      s.turn_count, s.duration_attribution_complete, s.session_attribution_complete,
      ae.session_created_at,
      COALESCE(ae.distinct_created_at_count, 0) AS distinct_created_at_count,
      COALESCE(ae.null_created_at_count, 1) AS null_created_at_count,
      COALESCE(ae.activity_basis, ARRAY<STRING>[]) AS activity_basis,
      COALESCE(ae.invalid_activity_basis_count, 0) AS invalid_activity_basis_count,
      COALESCE(te.ledger_turn_count, 0) AS ledger_turn_count,
      COALESCE(te.reported_root_turn_count, 0) AS reported_root_turn_count,
      COALESCE(te.missing_turn_count, 0) AS missing_turn_count
    FROM {sessions} AS s
    LEFT JOIN session_turn_evidence AS te USING (session_id)
    LEFT JOIN session_activity_evidence AS ae USING (session_id)
    WHERE s.project_id = @openai_project_id AND s.usage_day = @usage_day;

    CREATE TEMP TABLE cost_rows AS
    SELECT
      CAST(JSON_VALUE(j, '$.row_index') AS INT64) AS row_index,
      JSON_VALUE(j, '$.line_item') AS line_item,
      JSON_VALUE(j, '$.api_source') AS api_source,
      CAST(JSON_VALUE(j, '$.amount_nanos') AS INT64) AS amount_nanos,
      SAFE_CAST(JSON_VALUE(j, '$.provider_quantity') AS BIGNUMERIC) AS provider_quantity,
      JSON_VALUE(j, '$.provider_quantity_unit') AS provider_quantity_unit,
      JSON_VALUE(j, '$.semantic_quantity_unit') AS semantic_quantity_unit,
      JSON_VALUE(j, '$.semantic_quantity_unit_source') AS semantic_quantity_unit_source
    FROM UNNEST(JSON_QUERY_ARRAY(PARSE_JSON(@provider_rows_json))) AS j;

    CREATE TEMP TABLE matched_models AS
    SELECT row_index, model AS matched_model
    FROM (
      SELECT r.row_index, cm.model,
        ROW_NUMBER() OVER (
          PARTITION BY r.row_index
          ORDER BY LENGTH(cm.model) DESC, LOWER(cm.model), cm.model
        ) AS model_rank
      FROM cost_rows AS r
      JOIN (SELECT DISTINCT model FROM customer_models WHERE model != 'unknown') AS cm
        ON STRPOS(LOWER(COALESCE(r.line_item, '')), LOWER(cm.model)) > 0
    )
    WHERE model_rank = 1;

    CREATE TEMP TABLE mapped_rows AS
    SELECT r.*,
      CASE
        WHEN STRPOS(LOWER(REPLACE(REPLACE(COALESCE(line_item, ''), '_', ' '), '-', ' ')), 'web search') > 0 THEN 'web_search_calls'
        WHEN REGEXP_CONTAINS(LOWER(COALESCE(line_item, '')), r'container|sandbox|code interpreter|command execution') THEN 'hosted_container_sessions'
        WHEN REGEXP_CONTAINS(LOWER(REPLACE(REPLACE(COALESCE(line_item, ''), '_', ' '), '-', ' ')), r'cache write|cache writes|cached write') THEN 'cache_write_proxy_tokens'
        WHEN REGEXP_CONTAINS(LOWER(REPLACE(REPLACE(COALESCE(line_item, ''), '_', ' '), '-', ' ')), r'cached input|input cached|cache read') THEN 'input_cached_tokens'
        WHEN STRPOS(LOWER(COALESCE(line_item, '')), 'output') > 0 THEN 'output_tokens'
        WHEN STRPOS(LOWER(COALESCE(line_item, '')), 'input') > 0 THEN 'input_uncached_tokens'
        ELSE 'unrecognized_provider_cost'
      END AS weight_kind,
      mm.matched_model,
      CASE
        WHEN REGEXP_CONTAINS(LOWER(COALESCE(line_item, '')), r'(^|[^a-z])small([^a-z]|$)') OR REGEXP_CONTAINS(REGEXP_REPLACE(LOWER(COALESCE(line_item, '')), r'\\s+', ''), r'(^|\\D)1(?:gb|gib)(\\D|$)') THEN 'small'
        WHEN REGEXP_CONTAINS(LOWER(COALESCE(line_item, '')), r'(^|[^a-z])medium([^a-z]|$)') OR REGEXP_CONTAINS(REGEXP_REPLACE(LOWER(COALESCE(line_item, '')), r'\\s+', ''), r'(^|\\D)4(?:gb|gib)(\\D|$)') THEN 'medium'
        WHEN REGEXP_CONTAINS(LOWER(COALESCE(line_item, '')), r'(^|[^a-z])large([^a-z]|$)') OR REGEXP_CONTAINS(REGEXP_REPLACE(LOWER(COALESCE(line_item, '')), r'\\s+', ''), r'(^|\\D)16(?:gb|gib)(\\D|$)') THEN 'large'
        ELSE NULL
      END AS container_size,
      IF(semantic_quantity_unit = 'calls' AND semantic_quantity_unit_source = 'middleware_inferred_from_line_item'
        AND LOWER(COALESCE(provider_quantity_unit, '')) IN ('calls', 'tokens')
        AND provider_quantity >= 0 AND provider_quantity = TRUNC(provider_quantity),
        CAST(provider_quantity AS INT64), NULL) AS provider_call_count,
      IF(LOWER(COALESCE(provider_quantity_unit, '')) = 'tokens' AND provider_quantity >= 0
        AND provider_quantity = TRUNC(provider_quantity), CAST(provider_quantity AS INT64),
        IF(LOWER(COALESCE(provider_quantity_unit, '')) = '1000_tokens' AND provider_quantity >= 0
          AND provider_quantity * 1000 = TRUNC(provider_quantity * 1000),
          CAST(provider_quantity * 1000 AS INT64), NULL)) AS provider_token_count
    FROM cost_rows AS r
    LEFT JOIN matched_models AS mm USING (row_index);

    CREATE TEMP TABLE source_metrics AS
    SELECT
      LOGICAL_AND(model_usage_complete) AS model_usage_complete,
      LOGICAL_AND(resource_usage_complete) AS resource_usage_complete,
      (SELECT COUNT(*) FROM container_sessions WHERE environment_type = 'openai_hosted') AS hosted_session_count,
      (SELECT COUNT(*) FROM container_sessions WHERE
        environment_type IS NULL OR environment_type = ''
        OR environment_type NOT IN ('openai_hosted', 'none', 'self_hosted')
        OR (environment_type = 'openai_hosted'
          AND (NOT COALESCE(session_attribution_complete, FALSE)
            OR NOT COALESCE(duration_attribution_complete, FALSE)
            OR billing_subject_id IS NULL OR owner_uid IS NULL
            OR COALESCE(container_size, '') NOT IN ('small','medium','large')
            OR duration_weight_ms IS NULL OR duration_weight_ms <= 0
            OR session_created_at IS NULL
            OR distinct_created_at_count != 1
            OR null_created_at_count > 0
            OR ARRAY_LENGTH(activity_basis) = 0
            OR invalid_activity_basis_count > 0
            OR ledger_turn_count <= 0
            OR ledger_turn_count != turn_count
            OR reported_root_turn_count != ledger_turn_count
            OR missing_turn_count != 0))) = 0
        AS hosted_sessions_complete
    FROM {customers}
    WHERE project_id = @openai_project_id AND usage_day = @usage_day;

    CREATE TEMP TABLE web_source_metrics AS
    SELECT
      SUM(IF(weight_kind = 'web_search_calls' AND api_source = 'agents_api', provider_call_count, 0)) AS provider_call_total,
      COUNTIF(weight_kind = 'web_search_calls' AND api_source = 'agents_api' AND provider_call_count IS NULL) AS invalid_agent_row_count
    FROM mapped_rows;

    CREATE TEMP TABLE row_weights AS
    WITH customer_model_totals AS (
      SELECT model,
        COALESCE(SUM(input_uncached_tokens), 0) AS customer_uncached_total,
        COALESCE(SUM(input_cached_tokens), 0) AS customer_cached_total,
        COALESCE(SUM(output_tokens), 0) AS customer_output_total,
        COALESCE(SUM(input_cache_write_tokens), 0) AS customer_cache_write_total,
        COALESCE(SUM(input_tokens), 0) AS customer_input_total
      FROM customer_models
      GROUP BY model
    ), provider_model_totals AS (
      SELECT matched_model AS model,
        COALESCE(SUM(IF(weight_kind = 'input_uncached_tokens', provider_token_count, 0)), 0) AS provider_uncached_model_total,
        COUNTIF(weight_kind = 'input_uncached_tokens') AS provider_uncached_row_count,
        COUNTIF(weight_kind = 'input_uncached_tokens' AND provider_token_count IS NOT NULL) AS provider_uncached_valid_count,
        COALESCE(SUM(IF(weight_kind = 'cache_write_proxy_tokens', provider_token_count, 0)), 0) AS provider_cache_write_model_total,
        COUNTIF(weight_kind = 'cache_write_proxy_tokens') AS provider_cache_write_row_count,
        COUNTIF(weight_kind = 'cache_write_proxy_tokens' AND provider_token_count IS NOT NULL) AS provider_cache_write_valid_count
      FROM mapped_rows
      WHERE api_source = 'agents_api' AND matched_model IS NOT NULL
      GROUP BY matched_model
    ), container_size_totals AS (
      SELECT container_size,
        SUM(duration_weight_ms) AS container_duration_weight_total
      FROM container_sessions
      WHERE environment_type = 'openai_hosted'
      GROUP BY container_size
    ), customer_web_totals AS (
      SELECT SUM(web_search_calls) AS customer_web_total
      FROM customer_web
    ), computed AS (
      SELECT r.*,
        CASE
          WHEN r.weight_kind = 'input_uncached_tokens' THEN cmt.customer_uncached_total
          WHEN r.weight_kind = 'input_cached_tokens' THEN cmt.customer_cached_total
          WHEN r.weight_kind = 'output_tokens' THEN cmt.customer_output_total
          WHEN r.weight_kind = 'cache_write_proxy_tokens' THEN cmt.customer_input_total
          WHEN r.weight_kind = 'web_search_calls' THEN cwt.customer_web_total
          WHEN r.weight_kind = 'hosted_container_sessions' THEN cst.container_duration_weight_total
          ELSE 0
        END AS expected_weight_total,
        COALESCE(cmt.customer_uncached_total, 0) AS customer_uncached_total,
        COALESCE(cmt.customer_cached_total, 0) AS customer_cached_total,
        COALESCE(cmt.customer_output_total, 0) AS customer_output_total,
        COALESCE(cmt.customer_cache_write_total, 0) AS customer_cache_write_total,
        COALESCE(pmt.provider_uncached_model_total, 0) AS provider_uncached_model_total,
        COALESCE(pmt.provider_uncached_row_count, 0) AS provider_uncached_row_count,
        COALESCE(pmt.provider_uncached_valid_count, 0) AS provider_uncached_valid_count,
        COALESCE(pmt.provider_cache_write_model_total, 0) AS provider_cache_write_model_total,
        COALESCE(pmt.provider_cache_write_row_count, 0) AS provider_cache_write_row_count,
        COALESCE(pmt.provider_cache_write_valid_count, 0) AS provider_cache_write_valid_count,
        sm.model_usage_complete AS src_model_usage_complete,
        sm.resource_usage_complete AS src_resource_usage_complete,
        sm.hosted_sessions_complete AS src_hosted_sessions_complete,
        wsm.invalid_agent_row_count AS web_invalid_agent_row_count,
        wsm.provider_call_total AS web_provider_call_total,
        COALESCE(cwt.customer_web_total, 0) AS customer_web_total
      FROM mapped_rows AS r
      LEFT JOIN customer_model_totals AS cmt ON cmt.model = r.matched_model
      LEFT JOIN provider_model_totals AS pmt ON pmt.model = r.matched_model
      LEFT JOIN container_size_totals AS cst ON cst.container_size = r.container_size
      CROSS JOIN customer_web_totals AS cwt
      CROSS JOIN source_metrics AS sm
      CROSS JOIN web_source_metrics AS wsm
    )
    SELECT r.*,
      CASE
        WHEN r.api_source != 'agents_api' THEN 'non_agents_api_cost_source'
        WHEN r.weight_kind = 'unrecognized_provider_cost' THEN 'unrecognized_provider_cost_line_item'
        WHEN r.weight_kind IN ('input_uncached_tokens','input_cached_tokens','output_tokens','cache_write_proxy_tokens') AND r.matched_model IS NULL THEN 'provider_model_unmatched'
        WHEN r.weight_kind = 'cache_write_proxy_tokens'
          AND NOT COALESCE(r.src_model_usage_complete, FALSE) THEN 'model_usage_attribution_incomplete'
        WHEN r.weight_kind IN ('input_uncached_tokens','input_cached_tokens','output_tokens','cache_write_proxy_tokens') AND r.provider_token_count IS NULL THEN 'provider_token_quantity_invalid'
        WHEN r.weight_kind = 'cache_write_proxy_tokens'
          AND NOT (
            (
              r.customer_cache_write_total > 0
              AND r.provider_cache_write_valid_count = r.provider_cache_write_row_count
              AND r.provider_cache_write_model_total = r.customer_cache_write_total
            )
            OR (
              r.customer_cache_write_total = 0
              AND r.provider_uncached_valid_count = r.provider_uncached_row_count
              AND r.provider_cache_write_valid_count = r.provider_cache_write_row_count
              AND (r.provider_uncached_model_total + r.provider_cache_write_model_total) = r.customer_uncached_total
            )
          ) THEN 'provider_token_quantity_mismatch'
        WHEN r.weight_kind = 'input_uncached_tokens'
          AND NOT (
            (
              (r.customer_cache_write_total > 0 OR r.provider_cache_write_row_count = 0)
              AND r.provider_token_count = r.customer_uncached_total
            )
            OR (
              r.customer_cache_write_total = 0
              AND r.provider_cache_write_row_count > 0
              AND r.provider_uncached_valid_count = r.provider_uncached_row_count
              AND r.provider_cache_write_valid_count = r.provider_cache_write_row_count
              AND (r.provider_uncached_model_total + r.provider_cache_write_model_total) = r.customer_uncached_total
            )
          ) THEN 'provider_token_quantity_mismatch'
        WHEN r.weight_kind = 'input_cached_tokens' AND r.provider_token_count != r.customer_cached_total THEN 'provider_token_quantity_mismatch'
        WHEN r.weight_kind = 'output_tokens' AND r.provider_token_count != r.customer_output_total THEN 'provider_token_quantity_mismatch'
        WHEN r.weight_kind = 'web_search_calls' AND NOT COALESCE(r.src_resource_usage_complete, FALSE) THEN 'web_search_usage_attribution_incomplete'
        WHEN r.weight_kind = 'web_search_calls' AND r.web_invalid_agent_row_count > 0 THEN 'web_search_provider_quantity_invalid'
        WHEN r.weight_kind = 'web_search_calls' AND r.web_provider_call_total != r.customer_web_total THEN 'web_search_quantity_mismatch'
        WHEN r.weight_kind = 'hosted_container_sessions' AND @container_source_complete IS NOT TRUE THEN 'container_source_attribution_incomplete'
        WHEN r.weight_kind = 'hosted_container_sessions' AND r.container_size IS NULL THEN 'container_size_unrecognized'
        WHEN r.weight_kind = 'hosted_container_sessions' AND r.src_hosted_sessions_complete IS NOT TRUE THEN 'container_duration_weight_evidence_incomplete'
        WHEN r.weight_kind = 'hosted_container_sessions' AND COALESCE(r.expected_weight_total, 0) <= 0 THEN 'hosted_container_sessions_missing_customer_weight'
        WHEN r.weight_kind != 'unrecognized_provider_cost' AND COALESCE(r.expected_weight_total, 0) <= 0 THEN CONCAT(r.weight_kind, '_missing_customer_weight')
        ELSE NULL
      END AS allocation_reason,
      CASE
        WHEN r.weight_kind IN ('input_uncached_tokens','input_cached_tokens','output_tokens','cache_write_proxy_tokens') THEN CONCAT(r.weight_kind, '|', COALESCE(r.matched_model, '*'))
        WHEN r.weight_kind = 'web_search_calls' THEN 'web_search_calls'
        WHEN r.weight_kind = 'hosted_container_sessions' THEN CONCAT('hosted_container_sessions|', COALESCE(r.container_size, 'unknown'))
        ELSE NULL
      END AS component_key
    FROM computed AS r;

    CREATE TEMP TABLE allocation_units AS
    SELECT r.row_index, r.component_key, r.weight_kind, r.line_item, r.api_source,
      r.amount_nanos, r.provider_quantity, r.provider_quantity_unit,
      r.semantic_quantity_unit, r.semantic_quantity_unit_source, r.container_size,
      r.matched_model, r.expected_weight_total,
      cm.billing_subject_id, cm.owner_uid, CAST(cm.billing_subject_id AS STRING) AS allocation_unit_id,
      CASE
        WHEN r.weight_kind = 'input_uncached_tokens' THEN cm.input_uncached_tokens
        WHEN r.weight_kind = 'input_cached_tokens' THEN cm.input_cached_tokens
        WHEN r.weight_kind = 'output_tokens' THEN cm.output_tokens
        WHEN r.weight_kind = 'cache_write_proxy_tokens' THEN cm.input_tokens
      END AS weight,
      CAST(NULL AS STRING) AS session_id, CAST(NULL AS INT64) AS duration_weight_ms,
      CAST(NULL AS TIMESTAMP) AS session_created_at, ARRAY<STRING>[] AS activity_basis,
      CAST(NULL AS INT64) AS ledger_turn_count, CAST(NULL AS INT64) AS reported_root_turn_count,
      CAST(NULL AS INT64) AS missing_turn_count
    FROM row_weights AS r JOIN customer_models AS cm ON cm.model = r.matched_model
    WHERE r.allocation_reason IS NULL
      AND r.weight_kind IN ('input_uncached_tokens','input_cached_tokens','output_tokens','cache_write_proxy_tokens')
      AND cm.owner_uid IS NOT NULL AND cm.owner_uid != ''
    UNION ALL
    SELECT r.row_index, r.component_key, r.weight_kind, r.line_item, r.api_source,
      r.amount_nanos, r.provider_quantity, r.provider_quantity_unit,
      r.semantic_quantity_unit, r.semantic_quantity_unit_source, r.container_size,
      r.matched_model, r.expected_weight_total,
      cw.billing_subject_id, cw.owner_uid, CAST(cw.billing_subject_id AS STRING),
      cw.web_search_calls, CAST(NULL AS STRING), CAST(NULL AS INT64),
      CAST(NULL AS TIMESTAMP), ARRAY<STRING>[],
      CAST(NULL AS INT64), CAST(NULL AS INT64), CAST(NULL AS INT64)
    FROM row_weights AS r JOIN customer_web AS cw ON TRUE
    WHERE r.allocation_reason IS NULL AND r.weight_kind = 'web_search_calls'
      AND cw.web_search_calls > 0 AND cw.owner_uid IS NOT NULL AND cw.owner_uid != ''
    UNION ALL
    SELECT r.row_index, r.component_key, r.weight_kind, r.line_item, r.api_source,
      r.amount_nanos, r.provider_quantity, r.provider_quantity_unit,
      r.semantic_quantity_unit, r.semantic_quantity_unit_source, r.container_size,
      r.matched_model, r.expected_weight_total,
      s.billing_subject_id, s.owner_uid, s.session_id,
      s.duration_weight_ms, s.session_id, s.duration_weight_ms,
      s.session_created_at, s.activity_basis,
      s.ledger_turn_count, s.reported_root_turn_count, s.missing_turn_count
    FROM row_weights AS r JOIN container_sessions AS s ON s.environment_type = 'openai_hosted'
      AND s.container_size = r.container_size
    WHERE r.allocation_reason IS NULL AND r.weight_kind = 'hosted_container_sessions'
      AND s.duration_weight_ms > 0 AND s.billing_subject_id IS NOT NULL
      AND s.owner_uid IS NOT NULL AND s.owner_uid != '';

    CREATE TEMP TABLE allocated_units AS
    WITH denominator AS (
      SELECT *, SUM(weight) OVER (PARTITION BY row_index) AS weight_total
      FROM allocation_units WHERE weight > 0
    ), floors AS (
      SELECT *,
        CAST(DIV(CAST(amount_nanos AS BIGNUMERIC) * weight, weight_total) AS INT64) AS base_nanos,
        MOD(CAST(amount_nanos AS BIGNUMERIC) * weight, weight_total) AS remainder_numerator
      FROM denominator
    ), ranked AS (
      SELECT *,
        ROW_NUMBER() OVER (PARTITION BY row_index ORDER BY remainder_numerator DESC, allocation_unit_id ASC) AS remainder_rank,
        amount_nanos - SUM(base_nanos) OVER (PARTITION BY row_index) AS leftover_nanos
      FROM floors
    )
    SELECT *, base_nanos + IF(remainder_rank <= leftover_nanos, 1, 0) AS allocated_cost_nanos
    FROM ranked;

    CREATE TEMP TABLE customer_row_allocations AS
    SELECT row_index, component_key, weight_kind, line_item, api_source,
      amount_nanos, provider_quantity, provider_quantity_unit,
      semantic_quantity_unit, semantic_quantity_unit_source, container_size,
      matched_model, billing_subject_id, owner_uid, SUM(weight) AS customer_weight,
      MAX(weight_total) AS customer_weight_total, SUM(allocated_cost_nanos) AS allocated_cost_nanos,
      TO_JSON_STRING(ARRAY_AGG(IF(session_id IS NOT NULL,
        STRUCT(session_id, billing_subject_id, owner_uid, container_size,
          'openai_hosted' AS environment_type,
          FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%E6SZ', session_created_at, 'UTC') AS session_created_at,
          @usage_day AS active_day,
          activity_basis AS activity_basis,
          duration_weight_ms AS duration_weight_ms,
          weight_total AS duration_weight_total_ms,
          TRUE AS duration_weight_complete,
          'openai_turn_started_at_completed_at' AS duration_weight_source,
          1000 AS duration_weight_resolution_ms,
          ledger_turn_count AS ledger_turn_count,
          reported_root_turn_count AS reported_root_turn_count,
          missing_turn_count AS missing_turn_count,
          row_index AS provider_row_index,
          line_item AS provider_line_item,
          amount_nanos AS provider_amount_nanos,
          provider_quantity AS provider_quantity,
          provider_quantity_unit AS provider_quantity_unit,
          allocated_cost_nanos AS session_allocated_cost_nanos), NULL)
        IGNORE NULLS ORDER BY session_id)) AS session_duration_weight_evidence_json
    FROM allocated_units
    GROUP BY row_index, component_key, weight_kind, line_item, api_source,
      amount_nanos, provider_quantity, provider_quantity_unit,
      semantic_quantity_unit, semantic_quantity_unit_source, container_size,
      matched_model, billing_subject_id, owner_uid;

    CREATE TEMP TABLE evidence_by_customer_component AS
    SELECT billing_subject_id, owner_uid, component_key,
      SUM(allocated_cost_nanos) AS provider_actual_cost_nanos,
      TO_JSON_STRING(ARRAY_AGG(PARSE_JSON(TO_JSON_STRING(STRUCT(
        row_index AS provider_row_index, line_item, weight_kind, component_key,
        CASE weight_kind
          WHEN 'input_uncached_tokens' THEN 'matching_model_input_uncached_token_count'
          WHEN 'input_cached_tokens' THEN 'matching_model_cached_input_token_count'
          WHEN 'output_tokens' THEN 'matching_model_output_token_count'
          WHEN 'cache_write_proxy_tokens' THEN 'matching_model_input_token_share_proxy'
          WHEN 'web_search_calls' THEN 'completed_web_search_calls'
          WHEN 'hosted_container_sessions' THEN 'provider_root_agent_turn_elapsed_ms_by_session'
        END AS allocation_basis,
        container_size, customer_weight, customer_weight_total,
        amount_nanos AS provider_amount_nanos, allocated_cost_nanos,
        provider_quantity, provider_quantity_unit, provider_quantity_unit AS quantity_unit,
        semantic_quantity_unit, semantic_quantity_unit_source,
        IF(weight_kind = 'hosted_container_sessions', session_duration_weight_evidence_json, NULL)
          AS session_duration_weight_evidence_json,
        IF(weight_kind = 'hosted_container_sessions', customer_weight_total, NULL) AS duration_weight_total_ms,
        IF(weight_kind = 'hosted_container_sessions', 'milliseconds', NULL) AS weight_unit,
        IF(weight_kind = 'hosted_container_sessions', 'openai_turn_started_at_completed_at', NULL) AS weight_source,
        IF(weight_kind = 'hosted_container_sessions', 1000, NULL) AS weight_resolution_ms
      ))) ORDER BY row_index)) AS allocation_evidence_json
    FROM customer_row_allocations
    GROUP BY billing_subject_id, owner_uid, component_key;

    CREATE TEMP TABLE local_components AS
    SELECT billing_subject_id, owner_uid, CONCAT(weight_kind, '|', model) AS component_key
    FROM customer_models
    CROSS JOIN UNNEST([
      STRUCT('input_uncached_tokens' AS weight_kind, input_uncached_tokens AS quantity, provisional_input_uncached_nanos AS provisional),
      STRUCT('input_cached_tokens' AS weight_kind, input_cached_tokens AS quantity, provisional_input_cached_nanos AS provisional),
      STRUCT('cache_write_proxy_tokens' AS weight_kind, input_cache_write_tokens AS quantity, provisional_cache_write_nanos AS provisional),
      STRUCT('output_tokens' AS weight_kind, output_tokens AS quantity, provisional_output_nanos AS provisional)
    ])
    WHERE quantity > 0 OR provisional > 0
    UNION DISTINCT
    SELECT billing_subject_id, owner_uid, 'web_search_calls' FROM customer_web WHERE web_search_calls > 0
    UNION DISTINCT
    SELECT billing_subject_id, owner_uid, CONCAT('hosted_container_sessions|', container_size)
    FROM container_sessions WHERE environment_type = 'openai_hosted';

    CREATE TEMP TABLE component_base_status AS
    WITH provider_components AS (
      SELECT component_key, LOGICAL_AND(allocation_reason IS NULL) AS provider_rows_valid,
        ARRAY_AGG(DISTINCT allocation_reason IGNORE NULLS) AS issues,
        SUM(IF(allocation_reason IS NULL, amount_nanos, 0)) AS provider_cost_nanos
      FROM row_weights WHERE component_key IS NOT NULL GROUP BY component_key
    ), all_components AS (
      SELECT component_key FROM provider_components
      UNION DISTINCT SELECT component_key FROM local_components
    )
    SELECT c.component_key,
      COALESCE(p.provider_rows_valid, FALSE)
        AND (l.component_key IS NOT NULL OR STARTS_WITH(c.component_key, 'cache_write_proxy_tokens|')) AS verified,
      ARRAY_CONCAT(COALESCE(p.issues, ARRAY<STRING>[]),
        IF(p.component_key IS NULL AND l.component_key IS NOT NULL,
          ['provider_cost_row_missing_for_local_activity'], ARRAY<STRING>[])) AS issues,
      COALESCE(p.provider_cost_nanos, 0) AS provider_cost_nanos
    FROM all_components AS c
    LEFT JOIN provider_components AS p USING (component_key)
    LEFT JOIN (SELECT DISTINCT component_key FROM local_components) AS l USING (component_key);

    CREATE TEMP TABLE customer_component_candidates AS
    SELECT billing_subject_id, owner_uid, component_key,
      SUM(provider_actual_cost_nanos) AS provider_actual_cost_nanos,
      SUM(provisional_assessed_cost_nanos) AS provisional_assessed_cost_nanos,
      TO_JSON_STRING(ARRAY_CONCAT_AGG(IF(allocation_evidence_json IS NULL,
        ARRAY<JSON>[], JSON_QUERY_ARRAY(PARSE_JSON(allocation_evidence_json))))) AS allocation_evidence_json
    FROM (
      SELECT billing_subject_id, owner_uid, component_key,
        provider_actual_cost_nanos, 0 AS provisional_assessed_cost_nanos, allocation_evidence_json
      FROM evidence_by_customer_component
      UNION ALL
      SELECT billing_subject_id, owner_uid, component_key,
        0, provisional_assessed_cost_nanos, NULL
      FROM provisional_components
      UNION ALL
      SELECT billing_subject_id, owner_uid, component_key, 0, 0, NULL
      FROM local_components
    )
    GROUP BY billing_subject_id, owner_uid, component_key;

    CREATE TEMP TABLE candidate_readiness AS
    SELECT c.*,
      COALESCE(t.wallet_identity_complete, FALSE) AS wallet_identity_complete,
      COALESCE(t.settlement_ready, FALSE) AS settlement_ready,
      COALESCE(t.provisional_components_complete, FALSE) AS provisional_components_complete,
      COALESCE(t.model_usage_complete, FALSE) AS customer_model_usage_complete,
      CASE
        WHEN STARTS_WITH(component_key, 'input_uncached_tokens|')
          OR STARTS_WITH(component_key, 'input_cached_tokens|')
          OR STARTS_WITH(component_key, 'cache_write_proxy_tokens|')
          OR STARTS_WITH(component_key, 'output_tokens|')
          THEN COALESCE(t.wallet_identity_complete, FALSE) AND COALESCE(t.settlement_ready, FALSE)
            AND COALESCE(t.provisional_components_complete, FALSE)
            AND COALESCE(t.model_usage_complete, FALSE)
        ELSE COALESCE(t.wallet_identity_complete, FALSE)
      END AS customer_eligible
    FROM customer_component_candidates AS c
    LEFT JOIN customer_totals AS t USING (billing_subject_id);

    CREATE TEMP TABLE candidate_component_summary AS
    SELECT component_key,
      SUM(provisional_assessed_cost_nanos) AS provisional_cost_nanos,
      COUNTIF(customer_eligible) AS eligible_customer_count,
      COUNTIF(NOT customer_eligible) AS held_customer_count
    FROM candidate_readiness GROUP BY component_key;

    CREATE TEMP TABLE final_component_status AS
    SELECT b.component_key,
      IF(b.verified AND COALESCE(r.held_customer_count, 0) = 0, 'verified',
        IF(b.verified, 'partially_unresolved', 'unresolved')) AS status,
      b.issues,
      b.provider_cost_nanos,
      COALESCE(r.provisional_cost_nanos, 0) AS provisional_cost_nanos,
      COALESCE(r.eligible_customer_count, 0) AS eligible_customer_count,
      COALESCE(r.held_customer_count, 0) AS held_customer_count
    FROM component_base_status AS b
    LEFT JOIN candidate_component_summary AS r USING (component_key);

    CREATE TEMP TABLE eligible_customer_targets AS
    SELECT r.billing_subject_id, r.owner_uid, r.component_key,
      r.provider_actual_cost_nanos, r.provisional_assessed_cost_nanos,
      COALESCE(r.allocation_evidence_json, '[]') AS allocation_evidence_json
    FROM candidate_readiness AS r
    JOIN final_component_status AS s USING (component_key)
    WHERE r.customer_eligible AND s.status IN ('verified', 'partially_unresolved')
      AND (r.provider_actual_cost_nanos > 0 OR r.provisional_assessed_cost_nanos > 0);

    CREATE TEMP TABLE component_allocated_totals AS
    SELECT component_key, SUM(provider_actual_cost_nanos) AS allocated_cost_nanos,
      SUM(provisional_assessed_cost_nanos) AS allocated_provisional_nanos
    FROM eligible_customer_targets GROUP BY component_key;

    CREATE TEMP TABLE customer_output AS
    SELECT billing_subject_id, owner_uid,
      TO_JSON_STRING(ARRAY_AGG(STRUCT(component_key, provider_actual_cost_nanos,
        provisional_assessed_cost_nanos, allocation_evidence_json) ORDER BY component_key)) AS component_targets_json
    FROM eligible_customer_targets GROUP BY billing_subject_id, owner_uid;

    CREATE TEMP TABLE row_allocation_totals AS
    SELECT row_index,
      COUNT(DISTINCT billing_subject_id) AS customer_count,
      COALESCE(SUM(allocated_cost_nanos), 0) AS allocated_cost_nanos
    FROM customer_row_allocations
    GROUP BY row_index;

    CREATE TEMP TABLE line_item_summary AS
    SELECT r.row_index, r.line_item, r.api_source, r.matched_model, r.weight_kind,
      r.component_key, IF(r.allocation_reason IS NULL, 'allocated', 'unallocated') AS allocation_status,
      r.allocation_reason, r.container_size, r.expected_weight_total AS customer_weight_total,
      COALESCE(rat.customer_count, 0) AS customer_count,
      COALESCE(rat.allocated_cost_nanos, 0) AS allocated_cost_nanos,
      r.amount_nanos AS provider_amount_nanos, r.provider_quantity, r.provider_call_count,
      r.provider_quantity_unit, r.provider_quantity_unit AS quantity_unit,
      r.semantic_quantity_unit, r.semantic_quantity_unit_source,
      IF(r.weight_kind = 'hosted_container_sessions', 'duration_weighted_provider_root_agent_turn_time_proxy', NULL) AS allocation_policy,
      IF(r.weight_kind = 'hosted_container_sessions', 'milliseconds', NULL) AS weight_unit,
      IF(r.weight_kind = 'hosted_container_sessions', 'openai_turn_started_at_completed_at', NULL) AS weight_source,
      IF(r.weight_kind = 'hosted_container_sessions', 1000, NULL) AS weight_resolution_ms,
      FALSE AS weight_is_container_runtime,
      @usage_day AS active_day
    FROM row_weights AS r
    LEFT JOIN row_allocation_totals AS rat USING (row_index);

    CREATE TEMP TABLE summary AS
    SELECT TO_JSON_STRING(STRUCT(
      IF((SELECT COUNTIF(status != 'verified') FROM final_component_status) > 0
        OR (SELECT COALESCE(SUM(amount_nanos), 0) FROM row_weights WHERE allocation_reason IS NOT NULL) > 0,
        'partial_review', 'ready') AS status,
      (SELECT COALESCE(SUM(amount_nanos), 0) FROM row_weights WHERE allocation_reason IS NOT NULL) AS unallocated_cost_nanos,
      (SELECT COALESCE(SUM(estimated_cost_usd_nanos), 0) FROM {customers}
        WHERE project_id = @openai_project_id AND usage_day = @usage_day) AS local_estimate_nanos,
      (SELECT TO_JSON_STRING(ARRAY_AGG(STRUCT(s.component_key, s.status, s.issues,
         s.provider_cost_nanos, s.provisional_cost_nanos,
         COALESCE(a.allocated_cost_nanos, 0) AS allocated_cost_nanos,
         GREATEST(s.provider_cost_nanos - COALESCE(a.allocated_cost_nanos, 0), 0) AS held_provider_cost_nanos,
         COALESCE(a.allocated_provisional_nanos, 0) AS allocated_provisional_nanos,
         GREATEST(s.provisional_cost_nanos - COALESCE(a.allocated_provisional_nanos, 0), 0) AS held_provisional_cost_nanos,
         s.eligible_customer_count, s.held_customer_count)
        ORDER BY s.component_key))
        FROM final_component_status AS s
        LEFT JOIN component_allocated_totals AS a USING (component_key)) AS component_statuses_json,
      (SELECT TO_JSON_STRING(ARRAY_AGG(STRUCT(l.row_index, l.line_item, l.api_source, l.matched_model,
        l.weight_kind, l.component_key, l.allocation_status, l.allocation_reason, l.container_size,
        l.customer_weight_total, l.customer_count, l.provider_amount_nanos, l.provider_quantity,
        l.provider_call_count,
        l.quantity_unit, l.provider_quantity_unit, l.semantic_quantity_unit,
        l.semantic_quantity_unit_source, l.allocation_policy, l.weight_unit, l.weight_source,
        l.weight_resolution_ms, l.weight_is_container_runtime, l.active_day,
        l.allocated_cost_nanos)
        ORDER BY l.row_index))
        FROM line_item_summary AS l) AS line_item_evidence_json,
       (SELECT COUNT(DISTINCT billing_subject_id) FROM eligible_customer_targets) AS allocated_customer_count,
       (SELECT COALESCE(SUM(provider_actual_cost_nanos), 0) FROM eligible_customer_targets) AS allocated_cost_nanos,
      (SELECT COALESCE(SUM(web_search_calls), 0) FROM customer_web) AS local_web_search_calls,
      (SELECT COALESCE(SUM(web_search_calls), 0) FROM customer_web) =
        (SELECT COALESCE(provider_call_total, 0) FROM web_source_metrics)
        AND (SELECT invalid_agent_row_count FROM web_source_metrics) = 0 AS web_search_counts_match,
      (SELECT COUNT(*) FROM container_sessions WHERE environment_type = 'openai_hosted') AS hosted_session_count,
      (SELECT COUNTIF(environment_type = 'openai_hosted' AND duration_attribution_complete)
        FROM container_sessions) AS hosted_duration_complete_count,
      (SELECT COALESCE(SUM(duration_weight_ms), 0) FROM container_sessions
        WHERE environment_type = 'openai_hosted') AS hosted_duration_weight_total_ms,
      @container_source_complete AS container_source_complete,
      @missing_session_id_turn_count AS missing_session_id_turn_count,
      (SELECT COALESCE(LOGICAL_AND(model_usage_complete), FALSE) FROM customer_models) AS model_usage_complete,
      (SELECT COALESCE(LOGICAL_AND(resource_usage_complete), FALSE) FROM customer_models) AS resource_usage_complete
     )) AS summary_json;

    """


def _allocation_sql(*, project: str, dataset: str, openai_project: str) -> str:
    body = _allocation_sql_body(project=project, dataset=dataset, openai_project=openai_project)
    return (
        body
        + """
    SELECT * FROM (
      SELECT o.billing_subject_id, o.owner_uid, o.component_targets_json,
        IF(ROW_NUMBER() OVER (ORDER BY o.billing_subject_id) = 1, s.summary_json, NULL) AS summary_json
      FROM customer_output AS o CROSS JOIN summary AS s
      UNION ALL
      SELECT CAST(NULL AS STRING), CAST(NULL AS STRING), '[]', summary_json
      FROM summary WHERE NOT EXISTS (SELECT 1 FROM customer_output)
    ) ORDER BY summary_json IS NULL, billing_subject_id;
    """
    )


def _allocation_staging_sql(*, project: str, dataset: str, openai_project: str) -> str:
    targets = f"`{project}.{dataset}.daily_customer_allocation_targets`"
    body = _allocation_sql_body(project=project, dataset=dataset, openai_project=openai_project)
    return (
        body
        + f"""
    DELETE FROM {targets}
    WHERE usage_day = @usage_day
      AND project_id = @openai_project_id
      AND generation = @generation;

    INSERT INTO {targets} (
      project_id, usage_day, generation, shard_id,
      billing_subject_id, owner_uid, component_targets_json, created_at
    )
    SELECT @openai_project_id, @usage_day, @generation,
      MOD(ABS(FARM_FINGERPRINT(billing_subject_id)), @shard_count),
      billing_subject_id, owner_uid, component_targets_json, CURRENT_TIMESTAMP()
    FROM customer_output;

    SELECT summary_json FROM summary;
    """
    )


def usage_fact_from_ledger(
    ledger: dict[str, Any], *, project_id: str, revision: int, recorded_at: datetime
) -> dict[str, Any]:
    usage = ledger.get("usage") if isinstance(ledger.get("usage"), dict) else {}
    token_data = ledger.get("billable_tokens")
    if not isinstance(token_data, dict):
        token_data = usage.get("billable_tokens") if isinstance(usage.get("billable_tokens"), dict) else {}
    resource = usage.get("provider_resource_usage")
    resource = resource if isinstance(resource, dict) else {}
    created_at = _as_datetime(ledger.get("created_at"))
    if created_at is None:
        raise RetryableWorkerError("Cannot export a turn usage fact without a valid created_at.")
    usage_complete = is_turn_model_usage_attribution_complete(ledger)
    return {
        "project_id": project_id,
        "usage_day": created_at.date().isoformat(),
        "turn_id": str(ledger.get("turn_id") or ""),
        "revision": int(revision),
        "recorded_at": recorded_at.astimezone(timezone.utc).isoformat(),
        "billing_subject_id": str(ledger.get("billing_subject_id") or "__unattributed__"),
        "owner_uid": str(ledger.get("uid") or ""),
        "session_id": str(ledger.get("session_id") or ""),
        "model": str(ledger.get("pricing_model") or usage.get("pricing_model") or "unknown"),
        "pricing_version": str(ledger.get("pricing_version") or usage.get("pricing_version") or ""),
        "estimated_cost_usd_nanos": ledger.get("estimated_cost_usd_nanos"),
        "input_uncached_tokens": token_data.get("input_uncached"),
        "input_cached_tokens": token_data.get("input_cached"),
        "input_cache_write_tokens": token_data.get("input_cache_write"),
        "output_tokens": token_data.get("output_including_reasoning"),
        "token_usage_complete": usage_complete,
        "estimated_cost_complete": usage.get("estimated_cost_complete") is True,
        "web_search_calls": _nonnegative_int(resource.get("web_search_calls")),
        "resource_usage_attribution_complete": resource.get("attribution_complete") is True,
        "root_turn_duration_ms": _nonnegative_int(resource.get("openai_root_agent_turn_duration_ms")),
        "root_turn_count": _nonnegative_int(resource.get("openai_root_agent_turn_count")),
        "root_turn_duration_complete": resource.get("openai_root_agent_turn_duration_complete") is True,
        "root_turn_duration_source": str(resource.get("openai_root_agent_turn_duration_source") or ""),
        "environment_type": str(ledger.get("openai_environment_type") or ""),
        "container_size": str(ledger.get("openai_container_size") or ""),
        "session_created_at": _as_datetime(ledger.get("openai_session_created_at")).isoformat()
        if _as_datetime(ledger.get("openai_session_created_at"))
        else None,
    }


def enqueue_reservation_outbox_write(
    writer: Any | None,
    client: Any,
    *,
    reservation_id: str,
    reservation: dict[str, Any],
) -> None:
    """Write a sharded billing_reservation outbox row directly or inside a batch/transaction."""
    settings = get_settings()
    if not bigquery_mode_enabled(settings.openai_cost_aggregation_mode):
        return
    built = build_reservation_outbox_doc(
        reservation_id=reservation_id,
        reservation=reservation,
        project_id=settings.openai_project_id,
        shard_count=settings.billing_reconciliation_shard_count,
    )
    if built is None:
        return
    doc_id, payload = built
    outbox_ref = client.collection(settings.bigquery_usage_outbox_collection).document(
        doc_id
    )
    if writer is None:
        outbox_ref.set(payload)
    else:
        writer.set(outbox_ref, payload)


def enqueue_session_activity_outbox_writes(
    writer: Any | None,
    client: Any,
    *,
    thread: dict[str, Any],
    bases: tuple[str, ...] = ("openai_session_created_at", "last_message_at"),
) -> None:
    """Write sharded session_activity outbox rows directly or inside a batch/transaction."""
    settings = get_settings()
    if not bigquery_mode_enabled(settings.openai_cost_aggregation_mode):
        return
    for basis in bases:
        built = build_session_activity_outbox_doc(
            thread=thread,
            project_id=settings.openai_project_id,
            activity_basis=basis,
            shard_count=settings.billing_reconciliation_shard_count,
        )
        if built is None:
            continue
        doc_id, payload = built
        outbox_ref = client.collection(settings.bigquery_usage_outbox_collection).document(
            doc_id
        )
        if writer is None:
            outbox_ref.set(payload)
        else:
            writer.set(outbox_ref, payload)


def _as_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return None


def _parse_utc_datetime(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return _as_datetime(value)
    if not isinstance(value, str):
        return None
    cleaned = value.strip()
    if not cleaned or ":" not in cleaned:
        return None
    if cleaned.endswith(("Z", "z")):
        cleaned = cleaned[:-1] + "+00:00"
    elif cleaned.endswith(" UTC"):
        cleaned = cleaned[:-4] + "+00:00"
    try:
        parsed = datetime.fromisoformat(cleaned)
    except ValueError:
        return None
    return parsed.replace(tzinfo=timezone.utc) if parsed.tzinfo is None else parsed.astimezone(timezone.utc)


def _nonnegative_int(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        return None
    return value


def _bigquery_query_error(stage: str, job: Any, exc: Exception) -> RetryableWorkerError:
    job_id = getattr(job, "job_id", None) or "unknown"
    detail = " ".join(str(exc).split())
    if len(detail) > 600:
        detail = detail[:597] + "..."
    return RetryableWorkerError(
        f"BigQuery {stage} query failed (job_id={job_id}, error_type={type(exc).__name__}): {detail}"
    )


def _safe_identifier(value: str) -> str:
    cleaned = str(value or "").strip()
    if not cleaned or any(character not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-" for character in cleaned):
        raise RetryableWorkerError("BigQuery project, dataset, and table identifiers must be valid configured identifiers.")
    return cleaned


def _format_bigquery_numeric(value: Any, *, max_scale: int = 9) -> str | None:
    if value is None:
        return None
    from decimal import Decimal, InvalidOperation, ROUND_HALF_UP

    try:
        dec = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if not dec.is_finite():
        return None
    quant = Decimal(1).scaleb(-max_scale)
    rounded = dec.quantize(quant, rounding=ROUND_HALF_UP)
    normalized = format(rounded.normalize(), "f")
    if "." in normalized:
        normalized = normalized.rstrip("0").rstrip(".")
    return normalized or "0"
