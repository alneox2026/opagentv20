"""Durable sharded work queue for materialized daily customer cost adjustments."""

from __future__ import annotations

import hashlib
import json
import logging
import uuid
from concurrent.futures import ThreadPoolExecutor, as_completed
from collections.abc import Callable, Iterable
from datetime import date, datetime, timedelta, timezone
from typing import Any

from google.cloud import firestore

from common.billing import terminal_expire_at
from common.firestore import get_transaction_document_snapshot
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
from services.agent_persistence_worker_v3.app.services.firestore_client import get_firestore_client
from services.agent_persistence_worker_v3.app.services.openai_cost_wallet_adjustment import (
    OpenAICostWalletAdjustmentService,
)

LOGGER = logging.getLogger(__name__)
_MAX_BATCH_WRITES = 400
_LEASE_SECONDS = 300
_RETRY_SECONDS = 300


class _GenerationSuperseded(Exception):
    """Raised internally when a newer manifest generation supersedes active work."""


def _superseded_shard_result(
    *,
    manifest_id: str,
    generation: str,
    shard_id: int,
) -> dict[str, Any]:
    return {
        "manifest_id": manifest_id,
        "generation": generation,
        "shard_id": int(shard_id),
        "status": "superseded",
        "has_more": False,
        "next_cursor": None,
        "materialized_customer_count": 0,
        "queued_customer_count": 0,
        "manifest_ready": False,
    }


class OpenAICostAdjustmentWorkQueue:
    """Materialize complete daily weights before applying wallet changes."""

    def __init__(
        self,
        *,
        firestore_client_factory: Callable[[], Any] | None = None,
        wallet_adjustment_service: OpenAICostWalletAdjustmentService | None = None,
    ) -> None:
        self._settings = get_settings()
        self._firestore_client_factory = firestore_client_factory or get_firestore_client
        self._wallet_adjustment_service = wallet_adjustment_service or OpenAICostWalletAdjustmentService(
            firestore_client_factory=self._firestore_client_factory
        )

    def materialize_day(
        self,
        *,
        project_id: str,
        day_start: datetime,
        settlements_by_customer: dict[str, dict[str, dict[str, Any]]],
        users: dict[str, dict[str, Any]],
    ) -> dict[str, Any]:
        """Compatibility wrapper; large callers should use ``materialize_day_pages``."""
        def rows():
            for subject_id in settlements_by_customer:
                yield (
                    subject_id,
                    users[subject_id],
                    settlements_by_customer[subject_id],
                )

        return self.materialize_day_pages(
            project_id=project_id,
            day_start=day_start,
            customer_rows=rows(),
        )

    def _retention_days(self) -> int:
        if self._settings.firestore_operational_ttl_days <= 0:
            return 0
        return max(
            self._settings.firestore_operational_ttl_days,
            self._settings.openai_cost_reconciliation_lookback_days + 7,
        )

    def begin_day_materialization(
        self,
        *,
        project_id: str,
        day_start: datetime,
        expected_shard_count: int | None = None,
    ) -> str:
        """Fence any prior generation for a day and return a fresh generation token."""
        day = _as_utc(day_start)
        client = self._firestore_client_factory()
        collection = client.collection(self._settings.openai_cost_adjustment_work_collection)
        manifest_id = _manifest_id(project_id, day)
        manifest_ref = collection.document(f"day_{manifest_id}")
        generation = uuid.uuid4().hex
        shard_count = int(
            expected_shard_count
            if expected_shard_count is not None
            else self._settings.openai_cost_adjustment_shard_count
        )
        try:
            manifest_ref.set(
                {
                    "schema_version": 1,
                    "record_type": "daily_manifest",
                    "manifest_id": manifest_id,
                    "project_id": project_id,
                    "cost_day": day.date().isoformat(),
                    "generation": generation,
                    "status": "materializing",
                    "shard_count": shard_count,
                    "expected_shard_count": shard_count,
                    "materialization_started_at": datetime.now(timezone.utc),
                    "expire_at": None,
                },
                merge=True,
            )
        except Exception as exc:
            raise RetryableWorkerError(
                "Failed to fence an earlier OpenAI allocation generation before rematerialization."
            ) from exc
        return generation

    def is_generation_current(
        self,
        *,
        project_id: str,
        day_start: datetime,
        generation: str,
    ) -> bool:
        """Return whether ``generation`` is still the active manifest generation for this day."""
        day = _as_utc(day_start)
        client = self._firestore_client_factory()
        collection = client.collection(self._settings.openai_cost_adjustment_work_collection)
        manifest_id = _manifest_id(project_id, day)
        manifest_ref = collection.document(f"day_{manifest_id}")
        if hasattr(client, "get_all"):
            snap = next(iter(client.get_all([manifest_ref])), None)
        else:
            snap = manifest_ref.get()
        manifest_data = (
            snap.to_dict() or {}
            if snap is not None and getattr(snap, "exists", False)
            else {}
        )
        return manifest_data.get("generation") == generation

    def materialize_day_pages(
        self,
        *,
        project_id: str,
        day_start: datetime,
        customer_rows: Iterable[tuple[str, dict[str, Any], dict[str, dict[str, Any]]]],
    ) -> dict[str, Any]:
        """Durably write a streamed customer set in bounded pages.

        Each row is ``(billing_subject_id, user_metadata, component_targets)``.
        The manifest remains non-ready until all work items and shared
        denominators have been written, so a partial scan can never charge.
        """
        day = _as_utc(day_start)
        client = self._firestore_client_factory()
        collection = client.collection(self._settings.openai_cost_adjustment_work_collection)
        manifest_id = _manifest_id(project_id, day)
        manifest_ref = collection.document(f"day_{manifest_id}")
        generation = self.begin_day_materialization(project_id=project_id, day_start=day)
        denominators: dict[str, dict[str, Any]] = {}
        try:
            (
                materialized_count,
                queued_customer_count,
                queued_component_customer_counts,
            ) = self._materialize_customer_pages(
                client=client,
                collection=collection,
                manifest_ref=manifest_ref,
                manifest_id=manifest_id,
                generation=generation,
                project_id=project_id,
                day=day,
                customer_rows=customer_rows,
                denominators=denominators,
            )
        except _GenerationSuperseded as exc:
            raise RetryableWorkerError(
                f"OpenAI daily allocation materialization for {manifest_id} was superseded by a newer generation."
            ) from exc

        now = datetime.now(timezone.utc)
        manifest = {
            "schema_version": 1,
            "record_type": "daily_manifest",
            "manifest_id": manifest_id,
            "project_id": project_id,
            "cost_day": day.date().isoformat(),
            "generation": generation,
            "status": "ready",
            "materialized_customer_count": materialized_count,
            "queued_customer_count": queued_customer_count,
            "unchanged_complete_customer_count": materialized_count - queued_customer_count,
            "queued_component_customer_counts": queued_component_customer_counts,
            "denominators": denominators,
            "shard_count": self._settings.openai_cost_adjustment_shard_count,
            "materialized_at": now,
            "expire_at": terminal_expire_at(now, self._retention_days()),
        }
        try:
            finalized = self._commit_with_generation_fence(
                client=client,
                manifest_ref=manifest_ref,
                generation=generation,
                writes=[(manifest_ref, manifest, True)],
            )
        except Exception as exc:
            raise RetryableWorkerError(
                "Failed to finalize OpenAI daily allocation materialization; wallet work remains gated."
            ) from exc
        if not finalized:
            raise RetryableWorkerError(
                f"OpenAI daily allocation materialization for {manifest_id} was superseded before finalizing."
            )
        return {
            "manifest_id": manifest_id,
            "generation": generation,
            "materialized_customer_count": materialized_count,
            "queued_customer_count": queued_customer_count,
            "unchanged_complete_customer_count": materialized_count - queued_customer_count,
            "queued_component_customer_counts": queued_component_customer_counts,
            "denominator_count": len(denominators),
            "shard_count": self._settings.openai_cost_adjustment_shard_count,
            "status": "ready",
        }

    def materialize_shard_pages(
        self,
        *,
        project_id: str,
        day_start: datetime,
        generation: str,
        shard_id: int,
        expected_shard_count: int | None = None,
        customer_rows: Iterable[tuple[str, dict[str, Any], dict[str, dict[str, Any]]]],
        segment: int = 0,
        hop: int = 0,
        has_more: bool = False,
        next_cursor: str | None = None,
    ) -> dict[str, Any]:
        """Materialize one bounded chunk (or full shard) of a generation-fenced daily allocation."""
        day = _as_utc(day_start)
        shard_count = int(
            expected_shard_count
            if expected_shard_count is not None
            else self._settings.openai_cost_adjustment_shard_count
        )
        if isinstance(shard_id, bool) or not 0 <= int(shard_id) < shard_count:
            raise ValueError(f"shard_id must be an integer from 0 through {shard_count - 1}.")
        if isinstance(segment, bool) or int(segment) < 0:
            raise ValueError("segment must be a non-negative integer.")
        if isinstance(hop, bool) or int(hop) < 0:
            raise ValueError("hop must be a non-negative integer.")
        segment = int(segment)
        hop = int(hop)
        client = self._firestore_client_factory()
        collection = client.collection(self._settings.openai_cost_adjustment_work_collection)
        manifest_id = _manifest_id(project_id, day)
        manifest_ref = collection.document(f"day_{manifest_id}")
        current_manifest = manifest_ref.get()
        manifest_data = current_manifest.to_dict() or {} if current_manifest.exists else {}
        if manifest_data.get("generation") != generation:
            return _superseded_shard_result(
                manifest_id=manifest_id,
                generation=generation,
                shard_id=shard_id,
            )

        denominators: dict[str, dict[str, Any]] = {}
        try:
            (
                materialized_count,
                queued_customer_count,
                queued_component_customer_counts,
            ) = self._materialize_customer_pages(
                client=client,
                collection=collection,
                manifest_ref=manifest_ref,
                manifest_id=manifest_id,
                generation=generation,
                project_id=project_id,
                day=day,
                customer_rows=customer_rows,
                denominators=denominators,
            )
        except _GenerationSuperseded:
            return _superseded_shard_result(
                manifest_id=manifest_id,
                generation=generation,
                shard_id=shard_id,
            )

        shard_now = datetime.now(timezone.utc)
        shard_ref = collection.document(f"day_{manifest_id}_shard_{int(shard_id):03d}")
        chunk_entry = {
            "materialized_customer_count": materialized_count,
            "queued_customer_count": queued_customer_count,
            "queued_component_customer_counts": queued_component_customer_counts,
            "next_cursor": next_cursor if has_more else None,
        }
        try:
            committed, shard_totals = self._commit_shard_chunk_marker(
                client=client,
                manifest_ref=manifest_ref,
                shard_ref=shard_ref,
                manifest_id=manifest_id,
                project_id=project_id,
                day=day,
                generation=generation,
                shard_id=int(shard_id),
                segment=segment,
                hop=hop,
                has_more=bool(has_more),
                chunk_entry=chunk_entry,
                denominators=denominators,
                shard_now=shard_now,
                retention_days=self._retention_days(),
            )
        except RetryableWorkerError:
            raise
        except Exception as exc:
            raise RetryableWorkerError(
                f"Failed to persist shard materialization marker {shard_id} for {manifest_id}."
            ) from exc
        if not committed:
            return _superseded_shard_result(
                manifest_id=manifest_id,
                generation=generation,
                shard_id=shard_id,
            )

        if has_more:
            return {
                "manifest_id": manifest_id,
                "generation": generation,
                "shard_id": int(shard_id),
                "segment": segment,
                "hop": hop,
                "status": "materializing",
                "has_more": True,
                "next_cursor": next_cursor,
                "materialized_customer_count": materialized_count,
                "queued_customer_count": queued_customer_count,
                "queued_component_customer_counts": queued_component_customer_counts,
                "denominator_count": len(shard_totals["denominators"]),
                "shard_count": shard_count,
                "manifest_ready": False,
                "manifest_queued_customer_count": 0,
            }

        manifest_ready, manifest_queued_customer_count = self._try_finalize_sharded_manifest(
            client=client,
            collection=collection,
            manifest_ref=manifest_ref,
            manifest_id=manifest_id,
            generation=generation,
            shard_count=shard_count,
        )
        return {
            "manifest_id": manifest_id,
            "generation": generation,
            "shard_id": int(shard_id),
            "segment": segment,
            "hop": hop,
            "status": "ready",
            "has_more": False,
            "next_cursor": None,
            "materialized_customer_count": shard_totals["materialized_customer_count"],
            "queued_customer_count": shard_totals["queued_customer_count"],
            "queued_component_customer_counts": shard_totals["queued_component_customer_counts"],
            "denominator_count": len(shard_totals["denominators"]),
            "shard_count": shard_count,
            "manifest_ready": manifest_ready,
            "manifest_queued_customer_count": manifest_queued_customer_count,
        }

    @staticmethod
    def _commit_shard_chunk_marker(
        *,
        client: Any,
        manifest_ref: Any,
        shard_ref: Any,
        manifest_id: str,
        project_id: str,
        day: datetime,
        generation: str,
        shard_id: int,
        segment: int,
        hop: int,
        has_more: bool,
        chunk_entry: dict[str, Any],
        denominators: dict[str, dict[str, Any]],
        shard_now: datetime,
        retention_days: int,
    ) -> tuple[bool, dict[str, Any]]:
        """Record one shard chunk's deterministic totals and finalize the shard when ``not has_more``."""
        def _build_marker(existing_shard: dict[str, Any]) -> dict[str, Any]:
            same_generation = existing_shard.get("generation") == generation
            prior_chunks = (
                dict(existing_shard.get("chunk_summaries") or {})
                if same_generation and isinstance(existing_shard.get("chunk_summaries"), dict)
                else {}
            )
            prior_chunks[f"s{segment}_h{hop}"] = dict(chunk_entry)
            combined_denominators = (
                dict(existing_shard.get("denominators") or {})
                if same_generation and isinstance(existing_shard.get("denominators"), dict)
                else {}
            )
            for key, row in denominators.items():
                previous = combined_denominators.get(key)
                if previous is not None and previous != row:
                    raise RetryableWorkerError(
                        f"Daily allocation denominator disagrees across shard chunks for {key}."
                    )
                combined_denominators[key] = row

            total_materialized = sum(
                int((entry or {}).get("materialized_customer_count", 0) or 0)
                for entry in prior_chunks.values()
            )
            total_queued = sum(
                int((entry or {}).get("queued_customer_count", 0) or 0)
                for entry in prior_chunks.values()
            )
            combined_component_counts: dict[str, int] = {}
            for entry in prior_chunks.values():
                for component, count in ((entry or {}).get("queued_component_customer_counts") or {}).items():
                    combined_component_counts[component] = (
                        combined_component_counts.get(component, 0) + int(count or 0)
                    )
            marker: dict[str, Any] = {
                "schema_version": 1,
                "record_type": "daily_manifest_shard",
                "manifest_id": manifest_id,
                "project_id": project_id,
                "cost_day": day.date().isoformat(),
                "generation": generation,
                "shard_id": shard_id,
                "status": "materializing" if has_more else "ready",
                "last_completed_segment": segment,
                "last_completed_hop": hop,
                "next_cursor": chunk_entry.get("next_cursor") if has_more else None,
                "materialized_customer_count": total_materialized,
                "queued_customer_count": total_queued,
                "queued_component_customer_counts": combined_component_counts,
                "denominators": combined_denominators,
                "chunk_summaries": prior_chunks,
                "materialized_at": shard_now,
                "expire_at": None if has_more else terminal_expire_at(shard_now, retention_days),
            }
            return marker

        if not hasattr(client, "transaction"):
            snaps = list(client.get_all([manifest_ref, shard_ref])) if hasattr(client, "get_all") else []
            manifest = (
                snaps[0].to_dict() or {}
                if len(snaps) >= 1 and getattr(snaps[0], "exists", False)
                else {}
            )
            if manifest.get("generation") != generation:
                return False, {}
            existing_shard = (
                snaps[1].to_dict() or {}
                if len(snaps) >= 2 and getattr(snaps[1], "exists", False)
                else {}
            )
            marker = _build_marker(existing_shard)
            batch = client.batch()
            batch.set(shard_ref, marker)
            batch.commit()
            return True, marker

        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _commit(tx: Any) -> tuple[bool, dict[str, Any]]:
            manifest_snap = get_transaction_document_snapshot(tx, manifest_ref)
            manifest = (
                manifest_snap.to_dict() or {}
                if getattr(manifest_snap, "exists", False)
                else {}
            )
            if manifest.get("generation") != generation:
                return False, {}
            shard_snap = get_transaction_document_snapshot(tx, shard_ref)
            existing_shard = (
                shard_snap.to_dict() or {}
                if getattr(shard_snap, "exists", False)
                else {}
            )
            marker = _build_marker(existing_shard)
            tx.set(shard_ref, marker)
            return True, marker

        return _commit(transaction)

    @staticmethod
    def _commit_with_generation_fence(
        *,
        client: Any,
        manifest_ref: Any,
        generation: str,
        writes: list[tuple[Any, dict[str, Any], bool]],
    ) -> bool:
        """Atomically persist writes only while ``manifest_ref.generation == generation``."""
        if not hasattr(client, "transaction"):
            if hasattr(client, "get_all"):
                manifest_snap = next(iter(client.get_all([manifest_ref])), None)
                manifest = (
                    manifest_snap.to_dict() or {}
                    if manifest_snap is not None and getattr(manifest_snap, "exists", False)
                    else {}
                )
                if manifest.get("generation") != generation:
                    return False
            batch = client.batch()
            for ref, payload, merge in writes:
                batch.set(ref, payload, merge=merge)
            batch.commit()
            return True

        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _commit(tx: Any) -> bool:
            manifest_snap = get_transaction_document_snapshot(tx, manifest_ref)
            manifest = (
                manifest_snap.to_dict() or {}
                if getattr(manifest_snap, "exists", False)
                else {}
            )
            if manifest.get("generation") != generation:
                return False
            for ref, payload, merge in writes:
                tx.set(ref, payload, merge=merge)
            return True

        return bool(_commit(transaction))

    def _materialize_customer_pages(
        self,
        *,
        client: Any,
        collection: Any,
        manifest_ref: Any,
        manifest_id: str,
        generation: str,
        project_id: str,
        day: datetime,
        customer_rows: Iterable[tuple[str, dict[str, Any], dict[str, dict[str, Any]]]],
        denominators: dict[str, dict[str, Any]],
    ) -> tuple[int, int, dict[str, int]]:
        materialized_count = 0
        queued_customer_count = 0
        queued_component_customer_counts: dict[str, int] = {}
        raw_page: list[tuple[Any, str, str, dict[str, dict[str, Any]], str]] = []

        def flush_page(rows: list[tuple[Any, str, str, dict[str, dict[str, Any]], str]]) -> None:
            nonlocal queued_customer_count
            if not rows:
                return
            refs = [item[0] for item in rows]
            snapshots = list(client.get_all([manifest_ref, *refs]))
            manifest_snap = snapshots[0]
            manifest_data = (
                manifest_snap.to_dict() or {}
                if getattr(manifest_snap, "exists", False)
                else {}
            )
            if manifest_data.get("generation") != generation:
                raise _GenerationSuperseded()
            existing = {
                snapshot.id: snapshot.to_dict() or {}
                for snapshot in snapshots[1:]
            }
            pending_writes: list[tuple[Any, dict[str, Any], bool]] = []
            for work_ref, subject_id, owner_uid, component_targets, raw_fingerprint in rows:
                prior = existing.get(work_ref.id, {})
                if (
                    prior.get("status") == "complete"
                    and prior.get("raw_targets_fingerprint") == raw_fingerprint
                ):
                    # Check target fingerprint BEFORE externalizing container session
                    # evidence so already-settled customers require zero child writes.
                    continue

                customer_settlements = self._wallet_adjustment_service.prepare_component_settlements(
                    billing_subject_id=subject_id,
                    owner_uid=owner_uid,
                    project_id=project_id,
                    day_start=day,
                    component_settlements=component_targets,
                )
                allocation_weights = _weight_manifest(customer_settlements)
                work = {
                    "schema_version": 1,
                    "record_type": "customer_adjustment",
                    "work_id": work_ref.id,
                    "manifest_id": manifest_id,
                    "generation": generation,
                    "project_id": project_id,
                    "cost_day": day.date().isoformat(),
                    "billing_subject_id": subject_id,
                    "owner_uid": owner_uid,
                    "component_settlements": customer_settlements,
                    "allocation_weights": allocation_weights,
                    "shard_id": _shard_id(
                        subject_id, self._settings.openai_cost_adjustment_shard_count
                    ),
                    "updated_at": datetime.now(timezone.utc),
                }
                # A random generation and write timestamp are fencing metadata,
                # not part of the adjustment target. Excluding them lets an
                # unchanged completed customer stay complete on later daily runs.
                fingerprint_payload = {
                    key: value
                    for key, value in work.items()
                    if key not in {"generation", "updated_at"}
                }
                work_fingerprint = _fingerprint(fingerprint_payload)
                work["payload_fingerprint"] = work_fingerprint
                work["raw_targets_fingerprint"] = raw_fingerprint
                unchanged_and_done = (
                    prior.get("payload_fingerprint") == work_fingerprint
                    and prior.get("status") == "complete"
                )
                if unchanged_and_done:
                    continue
                work.update(
                    {
                        "status": "pending",
                        "attempt_count": int(prior.get("attempt_count", 0)),
                        "next_attempt_at": datetime.now(timezone.utc),
                        "created_at": prior.get("created_at") or datetime.now(timezone.utc),
                    }
                )
                pending_writes.append((work_ref, work, False))
                queued_customer_count += 1
                for component in work.get("component_settlements", {}):
                    queued_component_customer_counts[component] = (
                        queued_component_customer_counts.get(component, 0) + 1
                    )
            if not pending_writes:
                return
            try:
                committed = self._commit_with_generation_fence(
                    client=client,
                    manifest_ref=manifest_ref,
                    generation=generation,
                    writes=pending_writes,
                )
            except Exception as exc:
                raise RetryableWorkerError(
                    "Failed to persist a page of OpenAI daily customer allocation work."
                ) from exc
            if not committed:
                raise _GenerationSuperseded()

        # Each invocation can be fed from a bounded cursor page by an upstream
        # materializer. This method retains at most one Firestore write page.
        for subject_id, user, component_targets in customer_rows:
            subject_id = str(subject_id).strip()
            owner_uid = str(user.get("owner_uid") or "").strip()
            if not subject_id or not owner_uid:
                raise RetryableWorkerError(
                    "Daily allocation materialization received a customer without a server-owned identity."
                )
            for key, row in _denominator_manifest(_weight_manifest(component_targets)).items():
                previous = denominators.get(key)
                if previous is not None and previous != row:
                    raise RetryableWorkerError(
                        f"Daily allocation denominator disagrees across customers for {key}."
                    )
                denominators[key] = row
            work_id = _work_item_id(project_id, day, subject_id)
            work_ref = collection.document(work_id)
            raw_fingerprint = _fingerprint(
                {
                    "project_id": project_id,
                    "cost_day": day.date().isoformat(),
                    "billing_subject_id": subject_id,
                    "owner_uid": owner_uid,
                    "component_targets": component_targets,
                }
            )
            raw_page.append((work_ref, subject_id, owner_uid, component_targets, raw_fingerprint))
            materialized_count += 1
            if len(raw_page) >= _MAX_BATCH_WRITES:
                flush_page(raw_page)
                raw_page = []
        flush_page(raw_page)
        return materialized_count, queued_customer_count, queued_component_customer_counts

    def _try_finalize_sharded_manifest(
        self,
        *,
        client: Any,
        collection: Any,
        manifest_ref: Any,
        manifest_id: str,
        generation: str,
        shard_count: int,
    ) -> tuple[bool, int]:
        shard_refs = [
            collection.document(f"day_{manifest_id}_shard_{idx:03d}")
            for idx in range(shard_count)
        ]
        shard_docs = [snapshot.to_dict() or {} for snapshot in client.get_all(shard_refs)]
        if len(shard_docs) != shard_count or any(
            doc.get("status") != "ready" or doc.get("generation") != generation
            for doc in shard_docs
        ):
            return False, 0

        combined_denominators: dict[str, dict[str, Any]] = {}
        total_materialized = 0
        total_queued = 0
        combined_component_counts: dict[str, int] = {}
        for doc in shard_docs:
            total_materialized += int(doc.get("materialized_customer_count", 0) or 0)
            total_queued += int(doc.get("queued_customer_count", 0) or 0)
            for component, count in (doc.get("queued_component_customer_counts") or {}).items():
                combined_component_counts[component] = (
                    combined_component_counts.get(component, 0) + int(count or 0)
                )
            for key, row in (doc.get("denominators") or {}).items():
                previous = combined_denominators.get(key)
                if previous is not None and previous != row:
                    raise RetryableWorkerError(
                        f"Daily allocation denominator disagrees across shards for {key}."
                    )
                combined_denominators[key] = row

        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _finalize(transaction: Any) -> bool:
            snapshot = get_transaction_document_snapshot(transaction, manifest_ref)
            if not snapshot.exists:
                return False
            current = snapshot.to_dict() or {}
            if current.get("generation") != generation:
                return False
            if current.get("status") == "ready":
                return True
            finalized_at = datetime.now(timezone.utc)
            transaction.set(
                manifest_ref,
                {
                    "status": "ready",
                    "materialized_customer_count": total_materialized,
                    "queued_customer_count": total_queued,
                    "unchanged_complete_customer_count": total_materialized - total_queued,
                    "queued_component_customer_counts": combined_component_counts,
                    "denominators": combined_denominators,
                    "shard_count": shard_count,
                    "materialized_at": finalized_at,
                    "expire_at": terminal_expire_at(finalized_at, self._retention_days()),
                },
                merge=True,
            )
            return True

        return _finalize(transaction), total_queued

    def drain_shard(self, *, shard_id: int, limit: int | None = None) -> dict[str, Any]:
        """Claim and apply one bounded, retryable page of materialized work."""
        shard_count = self._settings.openai_cost_adjustment_shard_count
        if isinstance(shard_id, bool) or not 0 <= int(shard_id) < shard_count:
            raise ValueError(f"shard_id must be an integer from 0 through {shard_count - 1}.")
        page_size = int(limit or self._settings.openai_cost_adjustment_batch_size)
        page_size = max(1, min(page_size, self._settings.openai_cost_adjustment_batch_size))
        now = datetime.now(timezone.utc)
        client = self._firestore_client_factory()
        work_collection = client.collection(self._settings.openai_cost_adjustment_work_collection)
        candidates = []
        try:
            from google.cloud.firestore_v1.base_query import FieldFilter

            candidates.extend(
                work_collection.where(filter=FieldFilter("record_type", "==", "customer_adjustment"))
                .where(filter=FieldFilter("shard_id", "==", int(shard_id)))
                .where(filter=FieldFilter("status", "==", "pending"))
                .where(filter=FieldFilter("next_attempt_at", "<=", now))
                .order_by("next_attempt_at")
                .limit(page_size)
                .stream()
            )
            if len(candidates) < page_size:
                candidates.extend(
                    work_collection.where(filter=FieldFilter("record_type", "==", "customer_adjustment"))
                    .where(filter=FieldFilter("shard_id", "==", int(shard_id)))
                    .where(filter=FieldFilter("status", "==", "processing"))
                    .where(filter=FieldFilter("lease_expires_at", "<=", now))
                    .order_by("lease_expires_at")
                    .limit(page_size - len(candidates))
                    .stream()
                )
        except (AttributeError, ImportError, ModuleNotFoundError):
            # Only test doubles should need this fallback; production Firestore
            # uses the indexed bounded queries above.
            for snapshot in work_collection.stream():
                data = snapshot.to_dict() or {}
                if data.get("record_type") != "customer_adjustment" or data.get("shard_id") != int(shard_id):
                    continue
                if data.get("status") == "pending" and _as_utc(data.get("next_attempt_at")) <= now:
                    candidates.append(snapshot)
                elif data.get("status") == "processing" and _as_utc(data.get("lease_expires_at")) <= now:
                    candidates.append(snapshot)
                if len(candidates) >= page_size:
                    break

        claimed = []
        for snapshot in candidates:
            token = uuid.uuid4().hex
            claim = self._claim(client, snapshot.reference, token, now)
            if claim is not None:
                claimed.append((snapshot.reference, claim, token))

        completed = failed = charged = debt_added = refunded = 0
        concurrency = max(1, min(self._settings.openai_cost_adjustment_concurrency, len(claimed) or 1))
        with ThreadPoolExecutor(max_workers=concurrency) as executor:
            futures = [
                executor.submit(self._apply_claimed, client, ref, data, token)
                for ref, data, token in claimed
            ]
            for future in as_completed(futures):
                try:
                    outcome = future.result()
                    if outcome:
                        completed += 1
                        charged += outcome.get("charged_nanos", 0)
                        debt_added += outcome.get("debt_added_nanos", 0)
                        refunded += outcome.get("refunded_nanos", 0)
                except Exception as exc:
                    failed += 1
                    LOGGER.exception(
                        "OpenAI customer adjustment work item failed and was returned to the queue."
                    )
        return {
            "shard_id": int(shard_id),
            "shard_count": shard_count,
            "candidate_count": len(candidates),
            "claimed_count": len(claimed),
            "completed_count": completed,
            "failed_count": failed,
            "charged_nanos": charged,
            "debt_added_nanos": debt_added,
            "refunded_nanos": refunded,
            "batch_size": page_size,
            "concurrency": concurrency,
            "has_pending_work": self._has_pending_work(work_collection, int(shard_id)),
            "has_due_pending_work": self._has_due_pending_work(work_collection, int(shard_id), now),
        }

    @staticmethod
    def _has_due_pending_work(work_collection: Any, shard_id: int, now: datetime) -> bool:
        """Return whether this shard has queued items currently eligible for immediate draining."""
        try:
            from google.cloud.firestore_v1.base_query import FieldFilter

            due_pending = next(
                iter(
                    work_collection.where(
                        filter=FieldFilter("record_type", "==", "customer_adjustment")
                    )
                    .where(filter=FieldFilter("shard_id", "==", shard_id))
                    .where(filter=FieldFilter("status", "==", "pending"))
                    .where(filter=FieldFilter("next_attempt_at", "<=", now))
                    .order_by("next_attempt_at")
                    .limit(1)
                    .stream()
                ),
                None,
            )
            if due_pending is not None:
                return True
            expired_lease = next(
                iter(
                    work_collection.where(
                        filter=FieldFilter("record_type", "==", "customer_adjustment")
                    )
                    .where(filter=FieldFilter("shard_id", "==", shard_id))
                    .where(filter=FieldFilter("status", "==", "processing"))
                    .where(filter=FieldFilter("lease_expires_at", "<=", now))
                    .order_by("lease_expires_at")
                    .limit(1)
                    .stream()
                ),
                None,
            )
            return expired_lease is not None
        except (AttributeError, ImportError, ModuleNotFoundError):
            for snapshot in work_collection.stream():
                data = snapshot.to_dict() or {}
                if data.get("record_type") != "customer_adjustment" or data.get("shard_id") != shard_id:
                    continue
                if data.get("status") == "pending" and _as_utc(data.get("next_attempt_at")) <= now:
                    return True
                if data.get("status") == "processing" and _as_utc(data.get("lease_expires_at")) <= now:
                    return True
            return False

    @staticmethod
    def _has_pending_work(work_collection: Any, shard_id: int) -> bool:
        try:
            from google.cloud.firestore_v1.base_query import FieldFilter

            return next(
                iter(
                    work_collection.where(
                        filter=FieldFilter("record_type", "==", "customer_adjustment")
                    )
                    .where(filter=FieldFilter("shard_id", "==", shard_id))
                    .where(filter=FieldFilter("status", "==", "pending"))
                    .limit(1)
                    .stream()
                ),
                None,
            ) is not None
        except (AttributeError, ImportError, ModuleNotFoundError):
            return any(
                (snapshot.to_dict() or {}).get("record_type") == "customer_adjustment"
                and (snapshot.to_dict() or {}).get("shard_id") == shard_id
                and (snapshot.to_dict() or {}).get("status") == "pending"
                for snapshot in work_collection.stream()
            )

    def _claim(self, client: Any, work_ref: Any, token: str, now: datetime) -> dict[str, Any] | None:
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _write(transaction: Any) -> dict[str, Any] | None:
            snapshot = get_transaction_document_snapshot(transaction, work_ref)
            if not snapshot.exists:
                return None
            data = snapshot.to_dict() or {}
            due = data.get("status") == "pending" and _as_utc(data.get("next_attempt_at")) <= now
            expired = data.get("status") == "processing" and _as_utc(data.get("lease_expires_at")) <= now
            if not (due or expired):
                return None
            manifest_ref = client.collection(
                self._settings.openai_cost_adjustment_work_collection
            ).document(f"day_{data.get('manifest_id')}")
            manifest_snapshot = get_transaction_document_snapshot(transaction, manifest_ref)
            manifest = manifest_snapshot.to_dict() or {}
            if not manifest_snapshot.exists or manifest.get("status") != "ready":
                return None
            if manifest.get("generation") != data.get("generation"):
                transaction.set(
                    work_ref,
                    {
                        "status": "superseded",
                        "claim_token": None,
                        "lease_expires_at": None,
                        "superseded_at": now,
                        "expire_at": terminal_expire_at(now, self._retention_days()),
                        "updated_at": now,
                    },
                    merge=True,
                )
                return None
            transaction.set(
                work_ref,
                {
                    "status": "processing",
                    "claim_token": token,
                    "lease_expires_at": now + timedelta(seconds=_LEASE_SECONDS),
                    "attempt_count": int(data.get("attempt_count", 0)) + 1,
                    "updated_at": now,
                },
                merge=True,
            )
            return data

        return _write(transaction)

    def _apply_claimed(self, client: Any, work_ref: Any, data: dict[str, Any], token: str) -> dict[str, int] | None:
        try:
            result = self._wallet_adjustment_service.apply_sync(
                billing_subject_id=str(data["billing_subject_id"]),
                owner_uid=str(data["owner_uid"]),
                project_id=str(data["project_id"]),
                day_start=datetime.combine(
                    date.fromisoformat(str(data["cost_day"])),
                    datetime.min.time(),
                    tzinfo=timezone.utc,
                ),
                provider_actual_cost_nanos=0,
                provisional_assessed_cost_nanos=0,
                component_settlements=data["component_settlements"],
                work_manifest_id=str(data["manifest_id"]),
                work_generation=str(data["generation"]),
            )
            if result.failed_components:
                raise RetryableWorkerError(
                    "One or more materialized allocation components could not persist their evidence."
                )
            self._finish(client, work_ref, token, result=None)
            return {
                "charged_nanos": result.charged_nanos,
                "debt_added_nanos": result.debt_added_nanos,
                "refunded_nanos": result.refunded_nanos,
            }
        except Exception as exc:
            self._retry(client, work_ref, token, exc)
            raise

    def _finish(self, client: Any, work_ref: Any, token: str, *, result: Any) -> None:
        now = datetime.now(timezone.utc)
        self._update_claim(client, work_ref, token, {
            "status": "complete",
            "claim_token": None,
            "lease_expires_at": None,
            "completed_at": now,
            "expire_at": terminal_expire_at(now, self._retention_days()),
            "last_error_type": None,
            "last_result": result,
        })

    def _retry(self, client: Any, work_ref: Any, token: str, error: Exception) -> None:
        self._update_claim(client, work_ref, token, {
            "status": "pending",
            "claim_token": None,
            "lease_expires_at": None,
            "next_attempt_at": datetime.now(timezone.utc) + timedelta(seconds=_RETRY_SECONDS),
            "last_error_type": type(error).__name__,
            "last_error_at": datetime.now(timezone.utc),
        })

    @staticmethod
    def _update_claim(client: Any, work_ref: Any, token: str, updates: dict[str, Any]) -> None:
        transaction = client.transaction(max_attempts=5)

        @firestore.transactional
        def _write(transaction: Any) -> None:
            snapshot = get_transaction_document_snapshot(transaction, work_ref)
            if not snapshot.exists:
                return
            current = snapshot.to_dict() or {}
            if current.get("status") != "processing" or current.get("claim_token") != token:
                return
            transaction.set(work_ref, {**updates, "updated_at": datetime.now(timezone.utc)}, merge=True)

        _write(transaction)


def _weight_manifest(component_settlements: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    output: dict[str, dict[str, Any]] = {}
    for component, settlement in component_settlements.items():
        for evidence in settlement.get("allocation_evidence", []):
            if not isinstance(evidence, dict):
                continue
            key = "|".join(
                str(value or "")
                for value in (
                    component,
                    evidence.get("weight_kind"),
                    evidence.get("container_size"),
                    evidence.get("provider_row_index"),
                )
            )
            output[key] = {
                "component_key": component,
                "weight_kind": evidence.get("weight_kind"),
                "container_size": evidence.get("container_size"),
                "provider_row_index": evidence.get("provider_row_index"),
                "customer_weight": evidence.get("customer_weight"),
                "denominator": evidence.get("customer_weight_total"),
                "allocation_basis": evidence.get("allocation_basis"),
                "allocated_cost_nanos": evidence.get("allocated_cost_nanos"),
            }
    return output


def _denominator_manifest(allocation_weights: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    output: dict[str, dict[str, Any]] = {}
    for key, weight in allocation_weights.items():
        output[key] = {
            field: weight.get(field)
            for field in (
                "component_key",
                "weight_kind",
                "container_size",
                "provider_row_index",
                "denominator",
                "allocation_basis",
            )
        }
    return output


def _manifest_id(project_id: str, day: datetime) -> str:
    return hashlib.sha256(f"{project_id}:{day.date().isoformat()}".encode("utf-8")).hexdigest()


def _work_item_id(project_id: str, day: datetime, subject_id: str) -> str:
    return hashlib.sha256(
        f"{project_id}:{day.date().isoformat()}:{subject_id}".encode("utf-8")
    ).hexdigest()


def _shard_id(subject_id: str, shard_count: int) -> int:
    digest = hashlib.sha256(subject_id.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") % max(1, int(shard_count))


def _fingerprint(value: Any) -> str:
    serialized = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def _as_utc(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)
    return datetime.min.replace(tzinfo=timezone.utc)
