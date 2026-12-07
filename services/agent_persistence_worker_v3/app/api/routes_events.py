"""Pub/Sub event receiver for the persistence worker."""

from __future__ import annotations

import asyncio
import inspect
import logging
import os
import re
import time
import uuid
from datetime import date
from typing import Any, Awaitable, Literal, TypeVar

from fastapi import APIRouter, Request
from fastapi import HTTPException
from pydantic import BaseModel, Field

from common.constants import EVENT_TYPE_THREAD_DELETE_REQUESTED, EVENT_TYPE_TURN_COMPLETED
from services.agent_persistence_worker_v3.app.core.auth import (
    verify_eventarc_request,
    verify_internal_request,
)
from services.agent_persistence_worker_v3.app.core.logging import log_structured
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
from services.agent_persistence_worker_v3.app.models.events import (
    ThreadDeleteRequestedEvent,
    TurnCompletedEvent,
)
from services.agent_persistence_worker_v3.app.models.pubsub import PubSubPushEnvelope
from services.agent_persistence_worker_v3.app.services.cloud_tasks import CloudTasksDispatcher
from services.agent_persistence_worker_v3.app.services.delete_thread import DeleteThreadService
from services.agent_persistence_worker_v3.app.services.billing_reconciliation import (
    BillingReconciliationService,
)
from services.agent_persistence_worker_v3.app.services.persist_turn import PersistTurnService
from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
    OpenAICostReconciliationService,
)
from services.agent_persistence_worker_v3.app.services.openai_cost_review_queue import (
    OpenAICostReviewQueue,
)
from services.agent_persistence_worker_v3.app.services.openai_cost_adjustment_work_queue import (
    OpenAICostAdjustmentWorkQueue,
)
from services.agent_persistence_worker_v3.app.services.bigquery_usage import (
    BigQueryUsageExportService,
    bigquery_mode_enabled,
)
from services.agent_persistence_worker_v3.app.core.config import get_settings


LOGGER = logging.getLogger(__name__)
router = APIRouter()
PERSIST_SERVICE = PersistTurnService()
DELETE_THREAD_SERVICE = DeleteThreadService()
BILLING_RECONCILIATION_SERVICE = BillingReconciliationService()
OPENAI_COST_RECONCILIATION_SERVICE = OpenAICostReconciliationService()
OPENAI_COST_REVIEW_QUEUE = OpenAICostReviewQueue()
OPENAI_COST_ADJUSTMENT_WORK_QUEUE = OpenAICostAdjustmentWorkQueue()
BIGQUERY_USAGE_EXPORT_SERVICE = BigQueryUsageExportService()


class OpenAICostReviewActionRequest(BaseModel):
    action: Literal["retry", "waive"]
    request_id: str = Field(min_length=1, max_length=200)
    actor: str = Field(min_length=1, max_length=200)
    note: str = Field(min_length=1, max_length=2000)


class OpenAICostAdjustmentDrainRequest(BaseModel):
    shard_id: int = Field(ge=0)
    hop: int = Field(default=0, ge=0, strict=True)
    chain_id: str | None = Field(default=None, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")


class BillingReconciliationRequest(BaseModel):
    # Optional for compatibility with existing scheduler payloads during
    # rollout; new installations invoke one stable shard per scheduled job.
    shard_id: int | None = Field(default=None, ge=0, strict=True)
    hop: int = Field(default=0, ge=0, strict=True)
    chain_id: str | None = Field(default=None, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")


class OpenAICostReconcileDayRequest(BaseModel):
    cost_day: str = Field(min_length=10, max_length=10)
    lookback_days: int | None = Field(default=None, ge=1, le=180)
    rows: list[dict[str, Any]] | None = None


class OpenAICostMaterializeShardRequest(BaseModel):
    cost_day: str = Field(min_length=10, max_length=10)
    generation: str = Field(min_length=1, max_length=128)
    shard_id: int = Field(ge=0)
    after_billing_subject_id: str | None = Field(default=None, min_length=1, max_length=512)
    segment: int = Field(default=0, ge=0, strict=True)
    hop: int = Field(default=0, ge=0, strict=True)
    chain_id: str | None = Field(default=None, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    chunk_size: int | None = Field(default=None, ge=1, le=20000, strict=True)


_DEFAULT_MATERIALIZATION_CHUNK_SIZE = 2000
_MAX_MATERIALIZATION_SEGMENTS = 100


_T = TypeVar("_T")


def _safe_task_token(value: str | None) -> str:
    """Normalize arbitrary IDs into a Cloud-Tasks-safe identifier segment."""
    cleaned = re.sub(r"[^A-Za-z0-9_-]", "-", (value or "").strip())
    return cleaned.strip("-")[:64]


async def _enqueue_worker_task(
    dispatcher: CloudTasksDispatcher | None,
    *,
    base_url: str,
    path: str,
    payload: dict[str, Any],
    task_id: str,
    event_name: str,
) -> bool:
    """Best-effort enqueue of a chained worker Cloud Task; logs warnings on transient errors."""
    if dispatcher is None or not base_url:
        return False
    try:
        await asyncio.to_thread(
            dispatcher.create_http_task,
            target_url=f"{base_url}{path}",
            payload=payload,
            task_id=task_id,
        )
        return True
    except Exception as exc:
        log_structured(
            LOGGER,
            logging.WARNING,
            event_name,
            target_path=path,
            task_id=task_id,
            error_type=type(exc).__name__,
            reason=str(exc),
        )
        return False


def _task_dispatcher_and_base_url(
    http_request: Request,
) -> tuple[CloudTasksDispatcher | None, str]:
    settings = get_settings()
    queue_name = settings.openai_cost_reconciliation_task_queue.strip()
    if not queue_name:
        return None, ""
    base_url = (
        settings.worker_internal_base_url.strip().rstrip("/")
        or str(http_request.base_url).rstrip("/")
    )
    forwarded_proto = (http_request.headers.get("x-forwarded-proto") or "").strip().lower()
    if (forwarded_proto == "https" or os.getenv("K_SERVICE")) and base_url.startswith("http://"):
        base_url = "https://" + base_url[len("http://"):]
    dispatcher = CloudTasksDispatcher(
        project_id=settings.project_id,
        location=settings.region,
        queue_name=queue_name,
        service_account_email=settings.openai_cost_reconciliation_task_service_account,
        audience=settings.eventarc_audience or base_url,
    )
    if not dispatcher.enabled:
        return None, ""
    return dispatcher, base_url


def _require_bigquery_task_chaining(
    *,
    settings: Any,
    dispatcher: CloudTasksDispatcher | None,
    stage: str,
    **log_fields: Any,
) -> bool:
    """Require Cloud Tasks continuation chaining for BigQuery allocation stages."""
    chunking_enabled = (
        dispatcher is not None
        and settings.worker_task_chain_max_hops > 0
    )
    enforce_guard = (
        settings.openai_cost_aggregation_mode == "bigquery"
        and (
            stage == "materialize_shard"
            or (
                settings.openai_cost_reconciliation_enabled
                and settings.openai_cost_allocation_enabled
            )
        )
    )
    if enforce_guard and not chunking_enabled:
        reason = (
            "cloud_tasks_dispatcher_unavailable"
            if dispatcher is None
            else "worker_task_chain_max_hops_must_be_positive"
        )
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_materialization_chaining_disabled",
            stage=stage,
            reason=reason,
            worker_task_chain_max_hops=settings.worker_task_chain_max_hops,
            **log_fields,
        )
        raise HTTPException(
            status_code=500,
            detail="BigQuery OpenAI cost allocation requires Cloud Tasks continuation chaining (worker_task_chain_max_hops > 0).",
        )
    return chunking_enabled


async def _run_reconciliation_stage(
    coro: Awaitable[_T],
    *,
    failure_detail: str,
) -> _T:
    try:
        return await coro
    except RetryableWorkerError as exc:
        LOGGER.exception(
            "worker_openai_cost_reconciliation_retryable_failure",
            extra={
                "payload": {
                    "event": "worker_openai_cost_reconciliation_retryable_failure",
                    "error_type": type(exc.__cause__).__name__ if exc.__cause__ else type(exc).__name__,
                    "reason": str(exc),
                }
            },
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retryable OpenAI cost reconciliation failure: {exc}",
        ) from exc
    except Exception as exc:
        LOGGER.exception(
            "worker_openai_cost_reconciliation_failed",
            extra={
                "payload": {
                    "event": "worker_openai_cost_reconciliation_failed",
                    "error_type": type(exc).__name__,
                    "reason": str(exc),
                }
            },
        )
        raise HTTPException(
            status_code=500,
            detail=failure_detail,
        ) from exc


@router.post("/events/pubsub")
async def receive_pubsub_event(
    request: Request,
    envelope: PubSubPushEnvelope,
) -> dict[str, object]:
    await verify_eventarc_request(request)
    try:
        decoded_payload = envelope.message.decode_json()
        event_type = str(decoded_payload.get("event_type", "")).strip()
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid Pub/Sub event payload: {exc}",
        ) from exc

    if event_type == EVENT_TYPE_TURN_COMPLETED:
        return await _handle_turn_completed(decoded_payload)
    if event_type == EVENT_TYPE_THREAD_DELETE_REQUESTED:
        return await _handle_thread_delete_requested(decoded_payload)
    raise HTTPException(
        status_code=400,
        detail=f"Unsupported event type: {event_type or 'missing'}",
    )


@router.post("/internal/billing/reconcile")
async def reconcile_expired_billing_reservations(
    http_request: Request,
    request: BillingReconciliationRequest | None = None,
) -> dict[str, object]:
    """Cloud Scheduler / IAM-only endpoint; verifies OIDC when enabled."""

    await verify_internal_request(http_request)
    settings = get_settings()
    shard_id = request.shard_id if request is not None else None
    if shard_id is not None and shard_id >= settings.billing_reconciliation_shard_count:
        raise HTTPException(
            status_code=400,
            detail=(
                "shard_id must be less than the configured billing reconciliation "
                "shard count."
            ),
        )
    started_at = time.perf_counter()
    try:
        result = await BILLING_RECONCILIATION_SERVICE.reconcile_expired(shard_id)
    except RetryableWorkerError as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_billing_reconciliation_retryable_failure",
            reason=str(exc),
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retryable billing reconciliation failure: {exc}",
        ) from exc
    export_result: dict[str, object] = {"status": "disabled"}
    if bigquery_mode_enabled(settings.openai_cost_aggregation_mode) and shard_id is not None:
        try:
            exported = await asyncio.to_thread(
                BIGQUERY_USAGE_EXPORT_SERVICE.export_shard_sync,
                shard_id,
            )
            export_result = {
                "status": exported.status,
                "scanned": exported.scanned,
                "exported": exported.exported,
                "deferred": exported.deferred,
                "failed": exported.failed,
            }
            if exported.failed:
                log_structured(
                    LOGGER,
                    logging.ERROR,
                    "worker_bigquery_usage_export_partial_failure",
                    shard_id=shard_id,
                    **export_result,
                )
        except Exception as exc:
            # Export is asynchronous for both observational and authoritative
            # BigQuery modes. Keep live billing recovery healthy while the
            # durable outbox retries independently; authoritative allocation
            # will remain gated until the day is fully exported.
            log_structured(
                LOGGER,
                logging.ERROR,
                "worker_bigquery_usage_export_failure",
                shard_id=shard_id,
                error_type=type(exc).__name__,
                reason=str(exc),
            )
            export_result = {"status": "retryable_failure"}
    duration_ms = round((time.perf_counter() - started_at) * 1000, 1)
    hop = request.hop if request is not None else 0
    billing_progress = (
        result.settled_reservations
        + result.released_reservations
        + result.queued_batch_entries
        + result.settled_batches
        + result.recovered_session_claims
    ) > 0
    billing_hit_limit = bool(getattr(result, "hit_batch_limit", False))
    bq_batch_size = max(1, int(settings.bigquery_usage_export_batch_size))
    bq_progress_hit_limit = (
        int(export_result.get("exported") or 0) > 0
        and int(export_result.get("scanned") or 0) >= bq_batch_size
    )
    continuation_enqueued = False
    if (
        shard_id is not None
        and hop < settings.worker_task_chain_max_hops
        and ((billing_progress and billing_hit_limit) or bq_progress_hit_limit)
    ):
        dispatcher, base_url = _task_dispatcher_and_base_url(http_request)
        if dispatcher is not None:
            chain_id = _safe_task_token(request.chain_id if request is not None else None) or uuid.uuid4().hex[:16]
            next_hop = hop + 1
            continuation_enqueued = await _enqueue_worker_task(
                dispatcher,
                base_url=base_url,
                path="/internal/billing/reconcile",
                payload={
                    "shard_id": shard_id,
                    "hop": next_hop,
                    "chain_id": chain_id,
                },
                task_id=f"bill_cont_{shard_id:03d}_{chain_id}_h{next_hop}",
                event_name="worker_billing_reconciliation_continuation_enqueue_failed",
            )
    log_structured(
        LOGGER,
        logging.INFO,
        "worker_billing_reconciliation_shard_status",
        scanned_reservations=result.scanned_reservations,
        settled_reservations=result.settled_reservations,
        released_reservations=result.released_reservations,
        skipped_reservations=result.skipped_reservations,
        queued_batch_entries=result.queued_batch_entries,
        settled_batches=result.settled_batches,
        settled_batch_turns=result.settled_batch_turns,
        recovered_session_claims=result.recovered_session_claims,
        hit_batch_limit=billing_hit_limit,
        shard_id=shard_id,
        hop=hop,
        continuation_enqueued=continuation_enqueued,
        duration_ms=duration_ms,
        bigquery_usage_export=export_result,
    )
    return {
        "ok": True,
        "scanned_reservations": result.scanned_reservations,
        "settled_reservations": result.settled_reservations,
        "released_reservations": result.released_reservations,
        "skipped_reservations": result.skipped_reservations,
        "queued_batch_entries": result.queued_batch_entries,
        "settled_batches": result.settled_batches,
        "settled_batch_turns": result.settled_batch_turns,
        "recovered_session_claims": result.recovered_session_claims,
        "hit_batch_limit": billing_hit_limit,
        "shard_id": shard_id,
        "hop": hop,
        "continuation_enqueued": continuation_enqueued,
        "duration_ms": duration_ms,
        "bigquery_usage_export": export_result,
    }


@router.post("/internal/billing/reconcile-openai-costs")
async def reconcile_openai_provider_costs(http_request: Request) -> dict[str, object]:
    """Daily Cloud Scheduler endpoint; fans out via Cloud Tasks when configured."""
    await verify_internal_request(http_request)
    settings = get_settings()
    dispatcher, base_url = _task_dispatcher_and_base_url(http_request)
    _require_bigquery_task_chaining(
        settings=settings,
        dispatcher=dispatcher,
        stage="coordinator",
    )
    if dispatcher is not None:
        dispatch_result = await _run_reconciliation_stage(
            OPENAI_COST_RECONCILIATION_SERVICE.dispatch_reconcile_days(
                task_dispatcher=dispatcher,
                worker_base_url=base_url,
            ),
            failure_detail="OpenAI cost reconciliation coordinator failed; Cloud Scheduler will retry.",
        )
        log_structured(
            LOGGER,
            logging.INFO,
            "worker_openai_cost_reconciliation_dispatched",
            status=dispatch_result.get("status"),
            total_bucket_days=dispatch_result.get("total_bucket_days"),
            dispatched_days=dispatch_result.get("dispatched_days"),
            skipped_clean_days=dispatch_result.get("skipped_clean_days"),
        )
        return {
            "ok": dispatch_result.get("status") in {"dispatched", "disabled"},
            **dispatch_result,
        }

    result = await _run_reconciliation_stage(
        OPENAI_COST_RECONCILIATION_SERVICE.reconcile(),
        failure_detail="OpenAI cost reconciliation failed; Cloud Scheduler will retry.",
    )
    log_structured(
        LOGGER,
        logging.INFO,
        "worker_openai_cost_reconciliation_completed",
        status=result.status,
        reconciled_days=result.reconciled_days,
        provider_cost_usd=result.provider_cost_usd,
        agents_api_cost_usd=result.agents_api_cost_usd,
        local_estimate_usd=result.local_estimate_usd,
    )
    return {
        "ok": result.status in {"completed", "disabled"},
        "status": result.status,
        "reconciled_days": result.reconciled_days,
        "provider_cost_usd": result.provider_cost_usd,
        "agents_api_cost_usd": result.agents_api_cost_usd,
        "local_estimate_usd": result.local_estimate_usd,
    }


@router.post("/internal/billing/reconcile-openai-costs/day")
async def reconcile_openai_provider_cost_day(
    http_request: Request,
    request: OpenAICostReconcileDayRequest,
) -> dict[str, object]:
    """Per-day Cloud Tasks stage; runs BigQuery allocation staging and fans out shards."""
    await verify_internal_request(http_request)
    try:
        cost_day = date.fromisoformat(request.cost_day)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid cost_day: {exc}") from exc
    settings = get_settings()
    dispatcher, base_url = _task_dispatcher_and_base_url(http_request)
    _require_bigquery_task_chaining(
        settings=settings,
        dispatcher=dispatcher,
        stage="day",
        cost_day=cost_day.isoformat(),
    )
    day_result = await _run_reconciliation_stage(
        OPENAI_COST_RECONCILIATION_SERVICE.reconcile_day(
            cost_day=cost_day,
            rows=request.rows,
            lookback_days=request.lookback_days,
            task_dispatcher=dispatcher,
            worker_base_url=base_url,
        ),
        failure_detail="OpenAI daily cost reconciliation failed; Cloud Tasks will retry.",
    )
    log_structured(
        LOGGER,
        logging.INFO,
        "worker_openai_cost_reconciliation_day_completed",
        cost_day=day_result.get("cost_day"),
        status=day_result.get("status"),
        skipped_clean_day=day_result.get("skipped_clean_day"),
        allocation_source_status=day_result.get("allocation_source_status"),
        customer_attribution_status=day_result.get("customer_attribution_status"),
        materialization_tasks_enqueued=day_result.get("materialization_tasks_enqueued"),
    )
    return {
        "ok": day_result.get("status")
        in {
            "completed",
            "skipped_clean_mature_day",
            "skipped_clean_immature_day",
            "superseded",
            "disabled",
        },
        **day_result,
    }


@router.post("/internal/billing/reconcile-openai-costs/materialize-shard")
async def materialize_openai_provider_cost_shard(
    http_request: Request,
    request: OpenAICostMaterializeShardRequest,
) -> dict[str, object]:
    """Stage 3 Cloud Tasks worker: materialize one BigQuery customer shard chunk into Firestore."""
    await verify_internal_request(http_request)
    try:
        cost_day = date.fromisoformat(request.cost_day)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=f"Invalid cost_day: {exc}") from exc
    settings = get_settings()
    if request.shard_id >= settings.openai_cost_adjustment_shard_count:
        raise HTTPException(
            status_code=400,
            detail=f"shard_id must be less than openai_cost_adjustment_shard_count ({settings.openai_cost_adjustment_shard_count}).",
        )
    dispatcher, base_url = _task_dispatcher_and_base_url(http_request)
    chunking_enabled = _require_bigquery_task_chaining(
        settings=settings,
        dispatcher=dispatcher,
        stage="materialize_shard",
        cost_day=cost_day.isoformat(),
        generation=request.generation,
        shard_id=request.shard_id,
    )
    materialize_fn = OPENAI_COST_RECONCILIATION_SERVICE.materialize_shard
    materialize_kwargs: dict[str, Any] = {
        "cost_day": cost_day,
        "generation": request.generation,
        "shard_id": request.shard_id,
    }
    try:
        sig_params = inspect.signature(materialize_fn).parameters
        has_var_kw = any(
            param.kind == inspect.Parameter.VAR_KEYWORD
            for param in sig_params.values()
        )
        accepts_chunk_kwargs = "chunk_size" in sig_params or has_var_kw
        accepts_segment_kwarg = "segment" in sig_params or has_var_kw
    except (TypeError, ValueError):
        accepts_chunk_kwargs = False
        accepts_segment_kwarg = False
    if accepts_chunk_kwargs and (
        chunking_enabled
        or request.segment > 0
        or request.hop > 0
        or request.after_billing_subject_id is not None
    ):
        materialize_kwargs["hop"] = request.hop
        if accepts_segment_kwarg:
            materialize_kwargs["segment"] = request.segment
        if request.after_billing_subject_id is not None:
            materialize_kwargs["after_billing_subject_id"] = request.after_billing_subject_id
        if chunking_enabled:
            materialize_kwargs["chunk_size"] = request.chunk_size or _DEFAULT_MATERIALIZATION_CHUNK_SIZE
    shard_result = await _run_reconciliation_stage(
        materialize_fn(**materialize_kwargs),
        failure_detail="OpenAI shard materialization failed; Cloud Tasks will retry.",
    )
    continuation_enqueued = False
    if (
        shard_result.get("has_more") is True
        and shard_result.get("next_cursor")
        and chunking_enabled
    ):
        if request.hop < settings.worker_task_chain_max_hops:
            next_segment = request.segment
            next_hop = request.hop + 1
        else:
            next_segment = request.segment + 1
            next_hop = 0
            if next_segment >= _MAX_MATERIALIZATION_SEGMENTS:
                log_structured(
                    LOGGER,
                    logging.ERROR,
                    "worker_openai_cost_materialization_segment_limit_reached",
                    cost_day=cost_day.isoformat(),
                    generation=request.generation,
                    shard_id=request.shard_id,
                    segment=request.segment,
                    hop=request.hop,
                )
                raise HTTPException(
                    status_code=500,
                    detail="Shard materialization exceeded maximum bounded continuation segments.",
                )
        generation_token = _safe_task_token(request.generation)
        chain_id = (
            _safe_task_token(request.chain_id)
            or f"shard_{generation_token}_{request.shard_id:03d}"[:64]
        )
        next_payload: dict[str, Any] = {
            "cost_day": cost_day.isoformat(),
            "generation": request.generation,
            "shard_id": request.shard_id,
            "after_billing_subject_id": shard_result["next_cursor"],
            "segment": next_segment,
            "hop": next_hop,
            "chain_id": chain_id,
        }
        if request.chunk_size is not None:
            next_payload["chunk_size"] = request.chunk_size
        continuation_enqueued = await _enqueue_worker_task(
            dispatcher,
            base_url=base_url,
            path="/internal/billing/reconcile-openai-costs/materialize-shard",
            payload=next_payload,
            task_id=f"mat_cont_{cost_day.isoformat()}_{generation_token[:16]}_{request.shard_id:03d}_s{next_segment}_h{next_hop}",
            event_name="worker_openai_cost_materialization_continuation_enqueue_failed",
        )
        if not continuation_enqueued:
            raise HTTPException(
                status_code=500,
                detail="Failed to enqueue next shard materialization chunk; Cloud Tasks will retry.",
            )

    drain_tasks_enqueued = 0
    if (
        shard_result.get("manifest_ready") is True
        and int(shard_result.get("manifest_queued_customer_count") or 0) > 0
    ):
        if dispatcher is not None:
            manifest_token = _safe_task_token(
                str(shard_result.get("manifest_id") or cost_day.isoformat())
            )
            generation_token = _safe_task_token(request.generation)
            chain_id = f"mat_{manifest_token}_{generation_token}"[:64]
            enqueued_flags = await asyncio.gather(
                *(
                    _enqueue_worker_task(
                        dispatcher,
                        base_url=base_url,
                        path="/internal/billing/openai-cost-adjustments/drain",
                        payload={
                            "shard_id": target_shard,
                            "hop": 0,
                            "chain_id": chain_id,
                        },
                        task_id=f"adj_drain_{manifest_token}_{generation_token}_{target_shard:03d}_h0",
                        event_name="worker_openai_cost_adjustment_drain_enqueue_failed",
                    )
                    for target_shard in range(settings.openai_cost_adjustment_shard_count)
                )
            )
            drain_tasks_enqueued = sum(1 for ok in enqueued_flags if ok)
    log_structured(
        LOGGER,
        logging.INFO,
        "worker_openai_cost_reconciliation_shard_materialized",
        cost_day=cost_day.isoformat(),
        generation=request.generation,
        shard_id=request.shard_id,
        segment=request.segment,
        hop=request.hop,
        has_more=bool(shard_result.get("has_more", False)),
        continuation_enqueued=continuation_enqueued,
        status=shard_result.get("status"),
        materialized_customer_count=shard_result.get("materialized_customer_count"),
        queued_customer_count=shard_result.get("queued_customer_count"),
        manifest_ready=shard_result.get("manifest_ready"),
        manifest_queued_customer_count=shard_result.get("manifest_queued_customer_count"),
        drain_tasks_enqueued=drain_tasks_enqueued,
    )
    return {
        "ok": shard_result.get("status") in {"ready", "materializing", "superseded"},
        **shard_result,
        "continuation_enqueued": continuation_enqueued,
        "drain_tasks_enqueued": drain_tasks_enqueued,
    }


@router.post("/internal/billing/openai-cost-adjustments/drain")
async def drain_openai_cost_adjustment_shard(
    http_request: Request,
    request: OpenAICostAdjustmentDrainRequest,
) -> dict[str, object]:
    """Drain one bounded, IAM-protected customer adjustment shard."""
    await verify_internal_request(http_request)
    settings = get_settings()
    if not settings.openai_cost_allocation_enabled:
        return {"ok": True, "status": "disabled", "shard_id": request.shard_id}
    try:
        result = await asyncio.to_thread(
            OPENAI_COST_ADJUSTMENT_WORK_QUEUE.drain_shard,
            shard_id=request.shard_id,
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_adjustment_shard_failure",
            shard_id=request.shard_id,
            error_type=type(exc).__name__,
        )
        raise HTTPException(
            status_code=500,
            detail="OpenAI customer adjustment shard failed; the durable work items remain retryable.",
        ) from exc
    hop = request.hop
    made_progress = int(result.get("completed_count") or 0) > 0
    has_due = bool(result.get("has_due_pending_work", False))
    continuation_enqueued = False
    if made_progress and has_due and hop < settings.worker_task_chain_max_hops:
        dispatcher, base_url = _task_dispatcher_and_base_url(http_request)
        if dispatcher is not None:
            chain_id = _safe_task_token(request.chain_id) or uuid.uuid4().hex[:16]
            next_hop = hop + 1
            continuation_enqueued = await _enqueue_worker_task(
                dispatcher,
                base_url=base_url,
                path="/internal/billing/openai-cost-adjustments/drain",
                payload={
                    "shard_id": request.shard_id,
                    "hop": next_hop,
                    "chain_id": chain_id,
                },
                task_id=f"adj_cont_{request.shard_id:03d}_{chain_id}_h{next_hop}",
                event_name="worker_openai_cost_adjustment_continuation_enqueue_failed",
            )
    log_structured(
        LOGGER,
        logging.WARNING if result["has_pending_work"] or result["failed_count"] else logging.INFO,
        "worker_openai_cost_adjustment_shard_status",
        hop=hop,
        continuation_enqueued=continuation_enqueued,
        **result,
    )
    return {
        "ok": result["failed_count"] == 0,
        "status": "drained",
        "hop": hop,
        "continuation_enqueued": continuation_enqueued,
        **result,
    }


@router.post("/internal/billing/openai-cost-review/{case_id}/actions")
async def record_openai_cost_review_action(
    case_id: str,
    action: OpenAICostReviewActionRequest,
    request: Request,
) -> dict[str, object]:
    """Record an operator retry or no-charge disposition under Cloud Run IAM."""
    await verify_internal_request(request)
    record_action = (
        OPENAI_COST_REVIEW_QUEUE.record_operator_retry
        if action.action == "retry"
        else OPENAI_COST_REVIEW_QUEUE.record_operator_waiver
    )
    try:
        recorded = await asyncio.to_thread(
            record_action,
            case_id=case_id,
            request_id=action.request_id,
            actor=action.actor,
            note=action.note,
        )
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except Exception as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_openai_cost_review_action_persistence_failed",
            case_id=case_id,
            error_type=type(exc).__name__,
        )
        raise HTTPException(
            status_code=500,
            detail="Unable to persist OpenAI cost review action; retry with the same request_id.",
        ) from exc

    log_structured(
        LOGGER,
        logging.WARNING,
        "worker_openai_cost_review_operator_action",
        case_id=case_id,
        action=action.action,
        declared_actor=action.actor,
        request_id=action.request_id,
        client_host=request.client.host if request.client else None,
        duplicate=recorded["duplicate"],
    )
    if action.action == "waive":
        case_status = await asyncio.to_thread(
            OPENAI_COST_REVIEW_QUEUE.get_case_status,
            case_id,
        )
        return {
            "ok": True,
            "status": case_status.get("status") if case_status else "missing",
            "case_id": case_id,
            "action_id": recorded["action_id"],
            "duplicate_action": recorded["duplicate"],
            "case": case_status,
            "wallet_override": False,
            "customer_wallet_adjustment": "none; provider cost remains unallocated",
        }

    try:
        result = await OPENAI_COST_RECONCILIATION_SERVICE.reconcile()
    except RetryableWorkerError as exc:
        LOGGER.exception(
            "worker_openai_cost_review_retry_failed",
            extra={
                "payload": {
                    "event": "worker_openai_cost_review_retry_failed",
                    "case_id": case_id,
                    "error_type": type(exc.__cause__).__name__ if exc.__cause__ else type(exc).__name__,
                    "reason": str(exc),
                }
            },
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retry request was recorded, but reconciliation failed and will retry on schedule: {exc}",
        ) from exc
    except Exception as exc:
        LOGGER.exception(
            "worker_openai_cost_review_retry_failed",
            extra={
                "payload": {
                    "event": "worker_openai_cost_review_retry_failed",
                    "case_id": case_id,
                    "error_type": type(exc).__name__,
                    "reason": str(exc),
                }
            },
        )
        raise HTTPException(
            status_code=500,
            detail="OpenAI cost review retry failed; the case remains durable for the scheduled retry.",
        ) from exc
    case_status = await asyncio.to_thread(
        OPENAI_COST_REVIEW_QUEUE.get_case_status,
        case_id,
    )
    return {
        "ok": True,
        "status": result.status,
        "case_id": case_id,
        "action_id": recorded["action_id"],
        "duplicate_action": recorded["duplicate"],
        "case": case_status,
        "reconciled_days": result.reconciled_days,
        "wallet_override": False,
    }


async def _handle_turn_completed(decoded_payload: dict[str, object]) -> dict[str, object]:
    try:
        event = TurnCompletedEvent(**decoded_payload)
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid turn-completed payload: {exc}",
        ) from exc
    try:
        result = await PERSIST_SERVICE.persist(event)
    except RetryableWorkerError as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_event_persist_retryable_failure",
            event_id=event.event_id,
            thread_id=event.thread_id,
            reason=str(exc),
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retryable persistence failure: {exc}",
        ) from exc

    if result.ignored_reason:
        event_name = (
            "worker_event_integrity_rejected"
            if result.ignored_reason
            in {"uid_mismatch", "agent_id_mismatch", "session_id_mismatch"}
            else "worker_event_ignored"
        )
        log_level = logging.ERROR if event_name == "worker_event_integrity_rejected" else logging.WARNING
        log_structured(
            LOGGER,
            log_level,
            event_name,
            event_id=result.event_id,
            thread_id=result.thread_id,
            persisted=result.persisted,
            billing_settlement_status=getattr(result, "billing_settlement_status", None),
            ignored_reason=result.ignored_reason,
        )
    else:
        log_structured(
            LOGGER,
            logging.INFO,
            "worker_event_persisted",
            event_id=result.event_id,
            thread_id=result.thread_id,
            persisted=result.persisted,
            billing_settlement_status=getattr(result, "billing_settlement_status", None),
        )
    return {
        "ok": True,
        "event_id": result.event_id,
        "thread_id": result.thread_id,
        "persisted": result.persisted,
        "ignored_reason": result.ignored_reason,
        "billing_settlement_status": getattr(result, "billing_settlement_status", None),
    }


async def _handle_thread_delete_requested(
    decoded_payload: dict[str, object],
) -> dict[str, object]:
    try:
        event = ThreadDeleteRequestedEvent(**decoded_payload)
    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid thread-delete payload: {exc}",
        ) from exc
    try:
        result = await DELETE_THREAD_SERVICE.delete_requested(event)
    except RetryableWorkerError as exc:
        log_structured(
            LOGGER,
            logging.ERROR,
            "worker_thread_delete_retryable_failure",
            event_id=event.event_id,
            thread_id=event.thread_id,
            reason=str(exc),
        )
        raise HTTPException(
            status_code=500,
            detail=f"Retryable delete failure: {exc}",
        ) from exc

    log_structured(
        LOGGER,
        logging.INFO,
        "worker_thread_delete_processed",
        event_id=result.event_id,
        thread_id=result.thread_id,
        runtime_session_status=result.runtime_session_status,
    )
    return {
        "ok": True,
        "event_id": result.event_id,
        "thread_id": result.thread_id,
        "runtime_session_status": result.runtime_session_status,
    }
