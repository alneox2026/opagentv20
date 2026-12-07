import base64
import json
from types import SimpleNamespace

from fastapi.testclient import TestClient

from services.agent_persistence_worker_v3.app.core import auth as worker_auth
from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.main import app
from services.agent_persistence_worker_v3.app.api import routes_events


client = TestClient(app)


async def _fake_persist(event):
    return SimpleNamespace(
        event_id=event.event_id,
        thread_id=event.thread_id,
        persisted=True,
        ignored_reason=None,
    )


async def _fake_delete_requested(event):
    return SimpleNamespace(
        event_id=event.event_id,
        thread_id=event.thread_id,
        runtime_session_status="deleted",
    )


def test_worker_accepts_valid_pubsub_event(monkeypatch) -> None:
    monkeypatch.setattr(routes_events.PERSIST_SERVICE, "persist", _fake_persist)
    payload = {
        "event_type": "agent.turn.completed",
        "event_id": "evt-test",
        "turn_id": "turn-test",
        "agent_id": "maxima",
        "user_id": "user-123",
        "thread_id": "thread-test",
        "session_id": "session-test",
        "user_message": "hello",
        "assistant_message": "hi there",
    }
    encoded = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("utf-8")
    envelope = {
        "message": {
            "data": encoded,
            "messageId": "msg-1",
        },
        "subscription": "projects/ceo-dev123/subscriptions/test-sub",
    }

    response = client.post("/events/pubsub", json=envelope)
    assert response.status_code == 200
    assert response.json()["ok"] is True


def test_worker_accepts_valid_thread_delete_event(monkeypatch) -> None:
    monkeypatch.setattr(
        routes_events.DELETE_THREAD_SERVICE,
        "delete_requested",
        _fake_delete_requested,
    )
    payload = {
        "event_type": "agent.thread.delete_requested",
        "event_id": "evt-delete",
        "agent_id": "maxima",
        "user_id": "user-123",
        "thread_id": "thread-test",
        "session_id": "session-test",
        "reason": "user_action",
    }
    encoded = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("utf-8")
    envelope = {
        "message": {
            "data": encoded,
            "messageId": "msg-2",
        },
        "subscription": "projects/ceo-dev123/subscriptions/test-sub",
    }

    response = client.post("/events/pubsub", json=envelope)
    assert response.status_code == 200
    assert response.json()["ok"] is True
    assert response.json()["runtime_session_status"] == "deleted"


def test_worker_rejects_invalid_pubsub_event() -> None:
    response = client.post("/events/pubsub", json={"message": {"data": "", "messageId": "x"}, "subscription": "sub"})
    assert response.status_code >= 400


def test_worker_rejects_unknown_event_type() -> None:
    payload = {
        "event_type": "unknown.event",
        "event_id": "evt-unknown",
    }
    encoded = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("utf-8")
    envelope = {
        "message": {
            "data": encoded,
            "messageId": "msg-3",
        },
        "subscription": "projects/ceo-dev123/subscriptions/test-sub",
    }

    response = client.post("/events/pubsub", json=envelope)
    assert response.status_code == 400


def test_internal_reconcile_enforces_oidc_and_allowed_service_accounts(
    monkeypatch, request
) -> None:
    monkeypatch.setenv("WORKER_REQUIRE_EVENTARC_AUTH", "true")
    monkeypatch.setenv("WORKER_EVENTARC_AUDIENCE", "")
    monkeypatch.setenv(
        "WORKER_INTERNAL_ALLOWED_SERVICE_ACCOUNTS",
        "reconciler@proj-test.iam.gserviceaccount.com",
    )
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    unauthenticated = client.post("/internal/billing/reconcile", json={"shard_id": 0})
    assert unauthenticated.status_code == 401

    observed_audiences: list[str] = []

    def _wrong_account(_token, _req, audience):
        observed_audiences.append(audience)
        return {"email": "unexpected@proj-test.iam.gserviceaccount.com"}

    monkeypatch.setattr(worker_auth.id_token, "verify_oauth2_token", _wrong_account)
    wrong_caller = client.post(
        "/internal/billing/reconcile",
        headers={"Authorization": "Bearer fake-oidc", "Host": "worker.example.run"},
        json={"shard_id": 0},
    )
    assert wrong_caller.status_code == 403
    assert observed_audiences == ["https://worker.example.run"]

    async def _fake_reconcile(shard_id):
        return SimpleNamespace(
            scanned_reservations=0,
            settled_reservations=0,
            released_reservations=0,
            skipped_reservations=0,
            queued_batch_entries=0,
            settled_batches=0,
            settled_batch_turns=0,
            recovered_session_claims=0,
            shard_id=shard_id,
        )

    monkeypatch.setattr(
        worker_auth.id_token,
        "verify_oauth2_token",
        lambda _token, _req, _aud: {"email": "reconciler@proj-test.iam.gserviceaccount.com"},
    )
    monkeypatch.setattr(routes_events.BILLING_RECONCILIATION_SERVICE, "reconcile_expired", _fake_reconcile)
    allowed = client.post(
        "/internal/billing/reconcile",
        headers={"Authorization": "Bearer fake-oidc", "Host": "worker.example.run"},
        json={"shard_id": 0},
    )
    assert allowed.status_code == 200
    assert allowed.json()["ok"] is True


def test_eventarc_pubsub_accepts_path_suffixed_oidc_audience(
    monkeypatch, request
) -> None:
    monkeypatch.setenv("WORKER_REQUIRE_EVENTARC_AUTH", "true")
    monkeypatch.setenv("WORKER_EVENTARC_AUDIENCE", "")
    monkeypatch.setenv(
        "WORKER_EVENTARC_ALLOWED_SERVICE_ACCOUNT",
        "eventarc-sa@proj-test.iam.gserviceaccount.com",
    )
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    payload = {
        "event_type": "agent.turn.completed",
        "event_id": "evt-oidc",
        "turn_id": "turn-oidc",
        "agent_id": "maxima",
        "user_id": "user-123",
        "thread_id": "thread-oidc",
        "session_id": "session-oidc",
        "user_message": "hello",
        "assistant_message": "hi there",
    }
    encoded = base64.b64encode(json.dumps(payload).encode("utf-8")).decode("utf-8")
    envelope = {
        "message": {"data": encoded, "messageId": "msg-oidc"},
        "subscription": "projects/ceo-dev123/subscriptions/eventarc-sub",
    }

    unauth = client.post("/events/pubsub", json=envelope)
    assert unauth.status_code == 401

    observed_audiences: list[object] = []

    def _verify_token(_token, _req, audience):
        observed_audiences.append(audience)
        allowed_list = [audience] if isinstance(audience, str) else list(audience)
        eventarc_aud = "https://worker.example.run/events/pubsub"
        if eventarc_aud not in allowed_list:
            raise ValueError(f"Unexpected audience list: {allowed_list}")
        return {"email": "eventarc-sa@proj-test.iam.gserviceaccount.com", "aud": eventarc_aud}

    monkeypatch.setattr(worker_auth.id_token, "verify_oauth2_token", _verify_token)
    monkeypatch.setattr(routes_events.PERSIST_SERVICE, "persist", _fake_persist)

    ok_resp = client.post(
        "/events/pubsub?__GCP_CloudEventsMode=CUSTOM_PUBSUB_projects%2Fceo-dev123%2Ftopics%2Ftopic",
        headers={"Authorization": "Bearer fake-oidc", "Host": "worker.example.run"},
        json=envelope,
    )
    assert ok_resp.status_code == 200
    assert ok_resp.json()["ok"] is True
    assert observed_audiences == [
        ["https://worker.example.run", "https://worker.example.run/events/pubsub"]
    ]


def test_internal_openai_reconciliation_routes_enforce_auth_and_fan_out(
    monkeypatch, request
) -> None:
    monkeypatch.setenv("WORKER_REQUIRE_EVENTARC_AUTH", "true")
    monkeypatch.setenv("WORKER_EVENTARC_AUDIENCE", "https://worker.example.run")
    monkeypatch.setenv(
        "WORKER_EVENTARC_ALLOWED_SERVICE_ACCOUNT",
        "eventarc-sa@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv(
        "WORKER_INTERNAL_ALLOWED_SERVICE_ACCOUNTS",
        "reconciler@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_TASK_QUEUE", "worker-openai-cost-tasks")
    monkeypatch.setenv(
        "OPENAI_COST_RECONCILIATION_TASK_SERVICE_ACCOUNT",
        "reconciler@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "5")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    # Unauthenticated calls must be rejected.
    assert (
        client.post(
            "/internal/billing/reconcile-openai-costs/day",
            json={"cost_day": "2026-11-29"},
        ).status_code
        == 401
    )
    assert (
        client.post(
            "/internal/billing/reconcile-openai-costs/materialize-shard",
            json={"cost_day": "2026-11-29", "generation": "gen-1", "shard_id": 0},
        ).status_code
        == 401
    )

    monkeypatch.setattr(
        worker_auth.id_token,
        "verify_oauth2_token",
        lambda _token, _req, _aud: {"email": "reconciler@proj-test.iam.gserviceaccount.com"},
    )

    async def _fake_dispatch(*, task_dispatcher, worker_base_url):
        assert task_dispatcher.enabled
        assert worker_base_url == "https://worker.example.run"
        return {
            "status": "dispatched",
            "total_bucket_days": 7,
            "dispatched_days": 1,
            "skipped_clean_days": 6,
            "dispatched_cost_days": ["2026-11-29"],
        }

    async def _fake_day(*, cost_day, rows, lookback_days, task_dispatcher, worker_base_url):
        assert cost_day.isoformat() == "2026-11-29"
        assert task_dispatcher is not None and worker_base_url == "https://worker.example.run"
        return {
            "status": "completed",
            "cost_day": "2026-11-29",
            "skipped_clean_day": False,
            "allocation_source_status": "ready",
            "customer_attribution_status": "queued_for_sharded_adjustment",
            "materialization_tasks_enqueued": 5,
        }

    async def _fake_shard(*, cost_day, generation, shard_id):
        assert cost_day.isoformat() == "2026-11-29"
        assert generation == "gen-1"
        assert shard_id == 2
        return {
            "manifest_id": "2026-11-29_abc",
            "generation": "gen-1",
            "shard_id": 2,
            "status": "ready",
            "materialized_customer_count": 4,
            "queued_customer_count": 4,
            "manifest_ready": True,
        }

    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "dispatch_reconcile_days",
        _fake_dispatch,
    )
    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "reconcile_day",
        _fake_day,
    )
    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "materialize_shard",
        _fake_shard,
    )

    headers = {
        "Authorization": "Bearer fake-oidc",
        "Host": "worker.example.run",
        "X-Forwarded-Proto": "https",
    }
    resp1 = client.post("/internal/billing/reconcile-openai-costs", headers=headers)
    assert resp1.status_code == 200
    assert resp1.json()["dispatched_days"] == 1
    assert resp1.json()["skipped_clean_days"] == 6

    resp2 = client.post(
        "/internal/billing/reconcile-openai-costs/day",
        headers=headers,
        json={"cost_day": "2026-11-29", "lookback_days": 7, "rows": []},
    )
    assert resp2.status_code == 200
    assert resp2.json()["materialization_tasks_enqueued"] == 5

    resp3 = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={"cost_day": "2026-11-29", "generation": "gen-1", "shard_id": 2},
    )
    assert resp3.status_code == 200
    assert resp3.json()["manifest_ready"] is True

    bad_shard = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={"cost_day": "2026-11-29", "generation": "gen-1", "shard_id": 99},
    )
    assert bad_shard.status_code == 400


def test_task_chaining_for_materialize_drain_and_billing_reconcile(
    monkeypatch, request
) -> None:
    monkeypatch.setenv("WORKER_REQUIRE_EVENTARC_AUTH", "true")
    monkeypatch.setenv("WORKER_EVENTARC_AUDIENCE", "https://worker.example.run")
    monkeypatch.setenv(
        "WORKER_EVENTARC_ALLOWED_SERVICE_ACCOUNT",
        "eventarc-sa@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv(
        "WORKER_INTERNAL_ALLOWED_SERVICE_ACCOUNTS",
        "reconciler@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_TASK_QUEUE", "worker-openai-cost-tasks")
    monkeypatch.setenv(
        "OPENAI_COST_RECONCILIATION_TASK_SERVICE_ACCOUNT",
        "reconciler@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "3")
    monkeypatch.setenv("BILLING_RECONCILIATION_SHARD_COUNT", "4")
    monkeypatch.setenv("BIGQUERY_USAGE_EXPORT_BATCH_SIZE", "50")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("WORKER_TASK_CHAIN_MAX_HOPS", "2")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    monkeypatch.setattr(
        worker_auth.id_token,
        "verify_oauth2_token",
        lambda _token, _req, _aud: {"email": "reconciler@proj-test.iam.gserviceaccount.com"},
    )
    enqueued_tasks: list[dict[str, object]] = []

    def _fake_create_task(self, *, target_url, payload, task_id=None, audience=None):
        enqueued_tasks.append(
            {"target_url": target_url, "payload": payload, "task_id": task_id}
        )
        return {"name": task_id or "task"}

    monkeypatch.setattr(routes_events.CloudTasksDispatcher, "create_http_task", _fake_create_task)
    headers = {
        "Authorization": "Bearer fake-oidc",
        "Host": "worker.example.run",
        "X-Forwarded-Proto": "https",
    }

    # 1) materialize-shard fans out drain tasks across all shards iff manifest_ready and queued > 0.
    shard_responses = iter(
        [
            {
                "manifest_id": "2026-11-29_abc",
                "generation": "gen-2",
                "shard_id": 0,
                "status": "ready",
                "materialized_customer_count": 2,
                "queued_customer_count": 2,
                "manifest_ready": True,
                "manifest_queued_customer_count": 0,
            },
            {
                "manifest_id": "2026-11-29_abc",
                "generation": "gen-3",
                "shard_id": 2,
                "status": "ready",
                "materialized_customer_count": 5,
                "queued_customer_count": 5,
                "manifest_ready": True,
                "manifest_queued_customer_count": 5,
            },
        ]
    )

    async def _fake_materialize_shard(**_kwargs):
        return next(shard_responses)

    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "materialize_shard",
        _fake_materialize_shard,
    )
    mat_empty = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={"cost_day": "2026-11-29", "generation": "gen-2", "shard_id": 0},
    )
    assert mat_empty.status_code == 200
    assert mat_empty.json()["drain_tasks_enqueued"] == 0
    assert enqueued_tasks == []

    mat_ready = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={"cost_day": "2026-11-29", "generation": "gen-3", "shard_id": 2},
    )
    assert mat_ready.status_code == 200
    assert mat_ready.json()["drain_tasks_enqueued"] == 3
    assert [t["payload"] for t in enqueued_tasks] == [
        {"shard_id": 0, "hop": 0, "chain_id": "mat_2026-11-29_abc_gen-3"},
        {"shard_id": 1, "hop": 0, "chain_id": "mat_2026-11-29_abc_gen-3"},
        {"shard_id": 2, "hop": 0, "chain_id": "mat_2026-11-29_abc_gen-3"},
    ]

    # 2) drain chains hop+1 only when progress > 0, has_due_pending_work=True, and hop < max_hops.
    enqueued_tasks.clear()
    drain_outcomes = iter(
        [
            {"completed_count": 10, "failed_count": 0, "has_pending_work": True, "has_due_pending_work": True},
            {"completed_count": 0, "failed_count": 1, "has_pending_work": True, "has_due_pending_work": True},
            {"completed_count": 10, "failed_count": 0, "has_pending_work": True, "has_due_pending_work": False},
            {"completed_count": 10, "failed_count": 0, "has_pending_work": True, "has_due_pending_work": True},
        ]
    )
    monkeypatch.setattr(
        routes_events.OPENAI_COST_ADJUSTMENT_WORK_QUEUE,
        "drain_shard",
        lambda shard_id: {"shard_id": shard_id, "shard_count": 3, **next(drain_outcomes)},
    )
    d1 = client.post(
        "/internal/billing/openai-cost-adjustments/drain",
        headers=headers,
        json={"shard_id": 1, "hop": 0, "chain_id": "c-adj"},
    )
    assert d1.status_code == 200
    assert d1.json()["continuation_enqueued"] is True
    assert enqueued_tasks[-1]["payload"] == {"shard_id": 1, "hop": 1, "chain_id": "c-adj"}

    enqueued_tasks.clear()
    d_no_progress = client.post(
        "/internal/billing/openai-cost-adjustments/drain",
        headers=headers,
        json={"shard_id": 1, "hop": 1, "chain_id": "c-adj"},
    )
    assert d_no_progress.status_code == 200
    assert d_no_progress.json()["continuation_enqueued"] is False
    d_not_due = client.post(
        "/internal/billing/openai-cost-adjustments/drain",
        headers=headers,
        json={"shard_id": 1, "hop": 1, "chain_id": "c-adj"},
    )
    assert d_not_due.status_code == 200
    assert d_not_due.json()["continuation_enqueued"] is False
    d_max_hops = client.post(
        "/internal/billing/openai-cost-adjustments/drain",
        headers=headers,
        json={"shard_id": 1, "hop": 2, "chain_id": "c-adj"},
    )
    assert d_max_hops.status_code == 200
    assert d_max_hops.json()["continuation_enqueued"] is False
    assert enqueued_tasks == []

    # 3) /internal/billing/reconcile chains on hit_batch_limit + progress or full BQ export batch.
    reconcile_outcomes = iter(
        [
            SimpleNamespace(
                scanned_reservations=100,
                settled_reservations=5,
                released_reservations=0,
                skipped_reservations=0,
                queued_batch_entries=0,
                settled_batches=0,
                settled_batch_turns=0,
                recovered_session_claims=0,
                hit_batch_limit=True,
            ),
            SimpleNamespace(
                scanned_reservations=5,
                settled_reservations=0,
                released_reservations=0,
                skipped_reservations=5,
                queued_batch_entries=0,
                settled_batches=0,
                settled_batch_turns=0,
                recovered_session_claims=0,
                hit_batch_limit=False,
            ),
        ]
    )
    bq_outcomes = iter(
        [
            SimpleNamespace(status="completed", scanned=5, exported=5, deferred=0, failed=0),
            SimpleNamespace(status="completed", scanned=50, exported=40, deferred=0, failed=0),
        ]
    )

    async def _fake_reconcile_chain(shard_id):
        return next(reconcile_outcomes)

    monkeypatch.setattr(routes_events.BILLING_RECONCILIATION_SERVICE, "reconcile_expired", _fake_reconcile_chain)
    monkeypatch.setattr(routes_events.BIGQUERY_USAGE_EXPORT_SERVICE, "export_shard_sync", lambda _s: next(bq_outcomes))

    r1 = client.post(
        "/internal/billing/reconcile",
        headers=headers,
        json={"shard_id": 2, "hop": 0, "chain_id": "c-bill"},
    )
    assert r1.status_code == 200
    assert r1.json()["continuation_enqueued"] is True
    assert enqueued_tasks[-1]["payload"] == {"shard_id": 2, "hop": 1, "chain_id": "c-bill"}

    r2 = client.post(
        "/internal/billing/reconcile",
        headers=headers,
        json={"shard_id": 2, "hop": 1, "chain_id": "c-bill"},
    )
    assert r2.status_code == 200
    assert r2.json()["continuation_enqueued"] is True
    assert enqueued_tasks[-1]["payload"] == {"shard_id": 2, "hop": 2, "chain_id": "c-bill"}


def test_materialize_shard_keyset_continuation_chaining_and_enqueue_failure(
    monkeypatch, request
) -> None:
    monkeypatch.setenv("WORKER_REQUIRE_EVENTARC_AUTH", "true")
    monkeypatch.setenv("WORKER_EVENTARC_AUDIENCE", "https://worker.example.run")
    monkeypatch.setenv(
        "WORKER_EVENTARC_ALLOWED_SERVICE_ACCOUNT",
        "eventarc-sa@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv(
        "WORKER_INTERNAL_ALLOWED_SERVICE_ACCOUNTS",
        "reconciler@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_TASK_QUEUE", "worker-openai-cost-tasks")
    monkeypatch.setenv(
        "OPENAI_COST_RECONCILIATION_TASK_SERVICE_ACCOUNT",
        "reconciler@proj-test.iam.gserviceaccount.com",
    )
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "3")
    monkeypatch.setenv("WORKER_TASK_CHAIN_MAX_HOPS", "2")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    monkeypatch.setattr(
        worker_auth.id_token,
        "verify_oauth2_token",
        lambda _token, _req, _aud: {"email": "reconciler@proj-test.iam.gserviceaccount.com"},
    )

    enqueued_tasks = []
    fail_enqueue = False

    class FakeDispatcher:
        def __init__(self, **_kwargs):
            self.enabled = True

        def create_http_task(self, **kwargs):
            if fail_enqueue:
                raise RuntimeError("transient cloud tasks outage")
            enqueued_tasks.append(kwargs)
            return {"name": kwargs.get("task_id", "task-1")}

    monkeypatch.setattr(routes_events, "CloudTasksDispatcher", FakeDispatcher)
    observed_calls = []

    async def _fake_materialize_shard(**kwargs):
        observed_calls.append(kwargs)
        seg = kwargs.get("segment", 0)
        hop = kwargs.get("hop", 0)
        if seg == 0 and hop == 0:
            return {
                "manifest_id": "2026-11-29_abc",
                "generation": kwargs["generation"],
                "shard_id": kwargs["shard_id"],
                "segment": 0,
                "hop": 0,
                "status": "materializing",
                "has_more": True,
                "next_cursor": "cust-002",
                "materialized_customer_count": 2,
                "queued_customer_count": 2,
                "manifest_ready": False,
                "manifest_queued_customer_count": 0,
            }
        if seg == 0 and hop == 2 or seg >= 99:
            return {
                "manifest_id": "2026-11-29_abc",
                "generation": kwargs["generation"],
                "shard_id": kwargs["shard_id"],
                "segment": seg,
                "hop": hop,
                "status": "materializing",
                "has_more": True,
                "next_cursor": "cust-006",
                "materialized_customer_count": 2,
                "queued_customer_count": 2,
                "manifest_ready": False,
                "manifest_queued_customer_count": 0,
            }
        return {
            "manifest_id": "2026-11-29_abc",
            "generation": kwargs["generation"],
            "shard_id": kwargs["shard_id"],
            "segment": seg,
            "hop": hop,
            "status": "ready",
            "has_more": False,
            "next_cursor": None,
            "materialized_customer_count": 5,
            "queued_customer_count": 5,
            "manifest_ready": True,
            "manifest_queued_customer_count": 5,
        }

    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "materialize_shard",
        _fake_materialize_shard,
    )

    headers = {
        "Authorization": "Bearer fake-oidc",
        "Host": "worker.example.run",
        "X-Forwarded-Proto": "https",
    }

    # Chunk (segment=0, hop=0) enqueues continuation (segment=0, hop=1) with keyset cursor.
    c0 = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={"cost_day": "2026-11-29", "generation": "gen-chunk", "shard_id": 1, "chunk_size": 2},
    )
    assert c0.status_code == 200
    body0 = c0.json()
    assert body0["status"] == "materializing"
    assert body0["continuation_enqueued"] is True
    assert body0["drain_tasks_enqueued"] == 0
    assert observed_calls[0]["chunk_size"] == 2
    assert enqueued_tasks[0]["target_url"] == "https://worker.example.run/internal/billing/reconcile-openai-costs/materialize-shard"
    assert enqueued_tasks[0]["payload"] == {
        "cost_day": "2026-11-29",
        "generation": "gen-chunk",
        "shard_id": 1,
        "after_billing_subject_id": "cust-002",
        "segment": 0,
        "hop": 1,
        "chain_id": "shard_gen-chunk_001",
        "chunk_size": 2,
    }

    # Continuation enqueue failure must fail with HTTP 500 so Cloud Tasks retries cleanly.
    enqueued_tasks.clear()
    fail_enqueue = True
    c0_err = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={"cost_day": "2026-11-29", "generation": "gen-chunk", "shard_id": 1, "chunk_size": 2},
    )
    assert c0_err.status_code == 500

    # At hop == max_hops (2), chunk_size stays strictly bounded and rolls over to segment=1, hop=0.
    fail_enqueue = False
    observed_calls.clear()
    enqueued_tasks.clear()
    c_rollover = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={
            "cost_day": "2026-11-29",
            "generation": "gen-chunk",
            "shard_id": 1,
            "after_billing_subject_id": "cust-004",
            "segment": 0,
            "hop": 2,
            "chunk_size": 2,
        },
    )
    assert c_rollover.status_code == 200
    assert observed_calls[0]["chunk_size"] == 2
    assert observed_calls[0]["after_billing_subject_id"] == "cust-004"
    assert c_rollover.json()["continuation_enqueued"] is True
    assert c_rollover.json()["drain_tasks_enqueued"] == 0
    assert enqueued_tasks[0]["payload"] == {
        "cost_day": "2026-11-29",
        "generation": "gen-chunk",
        "shard_id": 1,
        "after_billing_subject_id": "cust-006",
        "segment": 1,
        "hop": 0,
        "chain_id": "shard_gen-chunk_001",
        "chunk_size": 2,
    }

    # Segment 1 hop 0 completes the shard and enqueues wallet adjustment drains.
    observed_calls.clear()
    enqueued_tasks.clear()
    c_done = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={
            "cost_day": "2026-11-29",
            "generation": "gen-chunk",
            "shard_id": 1,
            "after_billing_subject_id": "cust-006",
            "segment": 1,
            "hop": 0,
            "chunk_size": 2,
        },
    )
    assert c_done.status_code == 200
    assert observed_calls[0]["segment"] == 1
    assert observed_calls[0]["chunk_size"] == 2
    assert c_done.json()["continuation_enqueued"] is False
    assert c_done.json()["drain_tasks_enqueued"] == 3

    # Exceeding _MAX_MATERIALIZATION_SEGMENTS fails closed with 500 instead of running unboundedly.
    c_seg_cap = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={
            "cost_day": "2026-11-29",
            "generation": "gen-chunk",
            "shard_id": 1,
            "after_billing_subject_id": "cust-004",
            "segment": 99,
            "hop": 2,
            "chunk_size": 2,
        },
    )
    assert c_seg_cap.status_code == 500

    # BigQuery mode must fail closed instead of falling back to an unchunked full-shard run
    # when WORKER_TASK_CHAIN_MAX_HOPS=0 or Cloud Tasks dispatcher is unavailable.
    observed_calls.clear()
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("WORKER_TASK_CHAIN_MAX_HOPS", "0")
    get_settings.cache_clear()
    c_zero_hops = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={
            "cost_day": "2026-11-29",
            "generation": "gen-chunk",
            "shard_id": 1,
        },
    )
    assert c_zero_hops.status_code == 500
    assert observed_calls == []

    monkeypatch.setenv("WORKER_TASK_CHAIN_MAX_HOPS", "2")
    monkeypatch.delenv("OPENAI_COST_RECONCILIATION_TASK_QUEUE", raising=False)
    get_settings.cache_clear()
    c_no_dispatcher = client.post(
        "/internal/billing/reconcile-openai-costs/materialize-shard",
        headers=headers,
        json={
            "cost_day": "2026-11-29",
            "generation": "gen-chunk",
            "shard_id": 1,
        },
    )
    assert c_no_dispatcher.status_code == 500
    assert observed_calls == []

    # Coordinator and /day stages must also fail closed when BigQuery allocation is enabled
    # instead of falling back to synchronous inline allocate_day() when chaining is disabled.
    sync_fallback_calls: list[str] = []

    async def _unexpected_sync_reconcile(*_args, **_kwargs):
        sync_fallback_calls.append("reconcile")
        raise AssertionError("synchronous reconcile() fallback should not run in BigQuery allocation mode")

    async def _unexpected_day_reconcile(*_args, **_kwargs):
        sync_fallback_calls.append("reconcile_day")
        raise AssertionError("day stage should fail closed when chaining is disabled")

    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "reconcile",
        _unexpected_sync_reconcile,
    )
    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "reconcile_day",
        _unexpected_day_reconcile,
    )
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("WORKER_TASK_CHAIN_MAX_HOPS", "2")
    monkeypatch.delenv("OPENAI_COST_RECONCILIATION_TASK_QUEUE", raising=False)
    get_settings.cache_clear()
    c_coord_no_dispatcher = client.post(
        "/internal/billing/reconcile-openai-costs",
        headers=headers,
    )
    assert c_coord_no_dispatcher.status_code == 500
    c_day_no_dispatcher = client.post(
        "/internal/billing/reconcile-openai-costs/day",
        headers=headers,
        json={"cost_day": "2026-11-29"},
    )
    assert c_day_no_dispatcher.status_code == 500

    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_TASK_QUEUE", "worker-openai-cost-tasks")
    monkeypatch.setenv("WORKER_TASK_CHAIN_MAX_HOPS", "0")
    get_settings.cache_clear()
    c_coord_zero_hops = client.post(
        "/internal/billing/reconcile-openai-costs",
        headers=headers,
    )
    assert c_coord_zero_hops.status_code == 500
    c_day_zero_hops = client.post(
        "/internal/billing/reconcile-openai-costs/day",
        headers=headers,
        json={"cost_day": "2026-11-29"},
    )
    assert c_day_zero_hops.status_code == 500
    assert sync_fallback_calls == []

    # Reconciliation-only mode (allocation disabled) matches Terraform's precondition and allows
    # zero-hop runs on coordinator and /day because allocation sharding does not execute.
    async def _ok_sync_dispatch(*, task_dispatcher, worker_base_url):
        assert task_dispatcher is not None and worker_base_url == "https://worker.example.run"
        return {
            "status": "dispatched",
            "total_bucket_days": 1,
            "dispatched_days": 1,
            "skipped_clean_days": 0,
            "dispatched_cost_days": ["2026-11-29"],
        }

    async def _ok_day_reconcile(*, cost_day, **_kwargs):
        return {
            "status": "completed",
            "cost_day": cost_day.isoformat(),
            "skipped_clean_day": False,
            "allocation_source_status": "ready",
            "customer_attribution_status": "disabled",
            "materialization_tasks_enqueued": 0,
        }

    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "false")
    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "dispatch_reconcile_days",
        _ok_sync_dispatch,
    )
    monkeypatch.setattr(
        routes_events.OPENAI_COST_RECONCILIATION_SERVICE,
        "reconcile_day",
        _ok_day_reconcile,
    )
    get_settings.cache_clear()
    c_recon_only_coord = client.post(
        "/internal/billing/reconcile-openai-costs",
        headers=headers,
    )
    assert c_recon_only_coord.status_code == 200
    c_recon_only_day = client.post(
        "/internal/billing/reconcile-openai-costs/day",
        headers=headers,
        json={"cost_day": "2026-11-29"},
    )
    assert c_recon_only_day.status_code == 200


