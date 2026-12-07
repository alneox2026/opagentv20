from datetime import datetime, timezone

import httpx
import pytest

from services.agent_persistence_worker_v3.app.core.config import get_settings
from services.agent_persistence_worker_v3.app.core.errors import RetryableWorkerError
from services.agent_persistence_worker_v3.app.services import openai_cost_reconciliation as reconciliation_module
from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
    OpenAICostReconciliationService,
    _new_usage_customer,
    _normalize_cost_row,
    _provider_call_quantity,
)


class Snapshot:
    def __init__(self, data, doc_id=""):
        self.id = doc_id
        self.data = data
        self.exists = data is not None

    def to_dict(self):
        return dict(self.data) if self.data is not None else None


class Query:
    def __init__(self, collection):
        self.collection = collection
        self.filters = []

    def where(self, field=None, op=None, bound=None, filter=None):
        if filter is not None:
            field, op, bound = filter.field_path, filter.op_string, filter.value
        self.filters.append((field, op, bound))
        return self

    def limit(self, _count):
        return self

    def stream(self):
        result = []
        for data in self.collection.entries():
            if not self.filters:
                result.append(Snapshot(data))
                continue
            if all(
                (
                    (op == "==" and data.get(field) == bound)
                    or (
                        (value := data.get(field)) is not None
                        and ((op == ">=" and value >= bound) or (op == "<" and value < bound))
                    )
                )
                for field, op, bound in self.filters
            ):
                result.append(Snapshot(data))
        return result


class Document:
    def __init__(self, collection, document_id):
        self._collection = collection
        self.document_id = document_id
        self.key = f"{collection.name}/{document_id}"
        self.path = self.key

    def get(self):
        return Snapshot(self._collection.client.documents.get(self.key))

    def set(self, data, merge=False):
        if merge and self.key in self._collection.client.documents:
            self._collection.client.documents[self.key].update(data)
        else:
            self._collection.client.documents[self.key] = dict(data)

    def update(self, data):
        self._collection.client.documents.setdefault(self.key, {}).update(data)

    def collection_ref(self, name):
        return Collection(self._collection.client, f"{self.path}/{name}")

    def collection(self, name):
        return self.collection_ref(name)


class Collection:
    def __init__(self, client, name):
        self.client = client
        self.name = name

    def where(self, *args):
        return Query(self).where(*args)

    def entries(self):
        if self.name == "agent_threads_v3":
            return self.client.thread_entries
        if self.name == get_settings().openai_cost_review_cases_collection:
            prefix = f"{self.name}/"
            return [
                dict(doc)
                for key, doc in self.client.documents.items()
                if key.startswith(prefix) and "/" not in key[len(prefix) :]
            ]
        return self.client.entries

    def stream(self):
        return Query(self).stream()

    def document(self, document_id):
        return Document(self, document_id)


class Firestore:
    def __init__(self):
        self.entries = []
        self.thread_entries = []
        self.documents = {}

    def collection(self, name):
        return Collection(self, name)

    def transaction(self, max_attempts=5):
        return FakeTransaction(self, max_attempts=max_attempts)


class FakeTransaction:
    def __init__(self, client, max_attempts=5):
        self.client = client
        self._read_only = False
        self._max_attempts = max_attempts
        self._id = "fake-transaction"

    def _clean_up(self):
        return None

    def _begin(self, retry_id=None):
        if retry_id is not None:
            self._id = retry_id
        return None

    def _commit(self):
        return None

    def _rollback(self):
        return None

    def get(self, reference):
        return reference.get()

    def set(self, reference, data, merge=False):
        reference.set(data, merge=merge)

    def create(self, reference, data):
        if reference.key in self.client.documents:
            raise AssertionError(f"Duplicate fake Firestore create: {reference.path}")
        reference.set(data)

    def update(self, reference, data):
        reference.update(data)


def test_daily_import_records_only_returned_provider_buckets_when_allocation_is_disabled(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS", "7")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_dedicated")
    monkeypatch.setenv("OPENAI_ADMIN_API_KEY", "admin-secret")
    get_settings.cache_clear()
    expected_start = int(datetime(2026, 10, 22, tzinfo=timezone.utc).timestamp())
    day_start = int(datetime(2026, 10, 28, tzinfo=timezone.utc).timestamp())
    requests = []

    def handler(request):
        requests.append(request)
        assert request.headers["Authorization"] == "Bearer admin-secret"
        assert request.url.params.get("project_ids") == "proj_dedicated"
        assert request.url.params.get_list("group_by") == ["project_id", "api_source", "line_item"]
        assert int(request.url.params["start_time"]) == expected_start
        return httpx.Response(
            200,
            json={
                "object": "page",
                "has_more": False,
                "data": [
                    {
                        "object": "bucket",
                        "start_time": day_start,
                        "end_time": day_start + 86400,
                        "results": [
                            {
                                "amount": {"value": 0.07, "currency": "usd"},
                                "project_id": "proj_dedicated",
                                "api_source": "agents_api",
                                "line_item": "gpt-6-luna input tokens",
                                "quantity": 10000,
                                "quantity_unit": "tokens",
                            },
                            {
                                "amount": {"value": 0.02, "currency": "usd"},
                                "project_id": "proj_dedicated",
                                "api_source": "agents_api",
                                "line_item": "container usage, 4gb",
                                "quantity": 30,
                                "quantity_unit": "duration_minutes",
                            },
                            {
                                "amount": {"value": 0.01, "currency": "usd"},
                                "project_id": "proj_dedicated",
                                "api_source": "unlabeled",
                                "line_item": "unknown",
                            },
                        ],
                    }
                ],
            },
        )

    firestore = Firestore()
    firestore.entries.append(
        {
            "turn_id": "turn-1",
            "created_at": datetime(2026, 10, 28, 12, tzinfo=timezone.utc),
            "estimated_cost_usd_nanos": 50_000_000,
        }
    )
    service = OpenAICostReconciliationService(
        firestore_client_factory=lambda: firestore,
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        now=lambda: datetime(2026, 10, 29, 4, tzinfo=timezone.utc),
    )

    result = service.reconcile_sync()

    assert len(requests) == 1
    assert result.status == "completed"
    # Do not synthesize zero-cost buckets for days the Costs API omitted.
    assert result.reconciled_days == 1
    assert result.provider_cost_usd == 0.10
    assert result.agents_api_cost_usd == 0.09
    assert result.local_estimate_usd == 0.05
    stored = next(
        data
        for data in firestore.documents.values()
        if data.get("source") == "organization_costs_api"
    )
    assert stored["provider_actual_cost_usd"] == 0.10
    assert stored["agents_api_actual_cost_usd"] == 0.09
    assert stored["agents_api_minus_local_model_estimate_usd"] == 0.04
    assert stored["customer_attribution_status"] == "aggregate_only_allocation_disabled"
    assert stored["wallet_adjustment_status"] == "disabled"
    assert stored["allocation_source_status"] == "allocation_disabled"
    get_settings.cache_clear()


def test_daily_import_fails_loudly_without_admin_key(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test")
    monkeypatch.delenv("OPENAI_ADMIN_API_KEY", raising=False)
    get_settings.cache_clear()

    try:
        OpenAICostReconciliationService().reconcile_sync()
    except RetryableWorkerError as exc:
        assert "OPENAI_ADMIN_API_KEY" in str(exc)
    else:
        raise AssertionError("Missing admin key should fail the enabled scheduled reconciliation.")
    get_settings.cache_clear()


def test_cost_reconciliation_rejects_project_display_name_as_api_filter(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "ceosystem1")
    monkeypatch.setenv("OPENAI_ADMIN_API_KEY", "admin-secret")
    get_settings.cache_clear()

    try:
        OpenAICostReconciliationService().reconcile_sync()
    except RetryableWorkerError as exc:
        assert "OPENAI_PROJECT_ID" in str(exc)
        assert "proj_" in str(exc)
    else:
        raise AssertionError("The project display name must not be sent as a Costs API project ID.")
    get_settings.cache_clear()


def test_cost_import_fails_closed_on_malformed_rows():
    with pytest.raises(RetryableWorkerError, match="without a project ID"):
        _normalize_cost_row({"amount": {"value": "0.01", "currency": "usd"}})
    with pytest.raises(RetryableWorkerError, match="valid amount"):
        _normalize_cost_row(
            {
                "amount": {"value": "not-a-number", "currency": "usd"},
                "project_id": "proj_test",
            }
        )


def test_web_search_quantity_preserves_provider_unit_and_marks_inferred_calls():
    row = _normalize_cost_row(
        {
            "amount": {"value": "0.03", "currency": "usd"},
            "project_id": "proj_test",
            "api_source": "agents_api",
            "line_item": "web search tool calls",
            "quantity": 3,
            "quantity_unit": "tokens",
        }
    )

    assert row["quantity"] == 3
    assert row["provider_quantity"] == 3
    assert row["provider_quantity_unit"] == "tokens"
    assert row["quantity_unit"] == "tokens"
    assert row["semantic_quantity_unit"] == "calls"
    assert row["semantic_quantity_unit_source"] == "middleware_inferred_from_line_item"


@pytest.mark.parametrize(
    ("quantity", "amount_usd"),
    [(4, "0.04"), (3, "0.03")],
    ids=["observed-export-2026-11-12", "observed-export-2026-11-15"],
)
def test_observed_web_search_exports_keep_provider_quantity_and_infer_call_semantics(
    quantity, amount_usd
):
    row = _normalize_cost_row(
        {
            "amount": {"value": amount_usd, "currency": "usd"},
            "project_id": "proj_test",
            "api_source": "agents_api",
            "line_item": "web search tool calls",
            "quantity": quantity,
            "quantity_unit": "tokens",
        }
    )

    assert row["quantity"] == quantity
    assert row["quantity_unit"] == "tokens"
    assert row["provider_quantity"] == quantity
    assert row["provider_quantity_unit"] == "tokens"
    assert row["semantic_quantity_unit"] == "calls"
    assert row["semantic_quantity_unit_source"] == "middleware_inferred_from_line_item"
    assert _provider_call_quantity(row) == quantity


def test_cost_import_rejects_rows_outside_the_dedicated_project(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_expected")
    get_settings.cache_clear()
    day_start = int(datetime(2026, 10, 28, tzinfo=timezone.utc).timestamp())
    response = {
        "object": "page",
        "has_more": False,
        "data": [
            {
                "start_time": day_start,
                "end_time": day_start + 86400,
                "results": [
                    {
                        "amount": {"value": 0.01, "currency": "usd"},
                        "project_id": "proj_other",
                        "api_source": "agents_api",
                        "line_item": "gpt-6-luna input tokens",
                    }
                ],
            }
        ],
    }
    client = httpx.Client(
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json=response))
    )
    service = OpenAICostReconciliationService(http_client=client)

    with pytest.raises(RetryableWorkerError, match="outside the configured project filter"):
        service._fetch_buckets(
            client,
            "admin-secret",
            datetime.fromtimestamp(day_start, tz=timezone.utc),
            datetime.fromtimestamp(day_start + 86400, tz=timezone.utc),
        )
    client.close()
    get_settings.cache_clear()


def test_one_unresolved_category_does_not_hide_verified_categories():
    user = _new_usage_customer("owner-a")
    user["models"]["gpt-6-luna"] = {
        "input_uncached_tokens": 100,
        "input_cached_tokens": 0,
        "input_cache_write_tokens": 0,
        "input_tokens": 100,
        "output_tokens": 0,
        "estimated_cost_nanos": 100,
    }
    user["web_search_calls"] = 1
    user["hosted_container_sessions_by_size"]["medium"].add("session-a")
    user["hosted_container_session_evidence_by_size"]["medium"]["session-a"] = {
        "session_id": "session-a",
        "billing_subject_id": "customer-a",
        "owner_uid": "owner-a",
        "environment_type": "openai_hosted",
        "container_size": "medium",
        "session_created_at": datetime(2026, 10, 28, tzinfo=timezone.utc),
        "active_day": "2026-10-28",
        "activity_basis": ["turn_in_cost_day"],
        "duration_weight_ms": 1000,
        "duration_weight_complete": True,
        "duration_weight_source": "openai_turn_started_at_completed_at",
        "duration_weight_resolution_ms": 1000,
    }
    user["hosted_container_duration_weights_by_size"]["medium"]["session-a"] = 1000
    rows = [
        _normalize_cost_row(
            {
                "amount": {"value": "0.00000020", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna input tokens",
                "quantity": 100,
                "quantity_unit": "tokens",
            }
        ),
        _normalize_cost_row(
            {
                "amount": {"value": "0.00000010", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "web search tool calls",
                "quantity": 2,
                "quantity_unit": "tokens",
            }
        ),
        _normalize_cost_row(
            {
                "amount": {"value": "0.00000030", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "container usage, 4gb",
                "quantity": 1,
                "quantity_unit": "duration_minutes",
            }
        ),
    ]

    allocations, _, unallocated, _, _, _, _, components = (
        OpenAICostReconciliationService._allocate_cost_rows_detailed(
            rows, {"customer-a": user}
        )
    )

    assert components["input_uncached_tokens|gpt-6-luna"]["status"] == "verified"
    assert components["web_search_calls"]["status"] == "unresolved"
    assert "web_search_quantity_mismatch" in components["web_search_calls"]["issues"]
    assert components["hosted_container_sessions|medium"]["status"] == "verified"
    assert allocations == {"customer-a": 500}
    assert unallocated == 100


@pytest.mark.parametrize(
    "bucket_case", ["missing_results", "missing_end", "out_of_range", "end_out_of_range"]
)
def test_cost_import_rejects_malformed_or_out_of_range_buckets(monkeypatch, bucket_case):
    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test")
    get_settings.cache_clear()
    day_start = int(datetime(2026, 10, 28, tzinfo=timezone.utc).timestamp())
    buckets = {
        "missing_results": {"start_time": day_start, "end_time": day_start + 86400},
        "missing_end": {"start_time": day_start, "results": []},
        "out_of_range": {
            "start_time": day_start + 86400,
            "end_time": day_start + 2 * 86400,
            "results": [],
        },
        "end_out_of_range": {
            "start_time": day_start,
            "end_time": day_start + 2 * 86400,
            "results": [],
        },
    }
    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200,
                json={"object": "page", "has_more": False, "data": [buckets[bucket_case]]},
            )
        )
    )
    service = OpenAICostReconciliationService(http_client=client)

    with pytest.raises(RetryableWorkerError, match="malformed cost bucket|invalid timestamps"):
        service._fetch_buckets(
            client,
            "admin-secret",
            datetime.fromtimestamp(day_start, tz=timezone.utc),
            datetime.fromtimestamp(day_start + 86400, tz=timezone.utc),
        )
    client.close()
    get_settings.cache_clear()


@pytest.mark.parametrize(
    ("usage_status", "expected"),
    [("pending", "pending_provider_usage"), ("manual_review", "manual_review_provider_usage")],
)
def test_daily_cost_allocation_waits_for_provider_usage_state(
    monkeypatch, usage_status, expected
):
    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_test")
    get_settings.cache_clear()
    firestore = Firestore()
    firestore.entries.append(
        {
            "turn_id": "turn-1",
            "uid": "owner-1",
            "owner_uid": "owner-1",
            "billing_subject_id": "customer-1",
            "created_at": datetime(2026, 10, 28, 12, tzinfo=timezone.utc),
            "pricing_model": "gpt-6-luna",
            "billable_tokens": {
                "input_uncached": 10,
                "input_cached": 0,
                "input_cache_write": 0,
                "output_including_reasoning": 1,
            },
            "estimated_cost_usd_nanos": 10,
            "billing_assessed_cost_nanos": 10,
            "usage_reconciliation_status": usage_status,
            "status": "late_settled",
        }
    )
    service = OpenAICostReconciliationService(firestore_client_factory=lambda: firestore)

    _, _, source_status = service._billing_usage_for_day(
        firestore,
        datetime(2026, 10, 28, tzinfo=timezone.utc),
        datetime(2026, 10, 29, tzinfo=timezone.utc),
    )

    assert source_status == expected
    get_settings.cache_clear()


def test_daily_allocation_queues_verified_shares_and_holds_pending_customer(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS", "0")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_dedicated")
    monkeypatch.setenv("OPENAI_PROJECT_NAME", "ceosystem1")
    monkeypatch.setenv("OPENAI_COST_PROJECT_EXCLUSIVE", "true")
    monkeypatch.setenv("OPENAI_ADMIN_API_KEY", "admin-secret")
    get_settings.cache_clear()
    day_start = int(datetime(2026, 10, 28, tzinfo=timezone.utc).timestamp())
    materialized = {}

    def handler(request):
        return httpx.Response(
            200,
            json={
                "object": "page",
                "has_more": False,
                "data": [
                    {
                        "start_time": day_start,
                        "end_time": day_start + 86400,
                        "results": [
                            {
                                "amount": {"value": "0.00000020", "currency": "usd"},
                                "project_id": "proj_dedicated",
                                "api_source": "agents_api",
                                "line_item": "gpt-6-luna input tokens",
                                "quantity": 400,
                                "quantity_unit": "tokens",
                            },
                            {
                                "amount": {"value": "0.00000010", "currency": "usd"},
                                "project_id": "proj_dedicated",
                                "api_source": "agents_api",
                                "line_item": "web search tool calls",
                                "quantity": 4,
                                "quantity_unit": "tokens",
                            },
                            {
                                "amount": {"value": "0.00000020", "currency": "usd"},
                                "project_id": "proj_dedicated",
                                "api_source": "agents_api",
                                "line_item": "container usage, 4gb",
                                "quantity": 0.5,
                                "quantity_unit": "duration_minutes",
                            },
                                {
                                    "amount": {"value": "0.00000002", "currency": "usd"},
                                    "project_id": "proj_dedicated",
                                    "api_source": "agents_api",
                                    "line_item": "unrecognized provider charge",
                                    "quantity": 1,
                                    "quantity_unit": "unit",
                                },
                        ],
                    }
                ],
            },
        )

    class AdjustmentWorkQueue:
        def __init__(self, **_kwargs):
            pass

        def materialize_day(self, **kwargs):
            materialized.update(kwargs)
            component_counts = {}
            for customer_components in kwargs["settlements_by_customer"].values():
                for component in customer_components:
                    component_counts[component] = component_counts.get(component, 0) + 1
            return {
                "status": "ready",
                "materialized_customer_count": len(kwargs["settlements_by_customer"]),
                "queued_customer_count": len(kwargs["settlements_by_customer"]),
                "queued_component_customer_counts": component_counts,
                "denominator_count": 3,
                "shard_count": 4,
            }

    monkeypatch.setattr(
        reconciliation_module, "OpenAICostAdjustmentWorkQueue", AdjustmentWorkQueue
    )

    firestore = Firestore()
    created_at = datetime(2026, 10, 28, 12, tzinfo=timezone.utc)
    firestore.entries.extend(
        [
            {
                "turn_id": "turn-a",
                "session_id": "session-a",
                "uid": "owner-a",
                "billing_subject_id": "customer-a",
                "created_at": created_at,
                "pricing_model": "gpt-6-luna",
                "billable_tokens": {
                    "input_uncached": 100,
                    "input_cached": 0,
                    "input_cache_write": 0,
                    "output_including_reasoning": 0,
                },
                "estimated_cost_usd_nanos": 100,
                    "usage": {
                        "estimated_cost_complete": True,
                        "estimated_cost_breakdown_usd": {
                            "input_uncached": 0.0000001,
                            "input_cached": 0,
                            "input_cache_write": 0,
                            "output_including_reasoning": 0,
                        },
                        "provider_resource_usage": {
                            "web_search_calls": 3,
                            "container_tool_calls": 1,
                            "attribution_complete": True,
                            "openai_root_agent_turn_duration_ms": 1000,
                            "openai_root_agent_turn_count": 1,
                            "openai_root_agent_turn_duration_complete": True,
                            "openai_root_agent_turn_duration_source": "openai_turn_started_at_completed_at",
                            "openai_root_agent_turn_duration_resolution_ms": 1000,
                        },
                    },
                "status": "settled",
                "billing_assessed_cost_nanos": 100,
                "billing_model": "gpt-6-luna",
                "billing_estimated_cost_breakdown_usd": {
                    "input_uncached": 0.0000001,
                    "input_cached": 0,
                    "input_cache_write": 0,
                    "output_including_reasoning": 0,
                },
                "owner_uid": "owner-a",
            },
            {
                "turn_id": "turn-b",
                "session_id": "session-b1",
                "uid": "owner-b",
                "billing_subject_id": "customer-b",
                "created_at": created_at,
                "pricing_model": "gpt-6-luna",
                "billable_tokens": {
                    "input_uncached": 300,
                    "input_cached": 0,
                    "input_cache_write": 0,
                    "output_including_reasoning": 0,
                },
                "estimated_cost_usd_nanos": 200,
                    "usage": {
                        "estimated_cost_complete": True,
                        "estimated_cost_breakdown_usd": {
                            "input_uncached": 0.0000002,
                            "input_cached": 0,
                            "input_cache_write": 0,
                            "output_including_reasoning": 0,
                        },
                        "provider_resource_usage": {
                            "web_search_calls": 1,
                            "container_tool_calls": 3,
                            "attribution_complete": True,
                            "openai_root_agent_turn_duration_ms": 3000,
                            "openai_root_agent_turn_count": 1,
                            "openai_root_agent_turn_duration_complete": True,
                            "openai_root_agent_turn_duration_source": "openai_turn_started_at_completed_at",
                            "openai_root_agent_turn_duration_resolution_ms": 1000,
                        },
                    },
                    "status": "batch_pending",
                    "estimated_cost_nanos": 200,
                    "billing_model": "gpt-6-luna",
                    "billing_estimated_cost_breakdown_usd": {
                        "input_uncached": 0.0000002,
                        "input_cached": 0,
                        "input_cache_write": 0,
                        "output_including_reasoning": 0,
                    },
                "owner_uid": "owner-b",
            },
        ]
    )
    for subject, owner, session_id in (
        ("customer-a", "owner-a", "session-a"),
        ("customer-b", "owner-b", "session-b1"),
    ):
        firestore.thread_entries.append(
            {
                "thread_id": f"thread-{session_id}",
                "session_id": session_id,
                "uid": owner,
                "billing_subject_id": subject,
                "openai_environment_type": "openai_hosted",
                "openai_container_size": "medium",
                "openai_session_created_at": created_at,
                "openai_session_attribution_version": 1,
                "last_message_at": created_at,
            }
        )
    service = OpenAICostReconciliationService(
        firestore_client_factory=lambda: firestore,
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        now=lambda: datetime(2026, 10, 29, 4, tzinfo=timezone.utc),
    )

    result = service.reconcile_sync()

    assert result.reconciled_days == 1
    stored = next(
        data
        for data in firestore.documents.values()
        if data.get("source") == "organization_costs_api"
    )
    assert stored["web_search_allocation"]["status"] == "matched"
    assert stored["wallet_adjustment_status"] == "partially_queued_pending_review"
    customer_a_components = materialized["settlements_by_customer"]["customer-a"]
    customer_b_components = materialized["settlements_by_customer"]["customer-b"]
    assert sum(
        item["provider_actual_cost_nanos"] for item in customer_a_components.values()
    ) == 175
    assert sum(
        item["provisional_assessed_cost_nanos"] for item in customer_a_components.values()
    ) == 100
    assert sum(
        item["provider_actual_cost_nanos"] for item in customer_b_components.values()
    ) == 175
    assert sum(
        item["provisional_assessed_cost_nanos"] for item in customer_b_components.values()
    ) == 0
    assert "input_uncached_tokens|gpt-6-luna" in customer_a_components
    assert "input_uncached_tokens|gpt-6-luna" not in customer_b_components
    assert "web_search_calls" in customer_b_components
    assert "hosted_container_sessions|medium" in customer_b_components
    assert stored["project_name"] == "ceosystem1"
    assert stored["allocation_policy_version"] == "openai-provider-cost-allocation-v11-root-turn-duration-proxy"
    assert stored["allocated_cost_nanos"] == 500
    assert stored["unallocated_cost_nanos"] == 20
    assert stored["wallet_adjustment_status"] == "partially_queued_pending_review"
    assert stored["wallet_adjustments"]["applied_component_count"] == 0
    assert stored["wallet_adjustments"]["queued_component_count"] == 3
    assert stored["wallet_adjustments"]["unallocated_cost_nanos"] == 20
    assert stored["wallet_adjustments"]["allocated_cost_nanos_held"] == 150
    assert stored["web_search_allocation"]["status"] == "matched"
    assert stored["web_search_allocation"]["local_completed_call_count"] == 4
    assert stored["web_search_allocation"]["source_checks"][0]["provider_quantity_total"] == 4
    search_row = next(
        row for row in stored["line_items"] if row["line_item"] == "web search tool calls"
    )
    assert search_row["quantity"] == 4
    assert search_row["quantity_unit"] == "tokens"
    assert search_row["provider_quantity"] == 4
    assert search_row["provider_quantity_unit"] == "tokens"
    assert search_row["semantic_quantity_unit_source"] == "middleware_inferred_from_line_item"
    search_evidence = next(
        evidence
        for evidence in stored["line_item_allocation_evidence"]
        if evidence["line_item"] == "web search tool calls"
    )
    assert search_evidence["allocation_basis"] == "completed_web_search_calls"
    assert search_evidence["customer_count"] == 2
    assert search_evidence["quantity_unit"] == "tokens"
    assert search_evidence["semantic_quantity_unit"] == "calls"
    get_settings.cache_clear()


def test_allocation_reconciles_unreported_cache_writes_split_by_costs_api(monkeypatch):
    from common.openai_usage_metadata import aggregate_turn_usage

    monkeypatch.setenv("DEPLOYMENT_ENVIRONMENT", "test")
    usage_a = aggregate_turn_usage(
        [{"input_tokens": 133000, "output_tokens": 800, "input_tokens_details": {"cached_tokens": 90000}}],
        model_name="gpt-6-luna",
        completed_turn_count=1,
        missing_usage_turn_count=0,
    )
    usage_b = aggregate_turn_usage(
        [{"input_tokens": 21779, "output_tokens": 248, "input_tokens_details": {"cached_tokens": 21643}}],
        model_name="gpt-6-luna",
        completed_turn_count=1,
        missing_usage_turn_count=0,
    )
    assert usage_a["estimated_cost_complete"] is False
    assert usage_b["estimated_cost_complete"] is False

    from common.openai_cost_allocation import is_turn_model_usage_attribution_complete

    assert is_turn_model_usage_attribution_complete({"pricing_model": "gpt-6-luna", "billable_tokens": usage_a["billable_tokens"], "usage": usage_a})

    user_a = _new_usage_customer("owner-a")
    user_a["models"]["gpt-6-luna"] = {
        "input_uncached_tokens": 43000,
        "input_cached_tokens": 90000,
        "input_cache_write_tokens": 0,
        "input_tokens": 133000,
        "output_tokens": 800,
        "estimated_cost_nanos": 5_600_000,
    }
    user_b = _new_usage_customer("owner-b")
    user_b["models"]["gpt-6-luna"] = {
        "input_uncached_tokens": 136,
        "input_cached_tokens": 21643,
        "input_cache_write_tokens": 0,
        "input_tokens": 21779,
        "output_tokens": 248,
        "estimated_cost_nanos": 354_030,
    }
    rows = [
        _normalize_cost_row(
            {
                "amount": {"value": "0E-6176", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna, cache writes - 12hr",
                "quantity": 0.0,
                "quantity_unit": "tokens",
            }
        ),
        _normalize_cost_row(
            {
                "amount": {"value": "0.00538825", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna, cache writes",
                "quantity": 43106.0,
                "quantity_unit": "tokens",
            }
        ),
        _normalize_cost_row(
            {
                "amount": {"value": "0.00111643", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna, cached input",
                "quantity": 111643.0,
                "quantity_unit": "tokens",
            }
        ),
        _normalize_cost_row(
            {
                "amount": {"value": "0.000003", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna, input",
                "quantity": 30.0,
                "quantity_unit": "tokens",
            }
        ),
        _normalize_cost_row(
            {
                "amount": {"value": "0.000524", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna, output",
                "quantity": 1048.0,
                "quantity_unit": "tokens",
            }
        ),
    ]

    allocations, fallbacks, unallocated, _, _, _, _, components = (
        OpenAICostReconciliationService._allocate_cost_rows_detailed(
            rows, {"customer-a": user_a, "customer-b": user_b}
        )
    )

    assert unallocated == 0
    assert fallbacks == {}
    assert sum(allocations.values()) == 7_031_680
    for key in (
        "input_uncached_tokens|gpt-6-luna",
        "input_cached_tokens|gpt-6-luna",
        "cache_write_proxy_tokens|gpt-6-luna",
        "output_tokens|gpt-6-luna",
    ):
        assert components[key]["status"] == "verified"

    # Conservation still fails closed if uncached + cache_write != local uncached total.
    user_b["models"]["gpt-6-luna"]["input_uncached_tokens"] += 1
    _, bad_fallbacks, bad_unallocated, _, _, _, _, bad_components = (
        OpenAICostReconciliationService._allocate_cost_rows_detailed(
            rows, {"customer-a": user_a, "customer-b": user_b}
        )
    )
    assert bad_unallocated == 3_000 + 5_388_250
    assert bad_fallbacks == {"provider_token_quantity_mismatch": 3}
    assert bad_components["input_uncached_tokens|gpt-6-luna"]["status"] == "unresolved"
    assert bad_components["cache_write_proxy_tokens|gpt-6-luna"]["status"] == "unresolved"

    # Reject the false-pass scenario where provider input alone equals local uncached
    # (43,136) while an additional cache-write row (43,106) is also reported and
    # local cache_write tokens are unreported (0).
    user_b["models"]["gpt-6-luna"]["input_uncached_tokens"] -= 1
    inflated_rows = list(rows)
    inflated_rows[3] = _normalize_cost_row(
        {
            "amount": {"value": "0.0043136", "currency": "usd"},
            "project_id": "proj_dedicated",
            "api_source": "agents_api",
            "line_item": "gpt-6-luna, input",
            "quantity": 43136.0,
            "quantity_unit": "tokens",
        }
    )
    _, dup_fallbacks, dup_unallocated, _, _, _, _, dup_components = (
        OpenAICostReconciliationService._allocate_cost_rows_detailed(
            inflated_rows, {"customer-a": user_a, "customer-b": user_b}
        )
    )
    assert dup_unallocated == 4_313_600 + 5_388_250
    assert dup_fallbacks == {"provider_token_quantity_mismatch": 3}
    assert dup_components["input_uncached_tokens|gpt-6-luna"]["status"] == "unresolved"
    assert dup_components["cache_write_proxy_tokens|gpt-6-luna"]["status"] == "unresolved"

    # Missing or invalid cache-write quantities fail closed as provider_token_quantity_invalid.
    for bad_qty, bad_unit in ((None, None), ("bad", "tokens"), (-5, "tokens")):
        invalid_cw_rows = [
            rows[2],  # cached input (111,643 -> verified)
            rows[4],  # output (1,048 -> verified)
            _normalize_cost_row(
                {
                    "amount": {"value": "0.00538825", "currency": "usd"},
                    "project_id": "proj_dedicated",
                    "api_source": "agents_api",
                    "line_item": "gpt-6-luna, cache writes",
                    "quantity": bad_qty,
                    "quantity_unit": bad_unit,
                }
            ),
            rows[3],  # input (30)
        ]
        cw_alloc, cw_fallbacks, cw_unallocated, _, _, _, _, cw_components = (
            OpenAICostReconciliationService._allocate_cost_rows_detailed(
                invalid_cw_rows, {"customer-a": user_a, "customer-b": user_b}
            )
        )
        assert cw_components["input_cached_tokens|gpt-6-luna"]["status"] == "verified"
        assert cw_components["output_tokens|gpt-6-luna"]["status"] == "verified"
        assert cw_components["cache_write_proxy_tokens|gpt-6-luna"]["status"] == "unresolved"
        assert "provider_token_quantity_invalid" in cw_components["cache_write_proxy_tokens|gpt-6-luna"]["issues"]
        assert cw_components["input_uncached_tokens|gpt-6-luna"]["status"] == "unresolved"
        assert sum(cw_alloc.values()) == 1_116_430 + 524_000
        assert cw_unallocated == 5_388_250 + 3_000
        assert cw_fallbacks["provider_token_quantity_invalid"] == 1
        assert cw_fallbacks["provider_token_quantity_mismatch"] == 1

    # When local turns explicitly report input_cache_write_tokens > 0, mismatched provider
    # cache-write quantities remain unallocated instead of being ignored.
    user_reported_cw = _new_usage_customer("owner-a")
    user_reported_cw["models"]["gpt-6-luna"] = {
        "input_uncached_tokens": 30,
        "input_cached_tokens": 0,
        "input_cache_write_tokens": 5_000,
        "input_tokens": 5_030,
        "output_tokens": 0,
        "estimated_cost_nanos": 10_000,
    }
    mismatch_cw_rows = [
        _normalize_cost_row(
            {
                "amount": {"value": "0.000003", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna, input",
                "quantity": 30.0,
                "quantity_unit": "tokens",
            }
        ),
        _normalize_cost_row(
            {
                "amount": {"value": "0.001000", "currency": "usd"},
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna, cache writes",
                "quantity": 9_000.0,
                "quantity_unit": "tokens",
            }
        ),
    ]
    cw_alloc2, cw_fb2, cw_unalloc2, _, _, _, _, cw_comp2 = (
        OpenAICostReconciliationService._allocate_cost_rows_detailed(
            mismatch_cw_rows, {"customer-a": user_reported_cw}
        )
    )
    assert cw_comp2["input_uncached_tokens|gpt-6-luna"]["status"] == "verified"
    assert cw_comp2["cache_write_proxy_tokens|gpt-6-luna"]["status"] == "unresolved"
    assert "provider_token_quantity_mismatch" in cw_comp2["cache_write_proxy_tokens|gpt-6-luna"]["issues"]
    assert cw_alloc2 == {"customer-a": 3_000}
    assert cw_unalloc2 == 1_000_000
    assert cw_fb2 == {"provider_token_quantity_mismatch": 1}


def test_bigquery_reconciliation_skips_empty_days_and_surfaces_failure_reason(monkeypatch):
    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS", "0")
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS", "2")
    monkeypatch.setenv("OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS", "2")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_dedicated")
    monkeypatch.setenv("OPENAI_COST_PROJECT_EXCLUSIVE", "true")
    monkeypatch.setenv("OPENAI_ADMIN_API_KEY", "admin-secret")
    get_settings.cache_clear()

    day1 = int(datetime(2026, 11, 22, tzinfo=timezone.utc).timestamp())
    day2 = int(datetime(2026, 11, 23, tzinfo=timezone.utc).timestamp())
    handler = lambda request: httpx.Response(
        200,
        json={
            "object": "page",
            "has_more": False,
            "data": [
                {"start_time": day1, "end_time": day1 + 86400, "results": []},
                {
                    "start_time": day2,
                    "end_time": day2 + 86400,
                    "results": [
                        {
                            "amount": {"value": "0.000001", "currency": "usd"},
                            "project_id": "proj_dedicated",
                            "api_source": "agents_api",
                            "line_item": "gpt-6-luna input tokens",
                            "quantity": 10,
                            "quantity_unit": "tokens",
                        }
                    ],
                },
            ],
        },
    )
    firestore = Firestore()
    service = OpenAICostReconciliationService(
        firestore_client_factory=lambda: firestore,
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        now=lambda: datetime(2026, 11, 24, 2, tzinfo=timezone.utc),
    )

    refreshed_days = []
    allocated_days = []

    monkeypatch.setattr(
        service._bigquery_usage_export,
        "mirror_provider_cost_rows",
        lambda **kwargs: len(kwargs["rows"]),
    )
    monkeypatch.setattr(
        service._bigquery_usage_export,
        "has_pending_for_day",
        lambda usage_day: False,
    )
    monkeypatch.setattr(
        service._bigquery_usage_export,
        "has_ledger_for_day",
        lambda usage_day: False,
    )
    monkeypatch.setattr(
        service._bigquery_usage_aggregation,
        "get_day_max_source_timestamp",
        lambda usage_day: None,
    )
    monkeypatch.setattr(
        service._bigquery_usage_aggregation,
        "refresh_day",
        lambda usage_day: refreshed_days.append(usage_day.isoformat()) or {"local_estimate_nanos": 0},
    )

    def _allocate(**kwargs):
        allocated_days.append(kwargs["usage_day"].isoformat())
        return (
            {
                "status": "ready",
                "unallocated_cost_nanos": 1000,
                "allocated_customer_count": 0,
                "allocated_cost_nanos": 0,
                "component_statuses_json": "[]",
                "line_item_evidence_json": "[]",
                "local_web_search_calls": 0,
                "web_search_counts_match": True,
                "hosted_session_count": 0,
                "hosted_duration_complete_count": 0,
                "hosted_duration_weight_total_ms": 0,
            },
            iter(()),
        )

    monkeypatch.setattr(service._bigquery_cost_allocator, "allocate_day", _allocate)
    monkeypatch.setattr(
        service._adjustment_work_queue,
        "materialize_day_pages",
        lambda **kwargs: {
            "status": "ready",
            "queued_customer_count": 0,
            "queued_component_customer_counts": {},
        },
    )

    result = service.reconcile_sync()
    assert result.reconciled_days == 2
    assert refreshed_days == ["2026-11-23"]
    assert allocated_days == ["2026-11-23"]

    def _fail_allocate(**kwargs):
        raise RetryableWorkerError("BigQuery cost allocation query failed (job_id=job-99): Bad SQL")

    monkeypatch.setattr(service._bigquery_cost_allocator, "allocate_day", _fail_allocate)
    with pytest.raises(RetryableWorkerError, match="job-99"):
        service.reconcile_sync()
    get_settings.cache_clear()


def test_dispatch_reconcile_days_skips_clean_mature_day_and_invalidates_on_late_export_or_cost_change(
    monkeypatch, request
):
    from datetime import date
    from decimal import Decimal
    from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
        _day_document_id,
        _provider_rows_fingerprint,
    )

    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS", "12")
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS", "7")
    monkeypatch.setenv("OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS", "7")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_dedicated")
    monkeypatch.setenv("OPENAI_COST_PROJECT_EXCLUSIVE", "true")
    monkeypatch.setenv("OPENAI_ADMIN_API_KEY", "admin-secret")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    day1_dt = datetime(2026, 11, 22, tzinfo=timezone.utc)
    day2_dt = datetime(2026, 11, 23, tzinfo=timezone.utc)
    day1_ts = int(day1_dt.timestamp())
    day2_ts = int(day2_dt.timestamp())
    cost_amount = {"value": "0.10"}

    def handler(_request):
        return httpx.Response(
            200,
            json={
                "object": "page",
                "has_more": False,
                "data": [
                    {
                        "start_time": day1_ts,
                        "end_time": day1_ts + 86400,
                        "results": [
                            {
                                "amount": dict(cost_amount),
                                "project_id": "proj_dedicated",
                                "api_source": "agents_api",
                                "line_item": "gpt-6-luna input tokens",
                                "quantity": 1000,
                                "quantity_unit": "tokens",
                            }
                        ],
                    },
                    {
                        "start_time": day2_ts,
                        "end_time": day2_ts + 86400,
                        "results": [],
                    },
                ],
            },
        )

    firestore = Firestore()
    service = OpenAICostReconciliationService(
        firestore_client_factory=lambda: firestore,
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        now=lambda: datetime(2026, 11, 24, 18, tzinfo=timezone.utc),
    )

    doc1_id = _day_document_id(day1_dt, "proj_dedicated")
    normalized_row1 = _normalize_cost_row(
        {
            "amount": {"value": "0.10"},
            "project_id": "proj_dedicated",
            "api_source": "agents_api",
            "line_item": "gpt-6-luna input tokens",
            "quantity": 1000,
            "quantity_unit": "tokens",
        }
    )
    settings = get_settings()
    firestore.collection(settings.openai_costs_collection).document(doc1_id).set(
        {
            "provider_cost_maturity_status": "mature",
            "allocation_source_status": "ready",
            "customer_attribution_status": "queued_for_sharded_adjustment",
            "unallocated_cost_nanos": 0,
            "provider_rows_fingerprint": _provider_rows_fingerprint([normalized_row1]),
            "bigquery_source_max_timestamp": "2026-11-23T01:00:00.000000Z",
            "allocation_generation": "gen-1",
        }
    )
    firestore.collection(settings.openai_cost_adjustment_work_collection).document(
        f"day_{doc1_id}"
    ).set({"status": "ready", "generation": "gen-1"})

    watermarks = {
        date(2026, 11, 22): "2026-11-23T01:00:00.000000Z",
        date(2026, 11, 23): None,
    }
    monkeypatch.setattr(
        service._bigquery_usage_export, "has_pending_for_day", lambda usage_day: False
    )
    monkeypatch.setattr(
        service._bigquery_usage_aggregation,
        "get_day_max_source_timestamp",
        lambda usage_day: watermarks.get(usage_day),
    )

    dispatched = []

    class FakeDispatcher:
        def create_http_task(self, **kwargs):
            dispatched.append(kwargs)
            return {"name": kwargs.get("task_id")}

    res1 = service.dispatch_reconcile_days_sync(
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert res1["skipped_clean_days"] == 1
    assert res1["dispatched_cost_days"] == ["2026-11-23"]
    assert len(dispatched) == 1
    assert dispatched[0]["target_url"] == "https://worker.example.run/internal/billing/reconcile-openai-costs/day"

    # Late BigQuery export invalidates clean skip for 2026-11-22.
    dispatched.clear()
    watermarks[date(2026, 11, 22)] = "2026-11-24T05:00:00.000000Z"
    res2 = service.dispatch_reconcile_days_sync(
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert res2["skipped_clean_days"] == 0
    assert res2["dispatched_cost_days"] == ["2026-11-22", "2026-11-23"]

    # Restore watermark, then mutate OpenAI Costs API line item -> fingerprint mismatch invalidates skip.
    dispatched.clear()
    watermarks[date(2026, 11, 22)] = "2026-11-23T01:00:00.000000Z"
    cost_amount["value"] = "0.15"
    res3 = service.dispatch_reconcile_days_sync(
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert res3["skipped_clean_days"] == 0
    assert res3["dispatched_cost_days"] == ["2026-11-22", "2026-11-23"]

    # Restore cost, mark manifest still materializing -> invalidates skip until all shards finish.
    dispatched.clear()
    cost_amount["value"] = "0.10"
    firestore.collection(settings.openai_cost_adjustment_work_collection).document(
        f"day_{doc1_id}"
    ).set({"status": "materializing", "generation": "gen-1"})
    res4 = service.dispatch_reconcile_days_sync(
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert res4["skipped_clean_days"] == 0


def test_reconcile_day_stages_bigquery_and_fans_out_shards_then_materialize_shard(
    monkeypatch, request
):
    from datetime import date

    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS", "12")
    monkeypatch.setenv("OPENAI_COST_ADJUSTMENT_SHARD_COUNT", "3")
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS", "7")
    monkeypatch.setenv("OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS", "7")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_dedicated")
    monkeypatch.setenv("OPENAI_COST_PROJECT_EXCLUSIVE", "true")
    monkeypatch.setenv("OPENAI_ADMIN_API_KEY", "admin-secret")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    firestore = Firestore()
    service = OpenAICostReconciliationService(
        firestore_client_factory=lambda: firestore,
        http_client=httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200))),
        now=lambda: datetime(2026, 11, 24, 18, tzinfo=timezone.utc),
    )

    monkeypatch.setattr(
        service._bigquery_usage_export, "mirror_provider_cost_rows", lambda **kwargs: len(kwargs["rows"])
    )
    monkeypatch.setattr(service._bigquery_usage_export, "has_pending_for_day", lambda usage_day: False)
    monkeypatch.setattr(
        service._bigquery_usage_aggregation,
        "get_day_max_source_timestamp",
        lambda usage_day: "2026-11-23T01:00:00.000000Z",
    )
    monkeypatch.setattr(
        service._bigquery_usage_aggregation,
        "refresh_day",
        lambda usage_day: {"local_estimate_nanos": 100_000_000, "customer_count": 2},
    )
    staged_calls = []

    def fake_stage(**kwargs):
        staged_calls.append(kwargs)
        return {
            "status": "ready",
            "unallocated_cost_nanos": 0,
            "local_estimate_nanos": 100_000_000,
            "allocated_customer_count": 2,
            "allocated_cost_nanos": 100_000_000,
            "component_statuses_json": __import__("json").dumps(
                [
                    {
                        "component_key": "input_uncached_tokens|gpt-6-luna",
                        "status": "verified",
                        "issues": [],
                        "provider_cost_nanos": 100_000_000,
                        "provisional_cost_nanos": 100_000_000,
                        "allocated_cost_nanos": 100_000_000,
                        "held_provider_cost_nanos": 0,
                        "held_provisional_cost_nanos": 0,
                        "eligible_customer_count": 2,
                        "held_customer_count": 0,
                    }
                ]
            ),
            "line_item_evidence_json": "[]",
            "local_web_search_calls": 0,
            "web_search_counts_match": True,
            "hosted_session_count": 0,
            "hosted_duration_complete_count": 0,
            "hosted_duration_weight_total_ms": 0,
        }

    assert fake_stage  # keeps static analyzer happy
    monkeypatch.setattr(service._bigquery_cost_allocator, "allocate_day_to_table", fake_stage)

    enqueued = []

    class FakeDispatcher:
        def create_http_task(self, **kwargs):
            enqueued.append(kwargs)
            return {"name": kwargs.get("task_id")}

    day_result = service.reconcile_day_sync(
        cost_day=date(2026, 11, 22),
        rows=[
            {
                "project_id": "proj_dedicated",
                "api_source": "agents_api",
                "line_item": "gpt-6-luna input tokens",
                "amount_usd": "0.10",
                "quantity": 1000,
                "quantity_unit": "tokens",
                "provider_quantity": 1000,
                "provider_quantity_unit": "tokens",
                "semantic_quantity_unit": "tokens",
                "semantic_quantity_unit_source": "quantity_unit",
            }
        ],
        lookback_days=7,
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert day_result["status"] == "completed"
    assert day_result["materialization_tasks_enqueued"] == 3
    gen = day_result["allocation_generation"]
    assert gen
    assert len(staged_calls) == 1
    assert staged_calls[0]["shard_count"] == 3
    assert [t["payload"]["shard_id"] for t in enqueued] == [0, 1, 2]
    assert all(
        t["target_url"] == "https://worker.example.run/internal/billing/reconcile-openai-costs/materialize-shard"
        for t in enqueued
    )

    # Now exercise Stage 3 shard materialization.
    streamed = []
    monkeypatch.setattr(
        service._bigquery_cost_allocator,
        "stream_allocated_shard",
        lambda **kwargs: (streamed.append(kwargs), iter([]))[1],
    )
    monkeypatch.setattr(
        service._adjustment_work_queue,
        "materialize_shard_pages",
        lambda **kwargs: {
            "manifest_id": "2026-11-22_test",
            "generation": kwargs["generation"],
            "shard_id": kwargs["shard_id"],
            "status": "ready",
            "materialized_customer_count": len(list(kwargs["customer_rows"])),
            "queued_customer_count": 0,
            "manifest_ready": kwargs["shard_id"] == 2,
        },
    )
    shard_res = service.materialize_shard_sync(
        cost_day=date(2026, 11, 22),
        generation=gen,
        shard_id=2,
    )
    assert shard_res["status"] == "ready"
    assert shard_res["manifest_ready"] is True
    assert streamed == [
        {"usage_day": date(2026, 11, 22), "generation": gen, "shard_id": 2}
    ]


def test_dispatch_reconcile_days_skips_unchanged_immature_day_until_mature_or_changed(
    monkeypatch, request
):
    from datetime import date
    from services.agent_persistence_worker_v3.app.services.openai_cost_reconciliation import (
        _day_document_id,
        _provider_rows_fingerprint,
    )

    get_settings.cache_clear()
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_ENABLED", "true")
    monkeypatch.setenv("OPENAI_COST_AGGREGATION_MODE", "bigquery")
    monkeypatch.setenv("OPENAI_COST_ALLOCATION_SETTLEMENT_DELAY_HOURS", "12")
    monkeypatch.setenv("OPENAI_COST_RECONCILIATION_LOOKBACK_DAYS", "1")
    monkeypatch.setenv("OPENAI_COST_REVIEW_RETRY_WINDOW_DAYS", "1")
    monkeypatch.setenv("OPENAI_PROJECT_ID", "proj_dedicated")
    monkeypatch.setenv("OPENAI_COST_PROJECT_EXCLUSIVE", "true")
    monkeypatch.setenv("OPENAI_ADMIN_API_KEY", "admin-secret")
    get_settings.cache_clear()
    request.addfinalizer(get_settings.cache_clear)

    day_dt = datetime(2026, 11, 23, tzinfo=timezone.utc)
    day_ts = int(day_dt.timestamp())
    cost_amount = {"value": "0.10"}

    def handler(_request):
        return httpx.Response(
            200,
            json={
                "object": "page",
                "has_more": False,
                "data": [
                    {
                        "start_time": day_ts,
                        "end_time": day_ts + 86400,
                        "results": [
                            {
                                "amount": dict(cost_amount),
                                "project_id": "proj_dedicated",
                                "api_source": "agents_api",
                                "line_item": "gpt-6-luna input tokens",
                                "quantity": 1000,
                                "quantity_unit": "tokens",
                            }
                        ],
                    }
                ],
            },
        )

    current_time = {"now": datetime(2026, 11, 24, 6, tzinfo=timezone.utc)}
    firestore = Firestore()
    service = OpenAICostReconciliationService(
        firestore_client_factory=lambda: firestore,
        http_client=httpx.Client(transport=httpx.MockTransport(handler)),
        now=lambda: current_time["now"],
    )

    normalized_row = _normalize_cost_row(
        {
            "amount": {"value": "0.10"},
            "project_id": "proj_dedicated",
            "api_source": "agents_api",
            "line_item": "gpt-6-luna input tokens",
            "quantity": 1000,
            "quantity_unit": "tokens",
        }
    )
    doc_id = _day_document_id(day_dt, "proj_dedicated")
    settings = get_settings()
    firestore.collection(settings.openai_costs_collection).document(doc_id).set(
        {
            "provider_cost_maturity_status": "awaiting_provider_cost_maturity",
            "allocation_source_status": "ready",
            "customer_attribution_status": "awaiting_provider_cost_maturity",
            "unallocated_cost_nanos": 0,
            "provider_rows_fingerprint": _provider_rows_fingerprint([normalized_row]),
            "bigquery_source_max_timestamp": "2026-11-23T23:00:00.000000Z",
        }
    )

    watermarks = {date(2026, 11, 23): "2026-11-23T23:00:00.000000Z"}
    monkeypatch.setattr(
        service._bigquery_usage_export, "has_pending_for_day", lambda _d: False
    )
    monkeypatch.setattr(
        service._bigquery_usage_aggregation,
        "get_day_max_source_timestamp",
        lambda usage_day: watermarks.get(usage_day),
    )

    dispatched = []

    class FakeDispatcher:
        def create_http_task(self, **kwargs):
            dispatched.append(kwargs)
            return {"name": kwargs.get("task_id")}

    # 06:00 UTC is within the 12h delay after 2026-11-24T00:00:00Z -> skip unchanged immature day.
    res_skip = service.dispatch_reconcile_days_sync(
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert res_skip["skipped_clean_days"] == 1
    assert res_skip["dispatched_days"] == 0
    assert dispatched == []

    day_skip = service.reconcile_day_sync(
        cost_day=date(2026, 11, 23),
        rows=[normalized_row],
        lookback_days=1,
    )
    assert day_skip["status"] == "skipped_clean_immature_day"
    assert day_skip["skipped_clean_day"] is True

    # New late BigQuery fact while still immature invalidates the pre-maturity skip.
    watermarks[date(2026, 11, 23)] = "2026-11-24T01:00:00.000000Z"
    res_changed = service.dispatch_reconcile_days_sync(
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert res_changed["skipped_clean_days"] == 0
    assert res_changed["dispatched_cost_days"] == ["2026-11-23"]

    # Once the 12h maturity boundary passes (13:00 UTC), never skip awaiting_provider_cost_maturity even if unchanged.
    dispatched.clear()
    watermarks[date(2026, 11, 23)] = "2026-11-23T23:00:00.000000Z"
    current_time["now"] = datetime(2026, 11, 24, 13, tzinfo=timezone.utc)
    res_mature = service.dispatch_reconcile_days_sync(
        task_dispatcher=FakeDispatcher(),
        worker_base_url="https://worker.example.run",
    )
    assert res_mature["skipped_clean_days"] == 0
    assert res_mature["dispatched_cost_days"] == ["2026-11-23"]
